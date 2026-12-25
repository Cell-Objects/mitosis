package rebalance

import (
	"cmp"
	"math/big"
	"slices"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/coretypes"
)

const deadbandPercent = 2

var u128Mask = new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 128), big.NewInt(1))

func wrap(value *big.Int) *big.Int {
	return value.And(value, u128Mask)
}

func mul(a, b *big.Int) *big.Int {
	return wrap(new(big.Int).Mul(a, b))
}

func divCeil(a, b *big.Int) *big.Int {
	quotient, remainder := new(big.Int).QuoRem(a, b, new(big.Int))
	if remainder.Sign() != 0 {
		quotient.Add(quotient, big.NewInt(1))
	}
	return quotient
}

func satSub(a, b *big.Int) *big.Int {
	if a.Cmp(b) <= 0 {
		return new(big.Int)
	}
	return new(big.Int).Sub(a, b)
}

type rebalanceMember struct {
	peer   *coretypes.CapacityPeer
	owned  *big.Int
	weight *big.Int
}

func (m *rebalanceMember) receivesFrom(selfNode string) bool {
	return m.peer.Node != selfNode &&
		!m.peer.Draining &&
		m.peer.Restoring == 0 &&
		m.peer.ReportsAdoptionCapacity()
}

func (m *rebalanceMember) denser(other *rebalanceMember) int {
	if order := mul(m.owned, other.weight).Cmp(mul(other.owned, m.weight)); order != 0 {
		return order
	}
	return cmp.Compare(other.peer.Node, m.peer.Node)
}

type rebalanceFleet struct {
	members []*rebalanceMember
	owned   *big.Int
	weight  *big.Int
}

func observe(peers []coretypes.CapacityPeer, selfNode string, nowMs, maxAgeMs, sinceMs uint64) (rebalanceFleet, bool) {
	fleet := rebalanceFleet{owned: new(big.Int), weight: new(big.Int)}
	present := false
	for i := range peers {
		peer := &peers[i]
		if peer.ExpiresMs <= nowMs {
			continue
		}
		fresh := peer.SampledMs > sinceMs && arith.SatSubU64(nowMs, peer.SampledMs) <= maxAgeMs
		if !fresh || !peer.PacedHandoff || peer.RebalancePaused {
			return rebalanceFleet{}, false
		}
		owned, hasOwned := peer.OwnedCells.Get()
		if !hasOwned {
			return rebalanceFleet{}, false
		}
		weight, hasWeight := peer.PlacementWeight.Get()
		if !hasWeight {
			return rebalanceFleet{}, false
		}
		member := &rebalanceMember{
			peer:   peer,
			owned:  new(big.Int).SetUint64(uint64(owned)),
			weight: new(big.Int).SetUint64(max(weight, 1)),
		}
		fleet.members = append(fleet.members, member)
		wrap(fleet.owned.Add(fleet.owned, member.owned))
		wrap(fleet.weight.Add(fleet.weight, member.weight))
		if peer.Node == selfNode {
			present = true
		}
	}
	if !present {
		return rebalanceFleet{}, false
	}
	return fleet, true
}

func (f *rebalanceFleet) target(member *rebalanceMember) *big.Int {
	return divCeil(mul(f.owned, member.weight), f.weight)
}

func (f *rebalanceFleet) room(member *rebalanceMember) *big.Int {
	target := f.target(member)
	deadband := divCeil(mul(target, big.NewInt(deadbandPercent)), big.NewInt(100))
	return satSub(satSub(target, deadband), member.owned)
}

func Surplus(peers []coretypes.CapacityPeer, selfNode string, nowMs, maxAgeMs, sinceMs uint64, batch uint) (uint, bool) {
	fleet, ok := observe(peers, selfNode, nowMs, maxAgeMs, sinceMs)
	if !ok {
		return 0, false
	}
	donor := fleet.members[0]
	for _, member := range fleet.members[1:] {
		if donor.denser(member) <= 0 {
			donor = member
		}
	}
	if donor.peer.Node != selfNode {
		return 0, false
	}
	count := satSub(donor.owned, fleet.target(donor))
	room := new(big.Int)
	for _, member := range fleet.members {
		if member.receivesFrom(selfNode) {
			wrap(room.Add(room, fleet.room(member)))
		}
	}
	if room.Cmp(count) < 0 {
		count = room
	}
	if limit := new(big.Int).SetUint64(uint64(batch)); limit.Cmp(count) < 0 {
		count = limit
	}
	if count.Sign() == 0 {
		return 0, false
	}
	return uint(count.Uint64()), true
}

func Receivers(peers []coretypes.CapacityPeer, selfNode string, nowMs, maxAgeMs uint64) []coretypes.NodeId {
	fleet, ok := observe(peers, selfNode, nowMs, maxAgeMs, 0)
	if !ok {
		return nil
	}
	var receivers []*rebalanceMember
	for _, member := range fleet.members {
		if member.receivesFrom(selfNode) && member.owned.Cmp(fleet.target(member)) < 0 {
			receivers = append(receivers, member)
		}
	}
	slices.SortStableFunc(receivers, func(left, right *rebalanceMember) int {
		return left.denser(right)
	})
	var nodes []coretypes.NodeId
	for _, member := range receivers {
		nodes = append(nodes, member.peer.Node)
	}
	return nodes
}
