package drain

import (
	"math"
	"math/big"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/coretypes"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

type DrainToken struct {
	Node                string
	ExpiresMs           uint64
	RestorationBaseline []RestorationBaseline
}

type RestorationBaseline struct {
	Node      string
	Restoring uint64
}

func HeldByAnother(existing *DrainToken, node string, nowMs uint64) bool {
	return existing != nil && existing.Node != node && existing.ExpiresMs > nowMs
}

func MayClaim(existing *DrainToken, node string, nowMs uint64) bool {
	return !HeldByAnother(existing, node, nowMs)
}

type FleetUnsettled interface {
	isFleetUnsettled()
}

type FleetUnsettledDrain struct{}

type FleetUnsettledUnreadable struct{}

type FleetUnsettledSelfUnpublished struct{}

type FleetUnsettledMemoryHeadroom struct {
	Node string
}

type FleetUnsettledRestoration struct {
	Current uint64
	Maximum uint64
}

type FleetUnsettledOwnershipSkew struct {
	Current uint
	Maximum uint
}

func (FleetUnsettledDrain) isFleetUnsettled()           {}
func (FleetUnsettledUnreadable) isFleetUnsettled()      {}
func (FleetUnsettledSelfUnpublished) isFleetUnsettled() {}
func (FleetUnsettledMemoryHeadroom) isFleetUnsettled()  {}
func (FleetUnsettledRestoration) isFleetUnsettled()     {}
func (FleetUnsettledOwnershipSkew) isFleetUnsettled()   {}

func livePeers(peers []coretypes.CapacityPeer, nowMs uint64) []*coretypes.CapacityPeer {
	var live []*coretypes.CapacityPeer
	for i := range peers {
		if peers[i].ExpiresMs > nowMs {
			live = append(live, &peers[i])
		}
	}
	return live
}

func JoiningContributesSuccessorCapacity(peers []coretypes.CapacityPeer, node string, nowMs uint64) bool {
	live := livePeers(peers, nowMs)
	var joining *coretypes.CapacityPeer
	for _, peer := range live {
		if peer.Node == node {
			joining = peer
			break
		}
	}
	if joining == nil || !joining.PacedHandoff {
		return false
	}
	var maximum uint
	found := false
	for _, peer := range live {
		if peer.Node == node {
			continue
		}
		if !found || peer.ResidentCells > maximum {
			maximum = peer.ResidentCells
		}
		found = true
	}
	return found && joining.ResidentCells < maximum
}

func FleetStatus(existing *DrainToken, node string, nowMs uint64, peers []coretypes.CapacityPeer, maxRestoring uint64) option.Opt[FleetUnsettled] {
	if HeldByAnother(existing, node, nowMs) {
		return option.Some[FleetUnsettled](FleetUnsettledDrain{})
	}

	live := livePeers(peers, nowMs)
	published := false
	for _, peer := range live {
		if peer.Node == node {
			published = true
			break
		}
	}
	if !published {
		return option.Some[FleetUnsettled](FleetUnsettledSelfUnpublished{})
	}
	var short *coretypes.CapacityPeer
	for _, peer := range live {
		if !(peer.Pressured || peer.MemoryHeadroom == option.Some(false)) {
			continue
		}
		if short == nil || peer.Node < short.Node {
			short = peer
		}
	}
	if short != nil {
		return option.Some[FleetUnsettled](FleetUnsettledMemoryHeadroom{Node: short.Node})
	}

	if token := existing; token != nil {
		var blocked *coretypes.CapacityPeer
		var blockedMaximum uint64
		for _, peer := range live {
			var baseline uint64
			for _, entry := range token.RestorationBaseline {
				if entry.Node == peer.Node {
					baseline = entry.Restoring
					break
				}
			}
			maximum := arith.SatAddU64(baseline, maxRestoring)
			if peer.Restoring <= maximum {
				continue
			}
			if blocked == nil || peer.Node < blocked.Node {
				blocked = peer
				blockedMaximum = maximum
			}
		}
		if blocked != nil {
			return option.Some[FleetUnsettled](FleetUnsettledRestoration{Current: blocked.Restoring, Maximum: blockedMaximum})
		}
	}

	joiningCanAbsorbSkew := JoiningContributesSuccessorCapacity(peers, node, nowMs)

	var count, total, current uint
	for _, peer := range live {
		if peer.Node == node {
			continue
		}
		count++
		total = arith.SatAddUint(total, peer.ResidentCells)
		current = max(current, peer.ResidentCells)
	}
	if count > 1 {
		maximum := skewMaximum(total, count)
		if current > maximum && !joiningCanAbsorbSkew {
			return option.Some[FleetUnsettled](FleetUnsettledOwnershipSkew{Current: current, Maximum: maximum})
		}
	}
	return option.None[FleetUnsettled]()
}

func skewMaximum(total, count uint) uint {
	wide := new(big.Int).SetUint64(uint64(count))
	numerator := new(big.Int).SetUint64(uint64(total))
	numerator.Mul(numerator, new(big.Int).Add(wide, big.NewInt(1)))
	denominator := new(big.Int).Mul(wide, wide)
	numerator.Add(numerator, denominator)
	numerator.Sub(numerator, big.NewInt(1))
	quotient := numerator.Quo(numerator, denominator)
	if !quotient.IsUint64() || quotient.Uint64() > math.MaxUint {
		return math.MaxUint
	}
	return uint(quotient.Uint64())
}
