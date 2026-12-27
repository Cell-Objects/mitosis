package records

import (
	"encoding/json"
	"errors"
	"fmt"
	"unicode/utf8"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/coretypes"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/fleetjson"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/decode"
)

const (
	capacityRefreshTimeoutMs      = 30_000
	capacityPreviousIntervals     = 3
	capacityRecordRecencyFloorMs  = 60_000
	capacityRecordRecencyLeaseTTL = 3
)

func CapacityClaimMs(sampleMs uint64) uint64 {
	return min(arith.SatMulU64(sampleMs, capacityPreviousIntervals), capacityRefreshTimeoutMs)
}

func CapacityRecordIsRecent(lastModifiedSecs int64, nowMs, leaseTTLMs uint64) bool {
	window := max(arith.SatMulU64(leaseTTLMs, capacityRecordRecencyLeaseTTL), capacityRecordRecencyFloorMs)
	return lastModifiedSecs >= int64(arith.SatSubU64(nowMs, window)/1000)
}

type CapacitySample struct {
	StartedMs uint64            `json:"started_ms"`
	Writer    place.Writer      `json:"writer,omitzero"`
	Leases    []json.RawMessage `json:"leases" decode:"required"`
	LeftOut   int               `json:"left_out,omitempty" decode:"default"`
}

func (s CapacitySample) MarshalJSON() ([]byte, error) {
	type plain CapacitySample
	s.Leases = fleetjson.List(s.Leases)
	return fleetjson.Marshal(plain(s))
}

func (s *CapacitySample) UnmarshalJSON(data []byte) error {
	type plain CapacitySample
	return decode.Into(data, (*plain)(s), decode.Open)
}

func DecodeRawLease(data []byte) (json.RawMessage, error) {
	if !utf8.Valid(data) {
		return nil, errors.New("invalid UTF-8 in a node lease")
	}
	return decode.JSON[json.RawMessage](data, decode.Open)
}

func DecodeCapacitySample(data []byte) (CapacitySample, error) {
	return decode.JSON[CapacitySample](data, decode.Open)
}

func (s CapacitySample) AgeMs(now uint64) (age uint64, ok bool) {
	if now < s.StartedMs {
		return 0, false
	}
	return now - s.StartedMs, true
}

func (s CapacitySample) Peers() (peers []coretypes.CapacityPeer, unreadable []error) {
	return s.JudgedPeers(nil)
}

func (s CapacitySample) NoCells() (nodes []string) {
	for _, raw := range s.Leases {
		if lease, err := DecodeNodeLease(raw); err == nil && lease.Load.NoCells {
			nodes = append(nodes, lease.Node)
		}
	}
	return nodes
}

func (s CapacitySample) JudgedPeers(judge func(NodeLease) uint64) (peers []coretypes.CapacityPeer, unreadable []error) {
	peers = make([]coretypes.CapacityPeer, 0, len(s.Leases))
	for _, raw := range s.Leases {
		lease, err := DecodeNodeLease(raw)
		if err != nil {
			unreadable = append(unreadable, fmt.Errorf("decode a lease in the fleet sample: %w", err))
			continue
		}
		peer := lease.CapacityPeer()
		if judge != nil {
			peer.ExpiresMs = judge(lease)
		}
		peers = append(peers, peer)
	}
	return peers, unreadable
}

type CapacityRecord interface {
	isCapacityRecord()
}

type CapacityRefreshing struct {
	ExpiresMs uint64          `json:"expires_ms"`
	Writer    place.Writer    `json:"writer,omitzero"`
	HoldMs    uint64          `json:"hold_ms,omitempty"`
	Previous  *CapacitySample `json:"-"`
}

type CapacityReady struct {
	Sample CapacitySample
}

func (CapacityRefreshing) isCapacityRecord() {}
func (CapacityReady) isCapacityRecord()      {}

type capacityRefreshingFields CapacityRefreshing

type capacityRefreshingWire struct {
	capacityRefreshingFields
	Previous *CapacitySample `json:"previous,omitempty"`
}

func (r CapacityRefreshing) MarshalJSON() ([]byte, error) {
	return fleetjson.Marshal(map[string]capacityRefreshingWire{"refreshing": {
		capacityRefreshingFields: capacityRefreshingFields(r),
		Previous:                 r.Previous,
	}})
}

func (r CapacityReady) MarshalJSON() ([]byte, error) {
	return fleetjson.Marshal(map[string]CapacitySample{"ready": r.Sample})
}

func DecodeCapacityRecord(data []byte) (CapacityRecord, error) {
	variants, err := decode.JSON[map[string]json.RawMessage](data, decode.Open)
	if err != nil {
		return nil, err
	}
	if len(variants) == 1 {
		if body, ok := variants["refreshing"]; ok {
			var wire capacityRefreshingWire
			if err := decode.Into(body, &wire, decode.Open); err != nil {
				return nil, err
			}
			r := CapacityRefreshing(wire.capacityRefreshingFields)
			r.Previous = wire.Previous
			return r, nil
		}
		if body, ok := variants["ready"]; ok {
			sample, err := DecodeCapacitySample(body)
			if err != nil {
				return nil, err
			}
			return CapacityReady{Sample: sample}, nil
		}
	}
	return nil, errors.New("a capacity record is one of refreshing and ready")
}
