package capacity

import (
	"context"
	"fmt"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/coretypes"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/records"
)

func (r *Reader) Recruits(ctx context.Context) (peers []coretypes.CapacityPeer, followers map[string]place.Seen, err error) {
	leases, _, err := r.scan(ctx)
	if err != nil {
		return nil, nil, err
	}
	followers = map[string]place.Seen{}
	var unreadable []error
	judge := r.scanned(r.o.WallMs())
	for _, body := range leases {
		lease, err := records.DecodeNodeLease(body)
		if err != nil {
			unreadable = append(unreadable, fmt.Errorf("decode a node lease: %w", err))
			continue
		}
		peer := lease.CapacityPeer()
		if judge != nil {
			peer.ExpiresMs = judge(lease)
		}
		peers = append(peers, peer)
		if lease.Follower {
			followers[lease.Node] = place.Seen{ID: lease.Place, Start: lease.Start}
		}
	}
	r.reportUnreadable(ctx, unreadable)
	return peers, followers, nil
}
