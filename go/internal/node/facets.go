package node

import (
	"time"

	facetshost "github.com/Cell-Objects/mitosis-go/go/internal/facets/host"
)

func (c *cells) facetsHost(to *connections, deadline time.Duration) facetshost.Options {
	return connect(to, facetshost.Options{
		Of: func(room string) (facetshost.Facets, error) {
			slot, err := c.slots.forCell(room)
			if err != nil {
				return nil, err
			}
			return slot.replica.facets, nil
		},
		RunOver: c.handle.RunOver, Deadline: deadline, Log: c.log,
	})
}
