package records

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/decode"
)

type Returning struct {
	Place place.ID  `json:"place"`
	Run   place.Run `json:"run"`
	Addr  string    `json:"addr"`
}

func (r *Returning) UnmarshalJSON(data []byte) error {
	type plain Returning
	return decode.Into(data, (*plain)(r), decode.Open)
}

func (l NodeLog) PlaceOf(member string) place.ID { return l.Places[member].ID }
