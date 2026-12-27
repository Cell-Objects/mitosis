package placement

import (
	"fmt"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/ordered"
)

func (o *Others) CheckDerived() (differences []string) {
	var again ordered.OrderedMap[core.CellId, core.NodeId]
	for node, known := range o.reports.Range() {
		switch known := known.(type) {
		case open:
			for room := range known.Rooms.Range() {
				if other, twice := again.Set(room, node); twice {
					differences = append(differences, fmt.Sprintf("room %q holds a place at %s and at %s", room, other, node))
				}
			}
		case refused:
		}
	}
	for room, node := range again.Range() {
		if listed, _ := o.placeOf.Get(room); listed != node {
			differences = append(differences, fmt.Sprintf("room %q holds a place at %s, and the list says %q", room, node, listed))
		}
	}
	for room, node := range o.placeOf.Range() {
		if !again.Has(room) {
			differences = append(differences, fmt.Sprintf("the list says that room %q holds a place at %s", room, node))
		}
	}
	return differences
}
