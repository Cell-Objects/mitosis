package requests

import (
	"iter"
	"maps"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
)

func (t *Table) Rooms() iter.Seq[core.CellId] { return maps.Keys(t.rooms) }
