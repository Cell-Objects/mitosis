package machine

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
)

func (s *step) saved(id core.CellId, epoch core.Epoch, position uint64) {
	if s.cells.Saved(id, epoch, position) {
		s.proveSaves(id)
	}
}

func (s *step) savesProven(id core.CellId, upTo uint64) {
	s.cells.ForgetSaves(id, upTo)
	s.proveSaves(id)
}
