package place

import (
	"crypto/rand"
	"encoding/hex"
	"sync/atomic"
)

type Writer struct {
	Run Run    `json:"run"`
	Seq uint64 `json:"seq"`
}

type Stamps struct {
	run Run
	seq atomic.Uint64
}

func NewStamps(run Run) *Stamps { return &Stamps{run: run} }

func OwnStamps() *Stamps {
	raw := make([]byte, 16)
	_, _ = rand.Read(raw)
	return &Stamps{run: Run{"w" + hex.EncodeToString(raw)}}
}

func (s *Stamps) Next() Writer { return Writer{Run: s.run, Seq: s.seq.Add(1)} }

func (s *Stamps) Run() Run { return s.run }

func (s *Stamps) Saw(seq uint64) {
	for {
		count := s.seq.Load()
		if count >= seq || s.seq.CompareAndSwap(count, seq) {
			return
		}
	}
}

type Seen struct {
	ID    ID     `json:"id"`
	Start uint64 `json:"start,omitempty"`
}

func (w Writer) IsZero() bool { return w.Run.IsZero() && w.Seq == 0 }

func (s Seen) IsZero() bool { return s.ID.IsZero() && s.Start == 0 }
