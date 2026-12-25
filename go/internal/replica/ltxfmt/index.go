package ltxfmt

import (
	"encoding/binary"

	"github.com/superfly/ltx"

	"github.com/Cell-Objects/mitosis-go/go/internal/replica/ltxerr"
)

const indexLenField = 8

const FooterSize = indexLenField + ltx.TrailerSize

type PageFrame struct {
	Pgno         uint32
	Offset, Size uint64
}

func DecodePageIndex(b []byte) ([]PageFrame, error) {
	next := func() (uint64, bool) {
		value, n := binary.Uvarint(b)
		if n <= 0 {
			return 0, false
		}
		b = b[n:]
		return value, true
	}
	var frames []PageFrame
	for {
		pgno, ok := next()
		if !ok {
			return nil, ltxerr.ErrLTXCorrupted
		}
		if pgno == 0 {
			break
		}
		offset, ok1 := next()
		size, ok2 := next()
		if !ok1 || !ok2 {
			return nil, ltxerr.ErrLTXCorrupted
		}
		frames = append(frames, PageFrame{uint32(pgno), offset, size})
	}
	if len(b) != 0 {
		return nil, ltxerr.ErrLTXCorrupted
	}
	return frames, nil
}
