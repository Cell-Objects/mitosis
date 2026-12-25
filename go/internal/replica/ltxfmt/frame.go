package ltxfmt

import (
	"bytes"
	"hash/crc64"

	"github.com/superfly/ltx"

	"github.com/Cell-Objects/mitosis-go/go/internal/replica/ltxerr"
)

func UnpackFrame(frame, data []byte) (pgno uint32, err error) {
	d := Decoder{r: bytes.NewReader(frame), state: statePages, hash: crc64.New(isoTable)}
	d.header = ltx.Header{PageSize: uint32(len(data))}
	page, ok, err := d.DecodePage(data)
	switch {
	case err != nil:
		return 0, err
	case !ok:
		return 0, ltxerr.ErrLTXCorrupted
	}
	return page.Pgno, nil
}
