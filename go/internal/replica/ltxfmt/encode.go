package ltxfmt

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc64"
	"io"

	"github.com/superfly/ltx"

	"github.com/Cell-Objects/mitosis-go/go/internal/replica/ltxerr"
)

func EncodeFile(header ltx.Header, pages []Page, postApply ltx.Checksum) ([]byte, error) {
	var out bytes.Buffer
	enc, err := newBlockEncoder(&out)
	if err != nil {
		return nil, err
	}
	if err := enc.encodeHeader(header); err != nil {
		return nil, err
	}
	for _, page := range pages {
		if err := enc.encodePage(ltx.PageHeader{Pgno: page.Pgno}, page.Data); err != nil {
			return nil, err
		}
	}
	if err := enc.close(postApply); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}

type blockEncoder struct {
	enc *ltx.Encoder
	w   *errWriter
}

type errWriter struct {
	w   io.Writer
	err error
}

func (w *errWriter) Write(b []byte) (int, error) {
	n, err := w.w.Write(b)
	if err != nil {
		w.err = err
	}
	return n, err
}

func newBlockEncoder(w io.Writer) (*blockEncoder, error) {
	tracked := &errWriter{w: w}
	enc, err := ltx.NewEncoder(tracked)
	return &blockEncoder{enc: enc, w: tracked}, err
}

func (e *blockEncoder) classify(err error) error {
	if err == nil {
		return nil
	}
	if e.w.err != nil {
		return e.w.err
	}
	return fmt.Errorf("%w: %w", ltxerr.ErrLTXCorrupted, err)
}

func (e *blockEncoder) encodeHeader(header ltx.Header) error {
	return e.classify(e.enc.EncodeHeader(header))
}

func (e *blockEncoder) encodePage(page ltx.PageHeader, data []byte) error {
	return e.classify(e.enc.EncodePage(page, data))
}

func (e *blockEncoder) close(postApply ltx.Checksum) error {
	e.enc.SetPostApplyChecksum(postApply)
	return e.classify(e.enc.Close())
}

func EncodeLegacyFile(header ltx.Header, pages []Page, postApply ltx.Checksum) ([]byte, error) {
	if header.Validate() != nil {
		return nil, ltxerr.ErrLTXCorrupted
	}
	out, err := header.MarshalBinary()
	if err != nil {
		return nil, err
	}
	hash := crc64.New(isoTable)
	hash.Write(out)

	var index []byte
	lock := header.LockPgno()
	previous := uint32(0)
	for _, page := range pages {
		if page.Pgno == 0 || page.Pgno > header.Commit || page.Pgno == lock ||
			len(page.Data) != int(header.PageSize) {
			return nil, ltxerr.ErrLTXCorrupted
		}
		if header.IsSnapshot() {
			expected := previous + 1
			if previous == lock-1 {
				expected++
			}
			if page.Pgno != expected {
				return nil, ltxerr.ErrLTXCorrupted
			}
		} else if previous >= page.Pgno {
			return nil, ltxerr.ErrLTXCorrupted
		}
		previous = page.Pgno

		offset := len(out)
		out = binary.BigEndian.AppendUint32(out, page.Pgno)
		out = binary.BigEndian.AppendUint16(out, 0)
		hash.Write(out[offset:])
		hash.Write(page.Data)
		out = appendLZ4Frame(out, page.Data)
		index = binary.AppendUvarint(index, uint64(page.Pgno))
		index = binary.AppendUvarint(index, uint64(offset))
		index = binary.AppendUvarint(index, uint64(len(out)-offset))
	}
	index = binary.AppendUvarint(index, 0)

	tail := len(out)
	out = append(out, make([]byte, ltx.PageHeaderSize)...)
	out = append(out, index...)
	out = binary.BigEndian.AppendUint64(out, uint64(len(index)))
	out = binary.BigEndian.AppendUint64(out, uint64(postApply))
	hash.Write(out[tail:])
	trailer := ltx.Trailer{
		PostApplyChecksum: postApply,
		FileChecksum:      ltx.ChecksumFlag | ltx.Checksum(hash.Sum64()),
	}
	if trailer.Validate(header) != nil || header.Commit == 0 && postApply != ltx.ChecksumFlag {
		return nil, ltxerr.ErrLTXCorrupted
	}
	return binary.BigEndian.AppendUint64(out, uint64(trailer.FileChecksum)), nil
}
