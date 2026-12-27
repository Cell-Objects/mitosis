package ltxfmt

import (
	"bytes"
	"encoding/binary"
	"hash"
	"hash/crc64"
	"io"
	"math"

	"github.com/pierrec/lz4/v4"
	"github.com/superfly/ltx"

	"github.com/Cell-Objects/mitosis-go/go/internal/replica/ltxerr"
)

type decoderState int

const (
	stateHeader decoderState = iota
	statePages
	stateClose
	stateClosed
)

const legacyFrameFooter = 8

type Decoder struct {
	r       io.Reader
	state   decoderState
	header  ltx.Header
	trailer ltx.Trailer
	hash    hash.Hash64
	rolling ltx.Checksum

	compressed []byte
	frame      *lz4.Reader
	limited    io.LimitedReader
}

func NewDecoder(r io.Reader) *Decoder {
	return &Decoder{r: r, hash: crc64.New(isoTable)}
}

var isoTable = crc64.MakeTable(crc64.ISO)

func (d *Decoder) Header() ltx.Header { return d.header }

func (d *Decoder) Trailer() ltx.Trailer { return d.trailer }

func readFull(r io.Reader, b []byte) error {
	_, err := io.ReadFull(r, b)
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}

func ParseHeader(b []byte) (ltx.Header, error) {
	var header ltx.Header
	if err := header.UnmarshalBinary(b); err != nil {
		return ltx.Header{}, ltxerr.ErrLTXCorrupted
	}
	return header, nil
}

func (d *Decoder) DecodeHeader() error {
	if d.state != stateHeader {
		return ltxerr.ErrLTXCorrupted
	}
	var b [ltx.HeaderSize]byte
	if err := readFull(d.r, b[:]); err != nil {
		return err
	}
	header, err := ParseHeader(b[:])
	if err != nil {
		return err
	}
	d.header = header
	if header.Validate() != nil {
		return ltxerr.ErrLTXCorrupted
	}
	d.hash.Write(b[:])
	if !header.NoChecksum() {
		d.rolling = ltx.ChecksumFlag
	}
	d.state = statePages
	return nil
}

func (d *Decoder) DecodePage(data []byte) (page ltx.PageHeader, ok bool, err error) {
	if d.state == stateClose {
		return page, false, nil
	}
	if d.state != statePages || len(data) != int(d.header.PageSize) {
		return page, false, ltxerr.ErrLTXCorrupted
	}
	var b [ltx.PageHeaderSize]byte
	if err := readFull(d.r, b[:]); err != nil {
		return page, false, err
	}
	page.Pgno = binary.BigEndian.Uint32(b[0:])
	page.Flags = binary.BigEndian.Uint16(b[4:])
	d.hash.Write(b[:])
	if page.IsZero() {
		d.state = stateClose
		return page, false, nil
	}
	if page.Validate() != nil {
		return page, false, ltxerr.ErrLTXCorrupted
	}
	if page.Flags&ltx.PageHeaderFlagSize != 0 {
		err = d.readBlock(data)
	} else {
		err = d.readLegacyFrame(data)
	}
	if err != nil {
		return page, false, err
	}
	d.hash.Write(data)
	if d.header.IsSnapshot() && !d.header.NoChecksum() && page.Pgno != d.header.LockPgno() {
		d.rolling = ltx.ChecksumFlag | (d.rolling ^ ltx.ChecksumPage(page.Pgno, data))
	}
	return page, true, nil
}

func (d *Decoder) readBlock(data []byte) error {
	var b [4]byte
	if err := readFull(d.r, b[:]); err != nil {
		return err
	}
	d.hash.Write(b[:])
	size := binary.BigEndian.Uint32(b[:])
	bound := lz4.CompressBlockBound(len(data))
	if uint64(size) > uint64(bound) {
		return ltxerr.ErrLTXCorrupted
	}
	if d.compressed == nil {
		d.compressed = make([]byte, bound)
	}
	if err := readFull(d.r, d.compressed[:size]); err != nil {
		return err
	}
	n, err := lz4.UncompressBlock(d.compressed[:size], data)
	if err != nil || n != len(data) {
		return ltxerr.ErrLTXCorrupted
	}
	return nil
}

func (d *Decoder) readLegacyFrame(data []byte) error {
	if d.frame == nil {
		d.frame = lz4.NewReader(nil)
	}
	d.limited = io.LimitedReader{R: d.r, N: math.MaxInt64}
	d.frame.Reset(&d.limited)
	if readFull(d.frame, data) != nil {
		return ltxerr.ErrLTXCorrupted
	}
	d.limited.N = legacyFrameFooter
	var extra [1]byte
	if _, err := io.ReadFull(d.frame, extra[:]); err != io.EOF {
		return ltxerr.ErrLTXCorrupted
	}
	return nil
}

func (d *Decoder) Close() error {
	if d.state == stateClosed {
		return nil
	}
	if d.state != stateClose {
		return ltxerr.ErrLTXCorrupted
	}
	rest, err := io.ReadAll(d.r)
	if err != nil {
		return err
	}
	if len(rest) < indexLenField+ltx.TrailerSize {
		return ltxerr.ErrLTXCorrupted
	}
	trailerAt := len(rest) - ltx.TrailerSize
	sizeAt := trailerAt - indexLenField
	if binary.BigEndian.Uint64(rest[sizeAt:]) != uint64(sizeAt) {
		return ltxerr.ErrLTXCorrupted
	}
	if _, err := DecodePageIndex(rest[:sizeAt]); err != nil {
		return err
	}
	if d.trailer.UnmarshalBinary(rest[trailerAt:]) != nil || d.trailer.Validate(d.header) != nil {
		return ltxerr.ErrLTXCorrupted
	}
	d.hash.Write(rest[:len(rest)-ltx.ChecksumSize])
	if ltx.ChecksumFlag|ltx.Checksum(d.hash.Sum64()) != d.trailer.FileChecksum {
		return ltxerr.ErrChecksumMismatch
	}
	if d.header.IsSnapshot() && !d.header.NoChecksum() && d.rolling != d.trailer.PostApplyChecksum {
		return ltxerr.ErrChecksumMismatch
	}
	d.state = stateClosed
	return nil
}

type Page struct {
	Pgno uint32
	Data []byte
}

func Verify(b []byte) (ltx.Header, error) {
	d := NewDecoder(bytes.NewReader(b))
	if err := d.DecodeHeader(); err != nil {
		return ltx.Header{}, err
	}
	data := make([]byte, d.header.PageSize)
	for {
		if _, ok, err := d.DecodePage(data); err != nil {
			return ltx.Header{}, err
		} else if !ok {
			return d.header, d.Close()
		}
	}
}

type File struct {
	Header  ltx.Header
	Trailer ltx.Trailer
	Pages   []Page
}

func DecodeFile(b []byte) (*File, error) {
	d := NewDecoder(bytes.NewReader(b))
	if err := d.DecodeHeader(); err != nil {
		return nil, err
	}
	file := &File{Header: d.header}
	for {
		data := make([]byte, d.header.PageSize)
		page, ok, err := d.DecodePage(data)
		if err != nil {
			return nil, err
		}
		if !ok {
			break
		}
		file.Pages = append(file.Pages, Page{page.Pgno, data})
	}
	if err := d.Close(); err != nil {
		return nil, err
	}
	file.Trailer = d.trailer
	return file, nil
}
