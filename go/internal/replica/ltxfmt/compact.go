package ltxfmt

import (
	"io"

	"github.com/superfly/ltx"

	"github.com/Cell-Objects/mitosis-go/go/internal/replica/ltxerr"
)

type Range struct {
	Min, Max ltx.TXID
}

type CompactOptions struct {
	KeepSums    bool
	HeaderFlags uint32
	Min         ltx.TXID
	Ranges      []Range
}

type compactInput struct {
	decoder *Decoder
	page    ltx.PageHeader
	data    []byte
}

func Compact(w io.Writer, readers []io.Reader, opts CompactOptions) (ltx.Header, error) {
	header, err := compact(w, readers, opts)
	if err != nil {
		return ltx.Header{}, err
	}
	return header, nil
}

func compact(w io.Writer, readers []io.Reader, opts CompactOptions) (header ltx.Header, err error) {
	if len(readers) == 0 {
		return header, ltxerr.ErrLTXCorrupted
	}
	inputs := make([]compactInput, len(readers))
	for i, r := range readers {
		inputs[i].decoder = NewDecoder(r)
		if err := inputs[i].decoder.DecodeHeader(); err != nil {
			return header, err
		}
	}

	first := inputs[0].decoder.header
	last := inputs[len(inputs)-1].decoder.header
	minTXID := first.MinTXID
	if opts.Min != 0 {
		minTXID = opts.Min
		if len(opts.Ranges) != len(inputs) || minTXID < first.MinTXID || minTXID > first.MaxTXID ||
			minTXID != first.MinTXID && opts.HeaderFlags&ltx.HeaderFlagNoChecksum == 0 {
			return header, ltxerr.ErrLTXCorrupted
		}
		for i, want := range opts.Ranges {
			got := inputs[i].decoder.header
			if (Range{got.MinTXID, got.MaxTXID}) != want {
				return header, ltxerr.ErrLTXCorrupted
			}
		}
	}
	for i := 1; i < len(inputs); i++ {
		previous, current := inputs[i-1].decoder.header, inputs[i].decoder.header
		if previous.PageSize != current.PageSize ||
			!ltx.IsContiguous(previous.MaxTXID, current.MinTXID, current.MaxTXID) {
			return header, ltxerr.ErrLTXCorrupted
		}
	}

	flags, pre, post := opts.HeaderFlags, first.PreApplyChecksum, ltx.Checksum(0)
	if opts.KeepSums && (first.NoChecksum() || last.NoChecksum()) {
		flags |= ltx.HeaderFlagNoChecksum
	}
	if flags&ltx.HeaderFlagNoChecksum != 0 {
		pre = 0
	}
	enc, err := newBlockEncoder(w)
	if err != nil {
		return header, err
	}
	header = ltx.Header{
		Version:          ltx.Version,
		Flags:            flags,
		PageSize:         first.PageSize,
		Commit:           last.Commit,
		MinTXID:          minTXID,
		MaxTXID:          last.MaxTXID,
		Timestamp:        last.Timestamp,
		PreApplyChecksum: pre,
	}
	if err := enc.encodeHeader(header); err != nil {
		return header, err
	}
	for i := range inputs {
		inputs[i].data = make([]byte, first.PageSize)
	}
	for {
		pgno, err := fillPages(inputs)
		if err != nil {
			return header, err
		}
		if pgno == 0 {
			break
		}
		if err := writePage(enc, inputs, pgno, last.Commit); err != nil {
			return header, err
		}
	}
	for i := range inputs {
		if err := inputs[i].decoder.Close(); err != nil {
			return header, err
		}
	}
	if flags&ltx.HeaderFlagNoChecksum == 0 {
		post = inputs[len(inputs)-1].decoder.trailer.PostApplyChecksum
	}
	return header, enc.close(post)
}

func fillPages(inputs []compactInput) (uint32, error) {
	lowest := uint32(0)
	for i := range inputs {
		input := &inputs[i]
		if input.page.IsZero() {
			page, ok, err := input.decoder.DecodePage(input.data)
			if err != nil {
				return 0, err
			}
			if !ok {
				continue
			}
			input.page = page
		}
		if lowest == 0 || input.page.Pgno < lowest {
			lowest = input.page.Pgno
		}
	}
	return lowest, nil
}

func writePage(enc *blockEncoder, inputs []compactInput, pgno, commit uint32) error {
	written := false
	for i := len(inputs) - 1; i >= 0; i-- {
		input := &inputs[i]
		if input.page.Pgno != pgno {
			continue
		}
		page := input.page
		input.page = ltx.PageHeader{}
		if written || pgno > commit {
			continue
		}
		written = true
		if err := enc.encodePage(page, input.data); err != nil {
			return err
		}
	}
	return nil
}
