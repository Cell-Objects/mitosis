package wire

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/peer"
)

const (
	appendMagic = "CLA1"
	tailMagic   = "CLT2"
	entryMagic  = "CLE1"
	batchMagic  = "CLB1"
)

type Entry struct {
	Seq       uint64
	Cell      string
	CellEpoch uint64
	Txid      uint64
	Bytes     []byte
}

type AppendReq struct {
	Leader     string
	Epoch      uint64
	TruncateTo uint64
	Entries    []Entry
}

type TailRange struct {
	FragmentEpoch uint64
	Base          uint64
	End           uint64
	Complete      bool
}

type TailResp struct {
	Range   TailRange
	Entries []Entry
}

type CommittedBatch struct {
	State   FollowerState
	Entries []Entry
}

func ValidateLogLeader(leader string) error {
	node, generation, split := strings.Cut(leader, "/")
	if !peer.ValidIdentity(node) || split && !peer.ValidIdentity(generation) {
		return errors.New("must be a safe node name of 1 to 128 ASCII letters, numbers, dots, dashes, or underscores")
	}
	return nil
}

func appendEntry(out []byte, entry *Entry) []byte {
	le := binary.LittleEndian
	out = append(out, entryMagic...)
	out = le.AppendUint64(out, entry.Seq)
	out = le.AppendUint16(out, uint16(len(entry.Cell)))
	out = append(out, entry.Cell...)
	out = le.AppendUint64(out, entry.CellEpoch)
	out = le.AppendUint64(out, entry.Txid)
	out = le.AppendUint32(out, uint32(len(entry.Bytes)))
	return append(out, entry.Bytes...)
}

func appendEntries(out []byte, entries []Entry) []byte {
	out = binary.LittleEndian.AppendUint32(out, uint32(len(entries)))
	for at := range entries {
		out = appendEntry(out, &entries[at])
	}
	return out
}

func entriesSize(entries []Entry) int {
	size := 4
	for at := range entries {
		size += 34 + len(entries[at].Cell) + len(entries[at].Bytes)
	}
	return size
}

func EncodeAppend(req *AppendReq) []byte {
	le := binary.LittleEndian
	out := make([]byte, 0, 22+len(req.Leader)+entriesSize(req.Entries))
	out = append(out, appendMagic...)
	out = le.AppendUint16(out, uint16(len(req.Leader)))
	out = append(out, req.Leader...)
	out = le.AppendUint64(out, req.Epoch)
	out = le.AppendUint64(out, req.TruncateTo)
	return appendEntries(out, req.Entries)
}

func EncodeTailResp(resp *TailResp) []byte {
	le := binary.LittleEndian
	out := make([]byte, 0, 29+entriesSize(resp.Entries))
	out = append(out, tailMagic...)
	out = le.AppendUint64(out, resp.Range.FragmentEpoch)
	out = le.AppendUint64(out, resp.Range.Base)
	out = le.AppendUint64(out, resp.Range.End)
	if resp.Range.Complete {
		out = append(out, 1)
	} else {
		out = append(out, 0)
	}
	return appendEntries(out, resp.Entries)
}

func EncodeCommittedBatch(state FollowerState, entries []Entry) []byte {
	le := binary.LittleEndian
	out := make([]byte, 0, 36+entriesSize(entries)+sha256.Size)
	out = append(out, batchMagic...)
	out = le.AppendUint64(out, state.FragmentEpoch)
	out = le.AppendUint64(out, state.Base)
	out = le.AppendUint64(out, state.End)
	out = le.AppendUint64(out, state.SealedTo)
	out = appendEntries(out, entries)
	digest := sha256.Sum256(out)
	return append(out, digest[:]...)
}

type reader struct {
	buf []byte
	err error
}

func (r *reader) take(n int, what string) []byte {
	if r.err != nil {
		return nil
	}
	if len(r.buf) < n {
		r.err = fmt.Errorf("log wire: truncated %s", what)
		return nil
	}
	head := r.buf[:n]
	r.buf = r.buf[n:]
	return head
}

func (r *reader) u16(what string) uint16 {
	if b := r.take(2, what); b != nil {
		return binary.LittleEndian.Uint16(b)
	}
	return 0
}

func (r *reader) u32(what string) uint32 {
	if b := r.take(4, what); b != nil {
		return binary.LittleEndian.Uint32(b)
	}
	return 0
}

func (r *reader) u64(what string) uint64 {
	if b := r.take(8, what); b != nil {
		return binary.LittleEndian.Uint64(b)
	}
	return 0
}

func (r *reader) string(what string) string {
	raw := r.take(int(r.u16(what)), what)
	if r.err == nil && !utf8.Valid(raw) {
		r.err = fmt.Errorf("log wire: %s not utf-8", what)
	}
	if r.err != nil {
		return ""
	}
	return string(raw)
}

func (r *reader) entry() Entry {
	magic := r.take(4, "entry magic")
	if r.err == nil && string(magic) != entryMagic {
		r.err = errors.New("log wire: bad entry magic")
	}
	entry := Entry{
		Seq:       r.u64("entry seq"),
		Cell:      r.string("entry cell"),
		CellEpoch: r.u64("entry cell_epoch"),
		Txid:      r.u64("entry txid"),
	}
	size := r.u32("entry len")
	entry.Bytes = append([]byte{}, r.take(int(size), "entry bytes")...)
	return entry
}

func (r *reader) entries(what string) []Entry {
	count := r.u32(what)
	entries := make([]Entry, 0, min(count, 4096))
	for range count {
		entry := r.entry()
		if r.err != nil {
			return nil
		}
		entries = append(entries, entry)
	}
	if r.err == nil && len(r.buf) != 0 {
		r.err = fmt.Errorf("log wire: trailing bytes after %s", what)
	}
	return entries
}

func DecodeAppend(body []byte) (AppendReq, error) {
	r := reader{buf: body}
	magic := r.take(4, "append magic")
	if r.err == nil && string(magic) != appendMagic {
		r.err = errors.New("log wire: bad append magic")
	}
	leader := r.string("append leader")
	if r.err == nil {
		if err := ValidateLogLeader(leader); err != nil {
			r.err = fmt.Errorf("invalid log leader identity: %w", err)
		}
	}
	req := AppendReq{
		Leader:     leader,
		Epoch:      r.u64("append epoch"),
		TruncateTo: r.u64("append truncate_to"),
	}
	req.Entries = r.entries("append")
	if r.err != nil {
		return AppendReq{}, r.err
	}
	return req, nil
}

func DecodeTailResp(body []byte) (TailResp, error) {
	r := reader{buf: body}
	magic := r.take(4, "tail magic")
	if r.err == nil && string(magic) != tailMagic {
		r.err = errors.New("log wire: bad tail magic")
	}
	tail := TailRange{
		FragmentEpoch: r.u64("tail fragment_epoch"),
		Base:          r.u64("tail base"),
		End:           r.u64("tail end"),
	}
	if r.err == nil && tail.Base > tail.End {
		r.err = errors.New("log wire: tail base is above its end")
	}
	if complete := r.take(1, "tail completeness"); r.err == nil {
		if complete[0] > 1 {
			r.err = errors.New("log wire: invalid tail completeness")
		}
		tail.Complete = complete[0] == 1
	}
	entries := r.entries("tail")
	if r.err == nil && tail.Complete && !TailCoversSealedRange(tail.Base, tail.End, entries) {
		r.err = errors.New("log wire: complete tail does not cover its range")
	}
	if r.err != nil {
		return TailResp{}, r.err
	}
	return TailResp{Range: tail, Entries: entries}, nil
}

func DecodeCommittedBatch(file []byte) (CommittedBatch, error) {
	if len(file) < sha256.Size {
		return CommittedBatch{}, errors.New("follower batch is shorter than its digest")
	}
	payload, stored := file[:len(file)-sha256.Size], file[len(file)-sha256.Size:]
	if sha256.Sum256(payload) != [sha256.Size]byte(stored) {
		return CommittedBatch{}, errors.New("follower batch digest mismatch")
	}
	r := reader{buf: payload}
	magic := r.take(4, "follower batch magic")
	if r.err == nil && string(magic) != batchMagic {
		r.err = errors.New("bad follower batch magic")
	}
	state := FollowerState{
		FragmentEpoch: r.u64("follower batch epoch"),
		Base:          r.u64("follower batch base"),
		End:           r.u64("follower batch end"),
		SealedTo:      r.u64("follower batch seal"),
	}
	entries := r.entries("follower batch")
	if r.err != nil {
		return CommittedBatch{}, r.err
	}
	if len(entries) == 0 {
		return CommittedBatch{}, errors.New("follower batch has no entries")
	}
	if state.FragmentEpoch == 0 || state.Base > state.End || state.End != entries[len(entries)-1].Seq {
		return CommittedBatch{}, errors.New("follower batch state does not cover its entries")
	}
	for at := 1; at < len(entries); at++ {
		if entries[at].Seq != saturatingNext(entries[at-1].Seq) {
			return CommittedBatch{}, errors.New("follower batch entries are not contiguous")
		}
	}
	if entries[0].Seq <= state.Base {
		return CommittedBatch{}, errors.New("follower batch starts at or below its base")
	}
	return CommittedBatch{State: state, Entries: entries}, nil
}

func saturatingNext(seq uint64) uint64 {
	if seq == ^uint64(0) {
		return seq
	}
	return seq + 1
}

func TailCoversSealedRange(base, end uint64, entries []Entry) bool {
	if base > end {
		return false
	}
	covered := base
	for at := range entries {
		if covered == end {
			break
		}
		seq := entries[at].Seq
		if seq <= covered {
			continue
		}
		if seq-covered != 1 {
			return false
		}
		covered = seq
	}
	return covered == end
}

type AppendBatch struct {
	frames []AppendReq
}

func NewAppendBatch(first AppendReq) *AppendBatch {
	return &AppendBatch{frames: []AppendReq{first}}
}

func (b *AppendBatch) TryPush(req AppendReq) bool {
	if req.Leader != b.frames[0].Leader || req.Epoch != b.frames[0].Epoch {
		return false
	}
	b.frames = append(b.frames, req)
	return true
}

func (b *AppendBatch) Frames() []AppendReq { return b.frames }

func (b *AppendBatch) FrameCount() int { return len(b.frames) }

func (b *AppendBatch) EntryCount() int {
	count := 0
	for at := range b.frames {
		count += len(b.frames[at].Entries)
	}
	return count
}
