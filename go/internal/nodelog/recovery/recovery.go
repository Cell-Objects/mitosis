package recovery

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"strconv"
	"strings"
)

const CheckpointCells = 32

type CoveredCell struct {
	Cell    string `json:"cell"`
	Epoch   uint64 `json:"epoch"`
	Through uint64 `json:"through"`
}

type cellEpoch struct {
	cell  string
	epoch uint64
}

type Progress struct {
	prefix   string
	covered  map[cellEpoch]uint64
	pending  []CoveredCell
	readOnly bool
}

func NewProgress(session string) *Progress {
	return &Progress{prefix: "log/" + session + "/recovered/", covered: map[cellEpoch]uint64{}}
}

func (p *Progress) Prefix() string { return p.prefix }

func (p *Progress) Absorb(key string, body []byte) error {
	if key[strings.LastIndexByte(key, '/')+1:] != checkpointName(body) {
		return errors.New("checkpoint digest mismatch")
	}
	version, cells, err := decodeCheckpoint(body)
	if err != nil {
		return err
	}
	if version != 1 {
		return errors.New("unknown checkpoint version")
	}
	for _, cell := range cells {
		p.cover(cell)
	}
	return nil
}

func (p *Progress) cover(cell CoveredCell) {
	key := cellEpoch{cell.Cell, cell.Epoch}
	p.covered[key] = max(p.covered[key], cell.Through)
}

func (p *Progress) Through(cell string, epoch uint64) (uint64, bool) {
	through, ok := p.covered[cellEpoch{cell, epoch}]
	return through, ok
}

type Checkpoint struct {
	Key  string
	Body []byte
}

func (p *Progress) Completed(cell CoveredCell) (Checkpoint, bool) {
	p.cover(cell)
	if p.readOnly {
		return Checkpoint{}, false
	}
	p.pending = append(p.pending, cell)
	if len(p.pending) < CheckpointCells {
		return Checkpoint{}, false
	}
	body, err := encodeCheckpoint(p.pending)
	p.pending = nil
	if err != nil {
		return Checkpoint{}, false
	}
	return Checkpoint{Key: p.prefix + checkpointName(body), Body: body}, true
}

func (p *Progress) WriteFailed() { p.readOnly = true }

func checkpointName(body []byte) string {
	digest := sha256.Sum256(body)
	return hex.EncodeToString(digest[:]) + ".json"
}

type checkpointJSON struct {
	Version *uint32       `json:"version"`
	Cells   []CoveredCell `json:"cells"`
}

func encodeCheckpoint(cells []CoveredCell) ([]byte, error) {
	version := uint32(1)
	return json.Marshal(checkpointJSON{Version: &version, Cells: cells})
}

func decodeCheckpoint(body []byte) (version uint32, cells []CoveredCell, err error) {
	var in checkpointJSON
	if err := json.Unmarshal(body, &in); err != nil {
		return 0, nil, err
	}
	if in.Version == nil || in.Cells == nil {
		return 0, nil, errors.New("checkpoint: missing field")
	}
	return *in.Version, in.Cells, nil
}

func (c *CoveredCell) UnmarshalJSON(data []byte) error {
	var in struct {
		Cell    *string `json:"cell"`
		Epoch   *uint64 `json:"epoch"`
		Through *uint64 `json:"through"`
	}
	if err := json.Unmarshal(data, &in); err != nil {
		return err
	}
	if in.Cell == nil || in.Epoch == nil || in.Through == nil {
		return errors.New("covered cell: missing field")
	}
	*c = CoveredCell{Cell: *in.Cell, Epoch: *in.Epoch, Through: *in.Through}
	return nil
}

type Bundle struct {
	Key  string
	Size uint64
}

type flushOrder struct {
	epoch, seq uint64
	foreign    string
}

func bundleFlushOrder(key string) flushOrder {
	name := key[strings.LastIndexByte(key, '/')+1:]
	name, prefixed := strings.CutPrefix(name, "e")
	name, suffixed := strings.CutSuffix(name, ".ltxb")
	left, right, split := strings.Cut(name, "-")
	if prefixed && suffixed && split {
		epoch, epochOK := parseUint(left)
		seq, seqOK := parseUint(right)
		if epochOK && seqOK {
			return flushOrder{epoch: epoch, seq: seq}
		}
	}
	return flushOrder{math.MaxUint64, math.MaxUint64, key}
}

func parseUint(text string) (uint64, bool) {
	text = strings.TrimPrefix(text, "+")
	if strings.HasPrefix(text, "+") {
		return 0, false
	}
	value, err := strconv.ParseUint(text, 10, 64)
	return value, err == nil
}

func GatherWindows(bundles []Bundle, budget uint64) [][]string {
	type ordered struct {
		Bundle
		order flushOrder
	}
	sorted := make([]ordered, len(bundles))
	for at, bundle := range bundles {
		sorted[at] = ordered{bundle, bundleFlushOrder(bundle.Key)}
	}
	slices.SortStableFunc(sorted, func(a, b ordered) int {
		return cmp.Or(cmp.Compare(a.order.epoch, b.order.epoch), cmp.Compare(a.order.seq, b.order.seq),
			cmp.Compare(a.order.foreign, b.order.foreign))
	})
	windows := [][]string{{}}
	var held uint64
	for _, bundle := range sorted {
		open := len(windows) - 1
		sum := held + bundle.Size
		if sum < held {
			sum = math.MaxUint64
		}
		if len(windows[open]) > 0 && sum > budget {
			windows = append(windows, []string{bundle.Key})
			held = bundle.Size
			continue
		}
		windows[open] = append(windows[open], bundle.Key)
		held = sum
	}
	return windows
}
