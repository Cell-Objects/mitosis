package takeover

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/url"

	facetplace "github.com/Cell-Objects/mitosis-go/go/internal/facets/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/decisions"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/bundle"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/ltxerr"
)

const truncateAfterDeclaredLoss = decisions.TruncateAfterDeclaredLoss

type lossPass struct {
	dead    string
	epoch   uint64
	name    string
	note    string
	record  string
	damaged []string
	tails   rows
	dropped []droppedRun
	kept    map[string]bool
	again   bool
	refused []refusedChain
}

type droppedRun struct {
	Cell        string
	Epoch       uint64
	From, To    uint64
	KeptThrough uint64
	rows        []txRow
}

type refusedChain struct {
	Cell  string `json:"cell"`
	Epoch uint64 `json:"epoch"`
	Error string `json:"error"`
}

const noteOfDamage = "rows after a hole left by a damaged bundle, which has a loss record of its own, or by a declared loss were not uploaded, so each cell opens at its hole; their bytes are kept in the objects named"

func newLossPass(dead string, epoch uint64) *lossPass {
	return &lossPass{dead: dead, epoch: epoch, name: fmt.Sprintf("%s.e%d.dropped", dead, epoch), kept: map[string]bool{},
		note: "rows after a hole left by the declared loss were not uploaded, so each cell opens at its hole; their bytes are kept in the objects named"}
}

func chainRefused(err error) bool {
	return errors.Is(err, ltxerr.ErrTxNotAvailable) || errors.Is(err, ltxerr.ErrLTXMissing) ||
		errors.Is(err, ltxerr.ErrLTXCorrupted) || errors.Is(err, ltxerr.ErrChecksumMismatch)
}

type chainAnswer struct {
	covered bool
	end     uint64
	refused error
}

func (r *Recoverer) truncate(ctx context.Context, held *claim, loss *lossPass, cells []cellRows) ([]cellRows, error) {
	answers := make([]chainAnswer, len(cells))
	var asked []int
	for at, cell := range cells {
		if len(cell.rows) > 0 {
			asked = append(asked, at)
		}
	}
	type answered struct {
		at int
		chainAnswer
	}
	err := unordered(ctx, held, uploadConcurrency, asked,
		func(ctx context.Context, at int) (answered, error) {
			cell := cells[at]
			last := cell.rows[len(cell.rows)-1].txid
			if r.Cells.CoveredTxid(ctx, cell.cell, cell.epoch, last) >= last {
				return answered{at, chainAnswer{covered: true}}, nil
			}
			end, err := r.Cells.ChainEnd(ctx, cell.cell, cell.epoch)
			if err != nil && chainRefused(err) {
				return answered{at, chainAnswer{refused: err}}, nil
			}
			if err != nil {
				return answered{}, fmt.Errorf("the epoch chain of %s through epoch %d: %w", cell.cell, cell.epoch, err)
			}
			return answered{at, chainAnswer{end: end}}, nil
		},
		func(got answered, err error) error {
			if err != nil {
				return err
			}
			answers[got.at] = got.chainAnswer
			return nil
		})
	if err != nil {
		return nil, err
	}
	kept := cells[:0:0]
	for at, cell := range cells {
		if len(cell.rows) == 0 {
			continue
		}
		answer := answers[at]
		if answer.covered {
			cell.covered = true
			kept = append(kept, cell)
			continue
		}
		if answer.refused != nil {
			loss.refused = append(loss.refused, refusedChain{cell.cell, cell.epoch, answer.refused.Error()})
			kept = append(kept, cell)
			continue
		}
		end := answer.end
		cell.dropThrough(end)
		cell.rows = loss.filled(cell, end+1)
		next, run := end+1, 0
		for run < len(cell.rows) && cell.rows[run].txid == next {
			next++
			run++
		}
		if run < len(cell.rows) {
			loss.drop(cell, cell.rows[run:], end+uint64(run))
		}
		if run > 0 {
			cell.rows = cell.rows[:run]
			kept = append(kept, cell)
		}
	}
	return kept, nil
}

func (l *lossPass) filled(cell cellRows, next uint64) []txRow {
	out := make([]txRow, 0, len(cell.rows))
	for at, row := range cell.rows {
		for ; next < row.txid; next++ {
			data, ok := l.tails[rowKey{cell.cell, cell.epoch, next}]
			if !ok {
				return append(out, cell.rows[at:]...)
			}
			out = append(out, txRow{next, data})
		}
		out, next = append(out, row), row.txid+1
	}
	return out
}

func (l *lossPass) drop(cell cellRows, dropped []txRow, keptThrough uint64) {
	rows := make([]txRow, len(dropped))
	for at, row := range dropped {
		rows[at] = txRow{txid: row.txid, data: bytes.Clone(row.data)}
	}
	l.dropped = append(l.dropped, droppedRun{
		Cell: cell.cell, Epoch: cell.epoch, From: dropped[0].txid, To: dropped[len(dropped)-1].txid,
		KeptThrough: keptThrough, rows: rows,
	})
}

func (r *Recoverer) recordDropped(ctx context.Context, loss *lossPass) error {
	if loss == nil || len(loss.dropped) == 0 && len(loss.refused) == 0 {
		return nil
	}
	type run struct {
		Cell        string   `json:"cell"`
		Epoch       uint64   `json:"epoch"`
		From        uint64   `json:"from_txid"`
		To          uint64   `json:"to_txid"`
		KeptThrough uint64   `json:"opens_at_txid"`
		TXIDs       []uint64 `json:"txids"`
		Bytes       string   `json:"bytes"`
		Facet       bool     `json:"facet,omitempty"`
		Note        string   `json:"note,omitempty"`
	}
	runs := make([]run, len(loss.dropped))
	for at, dropped := range loss.dropped {
		entries := make([]bundle.Entry, len(dropped.rows))
		txids := make([]uint64, len(dropped.rows))
		for i, row := range dropped.rows {
			entries[i] = bundle.Entry{Cell: dropped.Cell, CellEpoch: dropped.Epoch, TXID: row.txid, Bytes: row.data}
			txids[i] = row.txid
		}
		body, err := bundle.Encode(entries)
		if err != nil {
			return err
		}
		key := fmt.Sprintf("log/%s/%s.e%d.%d-%d.bundle", loss.name, url.PathEscape(dropped.Cell), dropped.Epoch, dropped.From, dropped.To)
		if err := r.Bucket.Put(ctx, key, body); err != nil {
			return err
		}
		runs[at] = run{Cell: dropped.Cell, Epoch: dropped.Epoch, From: dropped.From, To: dropped.To,
			KeptThrough: dropped.KeptThrough, TXIDs: txids, Bytes: key}
		if facetplace.IsFacet(dropped.Cell) {
			runs[at].Facet = true
			runs[at].Note = "a facet of a room: if the room does not list it any more, it was deleted before the loss, and nothing of it is missing"
		}
	}
	body, err := json.Marshal(struct {
		Leader       string         `json:"leader"`
		Epoch        uint64         `json:"epoch"`
		DeclaredBy   string         `json:"declared_by"`
		DeclaredAtMs uint64         `json:"declared_at_ms"`
		Note         string         `json:"note"`
		Dropped      []run          `json:"dropped"`
		ChainRefused []refusedChain `json:"chain_refused,omitempty"`
	}{loss.dead, loss.epoch, r.self.String(), r.Clock.WallMs(), loss.note, runs, loss.refused})
	if err != nil {
		return err
	}
	if err := r.Bucket.Put(ctx, "log/"+loss.name+".json", body); err != nil {
		return err
	}
	r.Log.Warn("declared bounded loss: rows after a hole not uploaded; their bytes are kept beside the loss record",
		"dead", loss.dead, "epoch", loss.epoch, "runs", len(runs), "record", "log/"+loss.name+".json",
		slog.Any("cells", cellsOf(loss.dropped)), slog.Any("chain_refused", loss.refused))
	return nil
}

func (r *Recoverer) supersedeDropped(ctx context.Context, dead string, epoch uint64) {
	key := fmt.Sprintf("log/%s.e%d.dropped.json", dead, epoch)
	if err := r.markSuperseded(ctx, key); err != nil {
		r.Log.Warn("could not mark an earlier loss record superseded", "record", key, logline.Error(err))
	}
}

func (r *Recoverer) markSuperseded(ctx context.Context, key string) error {
	body, found, err := outcome.Get(r.Bucket.Get(ctx, key))
	if err != nil || !found {
		return err
	}
	var record map[string]any
	if err := json.Unmarshal(body, &record); err != nil {
		return err
	}
	if record == nil {
		return errors.New("the loss record is not an object")
	}
	if record["superseded_by"] != nil {
		return nil
	}
	record["superseded_by"] = r.Node
	record["superseded_at_ms"] = r.Clock.WallMs()
	record["note"] = "superseded: a later pass of this recovery found a witness and uploaded every row; nothing listed here was lost"
	if body, err = json.Marshal(record); err != nil {
		return err
	}
	return r.Bucket.Put(ctx, key, body)
}

func cellsOf(dropped []droppedRun) []string {
	var cells []string
	for _, run := range dropped {
		if len(cells) == 0 || cells[len(cells)-1] != run.Cell {
			cells = append(cells, run.Cell)
		}
	}
	return cells
}
