package explorer

import (
	"context"
	"errors"
	"io/fs"
	"math"
	"slices"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/Cell-Objects/mitosis-go/go/internal/explorer/image"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/records"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/scope"
	"github.com/Cell-Objects/mitosis-go/go/internal/history/shelf"
	"github.com/Cell-Objects/mitosis-go/go/internal/logtier"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/bucketstore"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/ltxerr"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/store"
)

type Explorer struct {
	Limits Limits
	bucket store.Store
	prefix string
}

func New(bucket store.Store, prefix string) *Explorer {
	return &Explorer{Limits: Usual, bucket: bucketstore.ReadOnly(bucket), prefix: prefix}
}

type Limits struct {
	Time  time.Duration
	Tries int
	Image image.Limits

	Tables           int
	Columns          int
	Rows             int
	Fetch            uint64
	Read             int
	Text, Blob, Name int
	Schema           int
	Answer           int
	Next             int
}

var Usual = Limits{
	Time: 8 * time.Second, Tries: 3,
	Image:  image.Limits{Block: 256 << 10, Read: 64 << 20, Size: 2 << 30},
	Tables: 100, Columns: 100, Rows: 50, Fetch: 16 << 20, Read: 1 << 20,
	Text: 2 << 10, Blob: 64, Name: 256, Schema: 4 << 10, Answer: 512 << 10, Next: 4 << 10,
}

type State string

const (
	Saved       State = "saved"
	NotSavedYet State = "not_saved_yet"
	None        State = "none"
)

type View struct {
	Object   Object `json:"object"`
	State    State  `json:"state"`
	Complete bool   `json:"complete"`
	Node     string `json:"node,omitempty"`

	Save      uint64    `json:"save,omitzero"`
	SavedAt   time.Time `json:"saved_at,omitzero"`
	Bytes     int64     `json:"bytes,omitzero"`
	AlarmAt   time.Time `json:"alarm_at,omitzero"`
	Tables    []Table   `json:"tables,omitzero"`
	TablesCut bool      `json:"tables_cut,omitempty"`
	Rows      *Rows     `json:"rows,omitempty"`
}

type Object struct {
	Class string `json:"class"`
	ID    string `json:"id"`
	Name  string `json:"name,omitempty"`
}

func (o Object) cell() string { return o.Class + ":" + o.ID }

func (e *Explorer) Look(ctx context.Context, q Question) (View, error) {
	if err := q.Check(); err != nil {
		return View{}, err
	}
	ctx, cancel := context.WithTimeoutCause(ctx, e.Limits.Time, ErrTooLong)
	defer cancel()
	view, err := e.find(ctx, q)
	switch {
	case err != nil && ctx.Err() != nil:
		return View{}, context.Cause(ctx)
	case err != nil:
		return View{}, err
	}
	return view, nil
}

func (e *Explorer) lookAt(ctx context.Context, id scope.ObjectID, q Question) (view View, err error) {
	for range e.Limits.Tries {
		if view, err = e.once(ctx, Object{Class: q.Class, ID: id.String()}, q); err == nil || !tidied(err) {
			break
		}
	}
	return view, err
}

func tidied(err error) bool {
	return errors.Is(err, fs.ErrNotExist) || errors.Is(err, ltxerr.ErrTxNotAvailable)
}

func (e *Explorer) once(ctx context.Context, object Object, q Question) (View, error) {
	view, cell := View{Object: object, Complete: true}, object.cell()
	opened, err := e.opened(ctx, cell, &view)
	if err != nil {
		return View{}, err
	}
	saves := shelf.New(e.bucket, e.prefix, cell)
	room, saved, err := outcome.Get(saves.Read(ctx, math.MaxUint64))
	switch {
	case err != nil:
		return View{}, err
	case !saved && !opened:
		view.State = None
		return view, nil
	case !saved:
		view.State = NotSavedYet
		return view, nil
	}
	view.State, view.Save = Saved, room.UpTo
	pages, err := image.Open(ctx, saves.Files(room.List), shelf.Plan(room.List), e.Limits.Image)
	if err != nil {
		return View{}, err
	}
	view.SavedAt, view.Bytes = pages.SavedAt, pages.Size()
	db, err := openDatabase(ctx, pages, e.Limits)
	if err != nil {
		return View{}, err
	}
	defer db.close()
	if err := db.describe(ctx, q, &view); err != nil {
		return View{}, db.why(err)
	}
	return view, nil
}

func (e *Explorer) opened(ctx context.Context, cell string, view *View) (bool, error) {
	var owner records.Owner
	var known bool
	var leases []records.NodeLease
	both, ctx := errgroup.WithContext(ctx)
	both.Go(func() (err error) {
		owner, known, err = outcome.Get(e.owner(ctx, cell))
		return err
	})
	both.Go(func() (err error) {
		leases, err = e.leases(ctx)
		return err
	})
	if err := both.Wait(); err != nil {
		return false, err
	}
	if owner.Node != "" && slices.ContainsFunc(leases, logIsOpen) {
		view.Complete, view.Node = false, owner.Node
	}
	return known, nil
}

func logIsOpen(lease records.NodeLease) bool {
	if lease.Log == nil {
		return false
	}
	state, known := lease.Log.LogState()
	return !known || state != logtier.LogStateSealed
}
