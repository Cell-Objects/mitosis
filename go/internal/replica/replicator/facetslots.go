package replicator

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/facets/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/restore"
)

const (
	facetDownloads       = 16
	facetDownloadsOfRoom = 8
	facetUploads         = 32
	facetUploadsOfRoom   = 16
)

type facetSlots struct {
	downloads   restore.Slots
	uploads     semaphore
	compactions workQueue
}

func newFacetSlots() facetSlots {
	return facetSlots{restore.NewSlots(facetDownloads), newSemaphore(facetUploads), workQueue{added: newSignal()}}
}

func (r *Replicator) downloadsOf(key cellKey) restore.Slots {
	if !place.IsFacet(key.cell) {
		return r.restoreSlots
	}
	r.cellsMu.Lock()
	defer r.cellsMu.Unlock()
	room := r.cells[cellKey{place.Room(key.cell), key.epoch}]
	if room == nil {
		return r.facets.downloads
	}
	if room.facetDownloads == nil {
		room.facetDownloads = restore.NewSlots(facetDownloadsOfRoom)
	}
	return slices.Concat(room.facetDownloads, r.facets.downloads)
}

func (r *Replicator) compactionsOf(stream string) *workQueue {
	if place.IsFacet(stream) {
		return &r.facets.compactions
	}
	return &r.compactions
}

func (r *Replicator) uploadsOf(c *cell) slots {
	if !place.IsFacet(c.key.cell) {
		return r.uploads
	}
	room := r.cells[cellKey{place.Room(c.key.cell), c.key.epoch}]
	if room == nil {
		return slots{r.facets.uploads}
	}
	if room.facetUploads == nil {
		room.facetUploads = newSemaphore(facetUploadsOfRoom)
	}
	return slots{room.facetUploads, r.facets.uploads}
}

const noteRetryPause = time.Second

var errNoteFirst = errors.New("the folder has no note yet")

func (r *Replicator) putNoteBeside(c *cell) {
	if !c.noting.Swap(true) && !r.tasks.spawn(func() { r.noteOfFacet(c) }) {
		c.noting.Store(false)
	}
}

func (r *Replicator) noteOfFacet(c *cell) {
	err := c.uploads.acquire(r.ctx)
	if err == nil {
		defer c.uploads.release()
		if err = c.lock.acquire(r.ctx); err == nil {
			if !c.hasEnded() {
				err = r.begin(r.ctx, c)
			}
			c.lock.release()
		}
	}
	if err != nil && !r.tasks.isStopped() {
		r.log.Warn("the note of a facet's folder was not put; none of its saves leaves before it, and it is tried again",
			"event", "facet_note_failed", "cell", c.key.cell, "epoch", c.key.epoch, logline.Error(err))
		r.pause(min(syncRetryPause<<min(c.noteFailures, 10), noteRetryPause))
		c.noteFailures++
	}
	c.noting.Store(false)
	r.dirtyShip.notify()
}

type slots []semaphore

func (s slots) acquire(ctx context.Context) error {
	for taken, slot := range s {
		if err := slot.acquire(ctx); err != nil {
			s[:taken].release()
			return err
		}
	}
	return nil
}

func (s slots) release() {
	for _, slot := range s {
		slot.release()
	}
}
