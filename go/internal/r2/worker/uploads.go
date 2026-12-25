package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/r2"
)

const (
	maxPart      = 10_000
	partOverhead = 256
	reapEvery    = 15 * time.Second
)

type upload struct {
	id     uint64
	worker string
	bucket string
	key    string
	slot   *room

	busy    int
	touched time.Time

	turn    chan struct{}
	parts   *r2.Upload
	over    bool
	flushed []uint32
	pending map[uint32]waitingPart
	held    int64
}

type waitingPart struct {
	body []byte
	room *room
}

func (u *upload) next() uint32 {
	if len(u.flushed) == 0 {
		return 1
	}
	return u.flushed[len(u.flushed)-1] + 1
}

func (u *upload) lock(ctx context.Context) error {
	select {
	case u.turn <- struct{}{}:
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}

func (u *upload) unlock() { <-u.turn }

func notOpen(id string) error { return fmt.Errorf("R2 multipart upload %s is not open", id) }

func (s *Service) find(c Caller, id string) (u *upload, done func(), ok bool) {
	number, err := strconv.ParseUint(id, 10, 64)
	s.mu.Lock()
	defer s.mu.Unlock()
	u = s.uploads[number]
	if err != nil || u == nil || u.worker != c.Worker {
		return nil, nil, false
	}
	u.busy++
	return u, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		u.busy--
		u.touched = s.options.Now()
	}, true
}

func (s *Service) open(c Caller, bucket, id string) (*upload, func(), error) {
	if err := check(c, &bucket); err != nil {
		return nil, nil, err
	}
	u, done, ok := s.find(c, id)
	if !ok {
		return nil, nil, notOpen(id)
	}
	if u.bucket != bucket {
		done()
		return nil, nil, fmt.Errorf("R2 multipart upload %s was opened for another key or binding", id)
	}
	return u, done, nil
}

func (s *Service) CreateUpload(ctx context.Context, c Caller, bucket, key string, options []byte, ticket Ticket) ([]byte, error) {
	var request r2.PutRequest
	if err := check(c, &bucket, key); err != nil {
		return nil, err
	}
	if err := decode("multipart", options, &request); err != nil {
		return nil, err
	}
	request.Verify = nil
	ctx, done, err := s.writing(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	if err := prove(ctx, ticket); err != nil {
		return nil, err
	}
	slot, ok := s.openCap.try(c.Worker, 1)
	if !ok {
		return nil, fmt.Errorf("%w: too many multipart uploads are open; complete or abort some", ErrLimit)
	}
	parts, err := s.store.BeginUpload(ctx, bucket, key, request)
	if err != nil {
		slot.release()
		return nil, err
	}
	u := &upload{
		worker: c.Worker, bucket: bucket, key: key, slot: slot, parts: parts,
		turn: make(chan struct{}, 1), pending: map[uint32]waitingPart{}, touched: s.options.Now(),
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for u.id == 0 || s.uploads[u.id] != nil {
		u.id = s.options.Random() & (1<<53 - 1)
	}
	s.uploads[u.id] = u
	return strconv.AppendUint(nil, u.id, 10), nil
}

func (s *Service) ResumeUpload(_ context.Context, c Caller, bucket, key, id string) ([]byte, error) {
	if err := check(c, &bucket, key); err != nil {
		return nil, err
	}
	u, done, ok := s.find(c, id)
	if !ok {
		return nil, fmt.Errorf("R2 multipart upload %s is not open on this node: cellobjects can resume an "+
			"upload within the node that created it, not across nodes or restarts", id)
	}
	defer done()
	if u.bucket != bucket || u.key != key {
		return nil, fmt.Errorf("R2 multipart upload %s was opened for another key or binding", id)
	}
	return strconv.AppendUint(nil, u.id, 10), nil
}

func (s *Service) Owns(c Caller, bucket, key, id string) error {
	if err := check(c, &bucket, key); err != nil {
		return err
	}
	u, done, ok := s.find(c, id)
	if !ok {
		return notOpen(id)
	}
	defer done()
	if u.bucket != bucket || u.key != key {
		return fmt.Errorf("R2 multipart upload %s was opened for another key or binding", id)
	}
	return nil
}

func (s *Service) UploadPart(ctx context.Context, c Caller, bucket, id string, number uint32, body Payload, ticket Ticket) ([]byte, error) {
	read, err := s.uploadPart(ctx, c, bucket, id, number, body, ticket)
	if err != nil {
		if body.Stream != nil && !read {
			body.Stream.Cancel(err)
		}
		return nil, err
	}
	return json.Marshal(map[string]uint32{"partNumber": number})
}

func (s *Service) uploadPart(ctx context.Context, c Caller, bucket, id string, number uint32, body Payload, ticket Ticket) (read bool, err error) {
	if number < 1 || number > maxPart {
		return false, fmt.Errorf("an R2 part number is 1 to %d, not %d", maxPart, number)
	}
	ctx, finished, err := s.writing(ctx)
	if err != nil {
		return false, err
	}
	defer finished()
	u, done, err := s.open(c, bucket, id)
	if err != nil {
		return false, err
	}
	defer done()
	if err := prove(ctx, ticket); err != nil {
		return false, err
	}

	if err := u.lock(ctx); err != nil {
		return false, err
	}
	inTurn := number == u.next()
	err = u.refuses(id, number)
	u.unlock()
	if err != nil {
		return false, err
	}
	part := arriving{service: s, upload: u, number: number, inTurn: inTurn}
	defer part.release()
	if body.Stream == nil {
		if int64(len(body.Inline)) > s.limits.UploadBacklog {
			return false, part.tooLarge()
		}
		part.body = body.Inline
		if !inTurn {
			err = part.reserve(ctx, int64(len(body.Inline)))
		}
	} else {
		if err := part.reserve(ctx, body.Stream.Length()); err != nil {
			return false, err
		}
		read = true
		flow := part.room
		if !inTurn {
			flow = nil
		}
		err = s.take(ctx, body.Stream, flow, part.keep)
		if errors.Is(err, ErrBody) {
			err = fmt.Errorf("R2 multipart part %d of upload %s: %w", number, id, err)
		}
	}
	if err != nil {
		return read, err
	}
	if err := u.lock(ctx); err != nil {
		return read, err
	}
	defer u.unlock()
	if err := u.refuses(id, number); err != nil {
		return read, err
	}
	return read, s.accept(ctx, &part)
}

func (u *upload) refuses(id string, number uint32) error {
	if u.over {
		return notOpen(id)
	}
	if slices.Contains(u.flushed, number) {
		return fmt.Errorf("R2 multipart part %d of upload %s was already handed to the object store, which appends "+
			"parts and cannot rewrite one: cellobjects replaces a part that is still waiting its turn, not one "+
			"already written. Send the replacement before the part in front of it, or open the upload again",
			number, id)
	}
	return nil
}

type arriving struct {
	service *Service
	upload  *upload
	number  uint32
	inTurn  bool
	body    []byte
	room    *room
	held    int64
}

func (p *arriving) tooLarge() error {
	return fmt.Errorf("%w: R2 multipart part %d is larger than %d bytes", ErrLimit, p.number, p.service.limits.UploadBacklog)
}

func (p *arriving) reserve(ctx context.Context, length int64) error {
	switch most := p.service.limits.UploadBacklog; {
	case length > most:
		return p.tooLarge()
	case length < 0 && p.inTurn:
		length = min(r2.Holds(length), most)
	case length < 0:
		length = min(64<<10, most)
	}
	if p.inTurn {
		room, err := p.service.flow.acquire(ctx, p.upload.worker, length)
		if err != nil {
			return err
		}
		p.room = room
	} else if err := p.runAhead(ctx, length+partOverhead); err != nil {
		return err
	}
	if p.body == nil {
		p.body = make([]byte, 0, length)
	}
	return nil
}

func (p *arriving) runAhead(ctx context.Context, bytes int64) error {
	u := p.upload
	if err := u.lock(ctx); err != nil {
		return err
	}
	defer u.unlock()
	replaced := int64(0)
	if old, ok := u.pending[p.number]; ok {
		replaced = old.room.bytes
	}
	if u.held-replaced+bytes > p.service.limits.UploadBacklog+partOverhead {
		return fmt.Errorf("%w: R2 multipart upload %d is holding %d bytes of parts waiting for part %d: cellobjects "+
			"hands parts to the object store in ascending order, so upload the parts in front of the ones running ahead",
			ErrLimit, u.id, u.held, u.next())
	}
	if p.room == nil {
		room, ok := p.service.backlog.try(u.worker, bytes)
		if !ok {
			return p.crowded()
		}
		p.room = room
	} else if !p.room.grow(bytes) {
		return p.crowded()
	}
	u.held += bytes
	p.held += bytes
	return nil
}

func (p *arriving) crowded() error {
	return fmt.Errorf("%w: no memory is free for part %d, which runs ahead of part %d: upload the parts in order",
		ErrLimit, p.number, p.upload.next())
}

func (p *arriving) keep(ctx context.Context, chunk []byte) error {
	if need := len(p.body) + len(chunk); need > cap(p.body) {
		if int64(need) > p.service.limits.UploadBacklog {
			return p.tooLarge()
		}
		size := min(max(int64(need), 2*int64(cap(p.body))), p.service.limits.UploadBacklog)
		more := size - int64(cap(p.body))
		if p.inTurn {
			if !p.room.grow(more) {
				return fmt.Errorf("%w: no memory is free for the rest of part %d, which came without a length",
					ErrLimit, p.number)
			}
		} else if err := p.runAhead(ctx, more); err != nil {
			return err
		}
		larger := make([]byte, len(p.body), size)
		copy(larger, p.body)
		p.body = larger
	}
	p.body = append(p.body, chunk...)
	return nil
}

func (p *arriving) release() {
	p.room.release()
	if p.held == 0 {
		return
	}
	_ = p.upload.lock(context.Background())
	p.upload.held -= p.held
	p.upload.unlock()
}

func (s *Service) accept(ctx context.Context, p *arriving) error {
	u := p.upload
	if p.number != u.next() {
		if old, ok := u.pending[p.number]; ok {
			u.drop(p.number, old)
		}
		u.pending[p.number] = waitingPart{p.body, p.room}
		p.room, p.held = nil, 0
		return nil
	}
	if old, ok := u.pending[p.number]; ok {
		u.drop(p.number, old)
	}
	ctx, stop := s.storing(ctx)
	defer stop()
	label := func(number uint32) string { return fmt.Sprintf("R2 multipart part %d of %s", number, u.key) }
	if err := u.store(ctx, label(p.number), p.number, p.body); err != nil {
		return s.fail(ctx, u, err)
	}
	p.body = nil
	for {
		number := u.next()
		part, ok := u.pending[number]
		if !ok {
			return nil
		}
		err := u.store(ctx, label(number), number, part.body)
		u.drop(number, part)
		if err != nil {
			return s.fail(ctx, u, err)
		}
	}
}

func (u *upload) store(ctx context.Context, label string, number uint32, body []byte) error {
	if err := u.parts.PutPart(ctx, label, body); err != nil {
		return err
	}
	u.flushed = append(u.flushed, number)
	return nil
}

func (u *upload) drop(number uint32, part waitingPart) {
	u.held -= part.room.bytes
	part.room.release()
	delete(u.pending, number)
}

func (s *Service) fail(ctx context.Context, u *upload, err error) error {
	s.forget(u)
	if aborted := s.finish(ctx, u); aborted != nil {
		s.options.Logger.Warn("a failed R2 upload could not be aborted", "key", u.key, logline.Error(aborted))
	}
	return err
}

func (s *Service) forget(u *upload) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.forgetLocked(u)
}

func (s *Service) forgetIdle(u *upload) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return u.busy == 0 && s.forgetLocked(u)
}

func (s *Service) forgetLocked(u *upload) bool {
	if s.uploads[u.id] != u {
		return false
	}
	delete(s.uploads, u.id)
	return true
}

func (s *Service) finish(ctx context.Context, u *upload) error {
	if u.over {
		return nil
	}
	u.over = true
	for number, part := range u.pending {
		u.drop(number, part)
	}
	u.slot.release()
	return u.parts.Abort(ctx)
}

func (s *Service) CompleteUpload(ctx context.Context, c Caller, bucket, id string, numbers []uint32, ticket Ticket) ([]byte, error) {
	ctx, finished, err := s.writing(ctx)
	if err != nil {
		return nil, err
	}
	defer finished()
	u, done, err := s.open(c, bucket, id)
	if err != nil {
		return nil, err
	}
	defer done()
	if err := prove(ctx, ticket); err != nil {
		return nil, err
	}
	if !s.forget(u) {
		return nil, notOpen(id)
	}
	ctx, stop := s.storing(ctx)
	defer stop()
	_ = u.lock(context.WithoutCancel(ctx))
	defer u.unlock()
	if u.over {
		return nil, notOpen(id)
	}
	object, err := u.complete(ctx, id, numbers)
	if err != nil {
		return nil, s.fail(ctx, u, err)
	}
	_ = s.finish(ctx, u)
	return json.Marshal(object)
}

func (u *upload) complete(ctx context.Context, id string, numbers []uint32) (r2.Object, error) {
	if len(numbers) < len(u.flushed) || !slices.Equal(numbers[:len(u.flushed)], u.flushed) {
		return r2.Object{}, fmt.Errorf("R2 multipart complete of upload %s names %s, which does not start with the parts "+
			"already written in order (%s); cellobjects hands parts to the object store as they arrive, so a "+
			"completion may add to that order but not rewrite it", id, list(numbers), list(u.flushed))
	}
	for _, number := range numbers[len(u.flushed):] {
		part, ok := u.pending[number]
		if !ok {
			return r2.Object{}, fmt.Errorf("R2 multipart complete of upload %s names part %d, which was never uploaded",
				id, number)
		}
		err := u.store(ctx, fmt.Sprintf("R2 multipart part %d of upload %s", number, id), number, part.body)
		u.drop(number, part)
		if err != nil {
			return r2.Object{}, err
		}
	}
	return u.parts.Complete(ctx, "R2 multipart complete of upload "+id)
}

func list(numbers []uint32) string {
	texts := make([]string, len(numbers))
	for i, number := range numbers {
		texts[i] = strconv.FormatUint(uint64(number), 10)
	}
	return "[" + strings.Join(texts, ", ") + "]"
}

func (s *Service) AbortUpload(ctx context.Context, c Caller, bucket, id string, ticket Ticket) error {
	if err := check(c, &bucket); err != nil {
		return err
	}
	u, done, ok := s.find(c, id)
	if !ok {
		return nil
	}
	defer done()
	if u.bucket != bucket {
		return fmt.Errorf("R2 multipart upload %s was opened for another key or binding", id)
	}
	if err := prove(ctx, ticket); err != nil {
		return err
	}
	if !s.forget(u) {
		return nil
	}
	ctx = context.WithoutCancel(ctx)
	_ = u.lock(ctx)
	defer u.unlock()
	if err := s.finish(ctx, u); err != nil {
		return fmt.Errorf("R2 multipart abort of upload %s: %w", id, err)
	}
	return nil
}

type reading struct {
	cancel context.CancelCauseFunc
	flow   *room

	mu    sync.Mutex
	since time.Time
}

func (r *reading) waits(now time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.since = now
}

func (r *reading) moves() { r.waits(time.Time{}) }

func (r *reading) silent(now time.Time) time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.since.IsZero() {
		return 0
	}
	return now.Sub(r.since)
}

func (s *Service) watch(r *reading) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.readings[r] = true
}

func (s *Service) unwatch(r *reading) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.readings, r)
}

func (s *Service) Run(ctx context.Context) {
	every := func(work func()) {
		ticker := time.NewTicker(reapEvery)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				work()
			}
		}
	}
	var wait sync.WaitGroup
	wait.Go(func() { every(s.expire) })
	wait.Go(func() { every(func() { s.sweep(ctx) }) })
	wait.Wait()
}

func (s *Service) Reap(ctx context.Context) {
	s.expire()
	s.sweep(ctx)
}

func (s *Service) expire() {
	now := s.options.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	for r := range s.readings {
		silent := r.silent(now)
		if silent >= s.limits.Idle ||
			silent >= s.limits.Stall && r.flow != nil && s.flow.pressed(r.flow.worker) {
			r.cancel(ErrExpired)
		}
	}
}

func (s *Service) sweep(ctx context.Context) {
	now := s.options.Now()
	s.discard(ctx, s.matching(func(u *upload) bool {
		return u.busy == 0 && now.Sub(u.touched) >= s.limits.Idle
	}))
	s.store.RetryAborts(ctx)
}

func (s *Service) discard(ctx context.Context, uploads []*upload) {
	var wait sync.WaitGroup
	slots := make(chan struct{}, 16)
	for _, u := range uploads {
		slots <- struct{}{}
		if ctx.Err() != nil || !s.forgetIdle(u) {
			<-slots
			continue
		}
		wait.Go(func() {
			defer func() { <-slots }()
			_ = u.lock(context.WithoutCancel(ctx))
			defer u.unlock()
			if err := s.finish(ctx, u); err != nil {
				s.options.Logger.Warn("an abandoned R2 upload could not be aborted", "key", u.key, logline.Error(err))
			}
		})
	}
	wait.Wait()
}
