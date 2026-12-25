package bucket

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/hex"
	"errors"
	"io"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Op int

const (
	OpHead Op = iota
	OpGet
	OpPut
	OpDelete
	OpList
	OpCopy
	OpPart
	OpComplete
)

func (o Op) String() string {
	return [...]string{"head", "get", "put", "delete", "list", "copy", "part", "complete"}[o]
}

type FaultKind int

const (
	FaultNone FaultKind = iota
	FaultDefinite
	FaultAmbiguousApplied
	FaultAmbiguousLost
	FaultReject
	FaultStaleList
	FaultNoToken
)

type Fault struct {
	Kind   FaultKind
	Status int
	Delay  time.Duration
	Err    error
}

type FaultRule struct {
	Fault
	Ops       []Op
	KeyPrefix string
	Count     int
	Skip      int
}

type Hook func(op Op, key string) Fault

type memoryObject struct {
	body       []byte
	token      string
	modifiedMs int64
	attributes Attributes
}

type armedRule struct {
	FaultRule
	snapshot *memorySnapshot
}

type memorySnapshot struct {
	keys    []string
	objects map[string]*memoryObject
}

type Memory struct {
	name          string
	contentTokens bool
	repeated      func(key string, body []byte)
	bodies        map[string]map[[md5.Size]byte]bool
	written       func(key string, prior, body []byte)

	mu        sync.Mutex
	objects   map[string]*memoryObject
	keys      []string
	nextToken uint64
	rules     []*armedRule
	hook      Hook
	snapshot  *memorySnapshot
	now       func() time.Time
	sleep     func(ctx context.Context, d time.Duration) error
	calls     map[Op]int
}

type MemoryOption func(*Memory)

func WithClock(now func() time.Time) MemoryOption { return func(m *Memory) { m.now = now } }

func WithSleep(sleep func(ctx context.Context, d time.Duration) error) MemoryOption {
	return func(m *Memory) { m.sleep = sleep }
}

func WithContentTokens() MemoryOption { return func(m *Memory) { m.contentTokens = true } }

func WithRepeatCheck(report func(key string, body []byte)) MemoryOption {
	return func(m *Memory) { m.repeated, m.bodies = report, map[string]map[[md5.Size]byte]bool{} }
}

func WithWriteCheck(check func(key string, prior, body []byte)) MemoryOption {
	return func(m *Memory) { m.written = check }
}

func WithHook(hook Hook) MemoryOption { return func(m *Memory) { m.hook = hook } }

func NewMemory(name string, options ...MemoryOption) *Memory {
	m := &Memory{
		name:      name,
		objects:   map[string]*memoryObject{},
		nextToken: 1,
		now:       time.Now,
		sleep:     sleepContext,
		calls:     make(map[Op]int),
	}
	for _, option := range options {
		option(m)
	}
	return m
}

func sleepContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (m *Memory) Arm(rule FaultRule) {
	m.mu.Lock()
	defer m.mu.Unlock()
	armed := &armedRule{FaultRule: rule}
	if rule.Kind == FaultStaleList {
		armed.snapshot = m.snapshotLocked()
	}
	m.rules = append(m.rules, armed)
}

func (m *Memory) ClearFaults() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.rules = nil
}

func (m *Memory) SetHook(hook Hook) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.hook = hook
}

func (m *Memory) Snapshot() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.snapshot = m.snapshotLocked()
}

func (m *Memory) snapshotLocked() *memorySnapshot {
	objects := make(map[string]*memoryObject, len(m.objects))
	for key, object := range m.objects {
		objects[key] = object
	}
	return &memorySnapshot{keys: append([]string(nil), m.keys...), objects: objects}
}

func (m *Memory) Calls(op Op) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.calls[op]
}

var (
	errInjectedLost  = errors.New("injected: no answer from the store")
	errInjectedPlain = errors.New("injected: refused before the request left")
)

type decision struct {
	Fault
	snapshot *memorySnapshot
}

func (m *Memory) begin(ctx context.Context, op Op, key string) (decision, error) {
	if err := ctx.Err(); err != nil {
		return decision{}, &Error{Kind: KindNotSent, Op: op.String(), Key: key, Err: err}
	}
	m.mu.Lock()
	m.calls[op]++
	d, found := decision{}, false
	for i, rule := range m.rules {
		if rule.Kind == FaultStaleList && op != OpList {
			continue
		}
		if !ruleMatches(rule, op, key) {
			continue
		}
		if rule.Skip > 0 {
			rule.Skip--
			continue
		}
		if rule.Count > 0 {
			rule.Count--
			if rule.Count == 0 {
				m.rules = append(append([]*armedRule(nil), m.rules[:i]...), m.rules[i+1:]...)
			}
		}
		d, found = decision{Fault: rule.Fault, snapshot: rule.snapshot}, true
		break
	}
	hook := m.hook
	m.mu.Unlock()
	if !found && hook != nil {
		d.Fault = hook(op, key)
		if d.Kind == FaultStaleList {
			m.mu.Lock()
			d.snapshot = m.snapshot
			m.mu.Unlock()
		}
	}
	if d.Delay > 0 {
		if err := m.sleep(ctx, d.Delay); err != nil {
			return d, &Error{Kind: KindOther, Op: op.String(), Key: key, Err: err}
		}
	}
	switch d.Kind {
	case FaultDefinite:
		e := &Error{Kind: KindNotSent, Op: op.String(), Key: key, Err: cause(d.Err, errInjectedPlain)}
		if d.Status != 0 {
			e.Kind, e.Status = kindForStatus(d.Status), d.Status
		}
		return d, e
	case FaultAmbiguousLost:
		return d, &Error{Kind: KindOther, Op: op.String(), Key: key, Err: cause(d.Err, errInjectedLost)}
	case FaultReject:
		status := d.Status
		if status == 0 {
			status = 409
		}
		return d, &Error{Kind: kindForStatus(status), Status: status, Op: op.String(), Key: key,
			Err: cause(d.Err, errors.New("injected: the store refused the write"))}
	case FaultNone, FaultAmbiguousApplied, FaultStaleList, FaultNoToken:
	}
	return d, nil
}

func cause(given, fallback error) error {
	if given != nil {
		return given
	}
	return fallback
}

func (d decision) end(op Op, key string, err error) error {
	if d.Kind == FaultAmbiguousApplied {
		return &Error{Kind: KindOther, Op: op.String(), Key: key, Err: cause(d.Err, errInjectedLost)}
	}
	return err
}

func ruleMatches(rule *armedRule, op Op, key string) bool {
	if rule.KeyPrefix != "" && !strings.HasPrefix(key, rule.KeyPrefix) {
		return false
	}
	if len(rule.Ops) == 0 {
		return true
	}
	for _, wanted := range rule.Ops {
		if wanted == op {
			return true
		}
	}
	return false
}

func (m *Memory) Backend() Backend { return BackendMemory }
func (m *Memory) Name() string     { return m.name }
func (m *Memory) Close() error     { return nil }

func (m *Memory) lookup(op Op, key string) (*memoryObject, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	object, ok := m.objects[key]
	if !ok {
		return nil, &Error{Kind: KindNotFound, Op: op.String(), Key: key, Err: errAbsent}
	}
	return object, nil
}

var errAbsent = errors.New("the object does not exist")

func (o *memoryObject) meta(key string) Meta {
	return Meta{
		Key:        key,
		Size:       uint64(len(o.body)),
		ETag:       `"` + o.token + `"`,
		Token:      o.token,
		ModifiedMs: o.modifiedMs,
		Attributes: cloneAttributes(o.attributes),
	}
}

func cloneAttributes(a Attributes) Attributes {
	a.Metadata = append([]MetadataEntry(nil), a.Metadata...)
	return a
}

func (m *Memory) Head(ctx context.Context, key string) (Meta, error) {
	d, err := m.begin(ctx, OpHead, key)
	if err != nil {
		return Meta{}, err
	}
	object, err := m.lookup(OpHead, key)
	if err = d.end(OpHead, key, err); err != nil {
		return Meta{}, err
	}
	return object.meta(key), nil
}

func (m *Memory) Get(ctx context.Context, key string, opts GetOptions) (*Object, error) {
	d, err := m.begin(ctx, OpGet, key)
	if err != nil {
		return nil, err
	}
	object, err := m.lookup(OpGet, key)
	if err = d.end(OpGet, key, err); err != nil {
		return nil, err
	}
	meta := object.meta(key)
	if err := checkConditions("get", key, meta.ETag, opts, meta.Token); err != nil {
		return nil, err
	}
	start, end, err := opts.Range.resolve(meta.Size)
	if err != nil {
		return nil, &Error{Kind: KindOther, Status: 416, Op: "get", Key: key, Err: err}
	}
	return &Object{
		Meta:   meta,
		Offset: start,
		Length: end - start,
		Body:   io.NopCloser(bytes.NewReader(object.body[start:end])),
	}, nil
}

func (m *Memory) Put(ctx context.Context, key string, body []byte, opts PutOptions) (PutResult, error) {
	d, err := m.begin(ctx, OpPut, key)
	if err != nil {
		return PutResult{}, err
	}
	return m.write(d, OpPut, key, body, opts)
}

func (m *Memory) write(d decision, op Op, key string, body []byte, opts PutOptions) (PutResult, error) {
	result, err := m.apply(op, key, body, opts)
	if err == nil && d.Kind == FaultNoToken {
		err = requireToken(BackendMemory, op.String(), key, "")
	}
	if err = d.end(op, key, err); err != nil {
		return PutResult{}, err
	}
	return result, nil
}

func (m *Memory) apply(op Op, key string, body []byte, opts PutOptions) (PutResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	current, exists := m.objects[key]
	switch opts.Mode {
	case Create:
		if exists {
			return PutResult{}, &Error{Kind: KindAlreadyExists, Status: 412, Op: op.String(), Key: key,
				Err: errors.New("the object already exists")}
		}
	case Update:
		if !exists || current.token != opts.Token {
			return PutResult{}, &Error{Kind: KindPrecondition, Status: 412, Op: op.String(), Key: key,
				Err: errors.New("the token does not match")}
		}
	case Overwrite:
	}
	object := &memoryObject{
		body:       append([]byte(nil), body...),
		token:      strconv.FormatUint(m.nextToken, 10),
		modifiedMs: m.now().UnixMilli(),
		attributes: cloneAttributes(opts.Attributes),
	}
	m.nextToken++
	if m.contentTokens {
		sum := md5.Sum(body)
		object.token = hex.EncodeToString(sum[:])
	}
	if m.written != nil && (opts.Mode == Create || opts.Mode == Update) {
		var prior []byte
		if exists {
			prior = current.body
		}
		m.written(key, prior, body)
	}
	if m.repeated != nil {
		sum := md5.Sum(body)
		if m.bodies[key] == nil {
			m.bodies[key] = map[[md5.Size]byte]bool{}
		}
		if m.bodies[key][sum] && (opts.Mode == Create || opts.Mode == Update) {
			m.repeated(key, body)
		}
		m.bodies[key][sum] = true
	}
	if !exists {
		at := sort.SearchStrings(m.keys, key)
		m.keys = append(m.keys, "")
		copy(m.keys[at+1:], m.keys[at:])
		m.keys[at] = key
	}
	m.objects[key] = object
	meta := object.meta(key)
	return PutResult{Token: meta.Token, ETag: meta.ETag}, nil
}

func (m *Memory) Delete(ctx context.Context, key string) error {
	d, err := m.begin(ctx, OpDelete, key)
	if err != nil {
		return err
	}
	m.remove(key)
	return d.end(OpDelete, key, nil)
}

func (m *Memory) remove(key string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.objects[key]; !ok {
		return
	}
	delete(m.objects, key)
	at := sort.SearchStrings(m.keys, key)
	m.keys = append(m.keys[:at:at], m.keys[at+1:]...)
}

func (m *Memory) DeleteMany(ctx context.Context, keys []string) ([]string, error) {
	return deleteEach(ctx, keys, m.Delete)
}

func deleteEach(ctx context.Context, keys []string, remove func(context.Context, string) error) ([]string, error) {
	gone := make([]string, 0, len(keys))
	var failed []error
	for _, key := range keys {
		if err := remove(ctx, key); err != nil {
			failed = append(failed, err)
			continue
		}
		gone = append(gone, key)
	}
	return gone, deleteFailed(failed)
}

type deleteFailures struct{ all []error }

func (f *deleteFailures) Error() string { return f.all[0].Error() }
func (f *deleteFailures) Unwrap() error { return f.all[0] }

func deleteFailed(failed []error) error {
	var all []error
	for _, err := range failed {
		var several *deleteFailures
		if errors.As(err, &several) {
			all = append(all, several.all...)
		} else {
			all = append(all, err)
		}
	}
	if len(all) == 0 {
		return nil
	}
	return &deleteFailures{all}
}

func eachFailure(err error) []error {
	var several *deleteFailures
	if errors.As(err, &several) {
		return several.all
	}
	return []error{err}
}

func (m *Memory) List(ctx context.Context, opts ListOptions) (ListPage, error) {
	d, err := m.begin(ctx, OpList, opts.Prefix)
	if err != nil {
		return ListPage{}, err
	}
	view := d.snapshot
	if view == nil {
		m.mu.Lock()
		view = m.snapshotLocked()
		m.mu.Unlock()
	}
	page, err := paginate(opts, func(seek string) (Meta, bool, error) {
		at := sort.SearchStrings(view.keys, seek)
		if at == len(view.keys) {
			return Meta{}, false, nil
		}
		key := view.keys[at]
		meta := view.objects[key].meta(key)
		meta.Attributes = Attributes{}
		return meta, true, nil
	})
	if err != nil {
		return ListPage{}, err
	}
	if err := d.end(OpList, opts.Prefix, nil); err != nil {
		return ListPage{}, err
	}
	return page, nil
}

func (m *Memory) Copy(ctx context.Context, from, to string, opts CopyOptions) error {
	d, err := m.begin(ctx, OpCopy, to)
	if err != nil {
		return err
	}
	object, err := m.lookup(OpCopy, from)
	if err != nil {
		err = d.end(OpCopy, to, err)
		return err
	}
	mode := Overwrite
	if opts.IfNotExists {
		mode = Create
	}
	_, err = m.write(d, OpCopy, to, object.body, PutOptions{Mode: mode, Attributes: object.attributes})
	return err
}

func (m *Memory) BeginMultipart(ctx context.Context, key string, attributes Attributes) (Multipart, error) {
	return &bufferedMultipart{
		part: func(ctx context.Context) error {
			d, err := m.begin(ctx, OpPart, key)
			if err != nil {
				return err
			}
			return d.end(OpPart, key, nil)
		},
		complete: func(ctx context.Context, body []byte) (PutResult, error) {
			d, err := m.begin(ctx, OpComplete, key)
			if err != nil {
				return PutResult{}, err
			}
			return m.write(d, OpComplete, key, body, PutOptions{Attributes: attributes})
		},
	}, nil
}

type bufferedMultipart struct {
	part     func(ctx context.Context) error
	complete func(ctx context.Context, body []byte) (PutResult, error)
	body     []byte
}

func (u *bufferedMultipart) PutPart(ctx context.Context, data []byte) error {
	if u.part != nil {
		if err := u.part(ctx); err != nil {
			return err
		}
	}
	u.body = append(u.body, data...)
	return nil
}

func (u *bufferedMultipart) Complete(ctx context.Context) (PutResult, error) {
	body := u.body
	u.body = nil
	return u.complete(ctx, body)
}

func (u *bufferedMultipart) Abort(context.Context) error {
	u.body = nil
	return nil
}
