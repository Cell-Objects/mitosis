package store

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

var ErrCondition = errors.New("the condition does not hold")

type Memory struct {
	Fail     func(op, key string) error
	PageSize int
	Now      func() time.Time

	mu      sync.Mutex
	objects map[string]memoryObject
	tokens  int
}

type memoryObject struct {
	body     []byte
	metadata Metadata
	token    string
	modified time.Time
}

func (m *Memory) fail(ctx context.Context, op, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if m.Fail != nil {
		return m.Fail(op, key)
	}
	return nil
}

func (m *Memory) lookup(key string) (memoryObject, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	object, ok := m.objects[key]
	if !ok {
		return object, fmt.Errorf("%s: %w", key, fs.ErrNotExist)
	}
	return object, nil
}

func (m *Memory) Get(ctx context.Context, key string) ([]byte, string, error) {
	if err := m.fail(ctx, "get", key); err != nil {
		return nil, "", err
	}
	object, err := m.lookup(key)
	return slices.Clone(object.body), object.token, err
}

func (m *Memory) GetRange(ctx context.Context, key string, offset, length uint64) ([]byte, error) {
	if err := m.fail(ctx, "range", key); err != nil {
		return nil, err
	}
	object, err := m.lookup(key)
	if err != nil {
		return nil, err
	}
	size := uint64(len(object.body))
	if length == 0 || offset >= size {
		return nil, fmt.Errorf("%s: range %d+%d of %d bytes", key, offset, length, size)
	}
	return slices.Clone(object.body[offset : offset+min(length, size-offset)]), nil
}

func (m *Memory) Put(ctx context.Context, key string, body []byte, metadata Metadata, condition Condition) (string, error) {
	if err := m.fail(ctx, "put", key); err != nil {
		return "", err
	}
	return m.put(key, body, metadata, condition)
}

func (m *Memory) PutConditional(ctx context.Context, key string, body []byte, metadata Metadata, condition Condition) outcome.Write {
	if err := condition.ValidateConditional(); err != nil {
		return outcome.NotApplied{Err: err}
	}
	token, err := m.Put(ctx, key, body, metadata, condition)
	switch {
	case err == nil:
		return outcome.Applied{Token: token}
	case errors.Is(err, ErrCondition):
		return outcome.Rejected{}
	default:
		return outcome.NotApplied{Err: err}
	}
}

func (m *Memory) put(key string, body []byte, metadata Metadata, condition Condition) (string, error) {
	modified := time.Now()
	if m.Now != nil {
		modified = m.Now()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	old, exists := m.objects[key]
	if condition.IfAbsent && exists || condition.IfToken != "" && condition.IfToken != old.token {
		return "", fmt.Errorf("%s: %w", key, ErrCondition)
	}
	if m.objects == nil {
		m.objects = map[string]memoryObject{}
	}
	m.tokens++
	token := strconv.Itoa(m.tokens)
	m.objects[key] = memoryObject{slices.Clone(body), maps.Clone(metadata), token, modified}
	return token, nil
}

func (m *Memory) Metadata(key string) Metadata {
	object, _ := m.lookup(key)
	return object.metadata
}

func (m *Memory) Keys() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Sorted(maps.Keys(m.objects))
}

type memoryUpload struct {
	store    *Memory
	key      string
	metadata Metadata
	body     []byte
}

func (m *Memory) BeginMultipart(ctx context.Context, key string, metadata Metadata) (Multipart, error) {
	if err := m.fail(ctx, "begin", key); err != nil {
		return nil, err
	}
	return &memoryUpload{store: m, key: key, metadata: metadata}, nil
}

func (u *memoryUpload) PutPart(ctx context.Context, part []byte) error {
	if err := u.store.fail(ctx, "part", u.key); err != nil {
		return err
	}
	u.body = append(u.body, part...)
	return nil
}

func (u *memoryUpload) Complete(ctx context.Context) error {
	if err := u.store.fail(ctx, "complete", u.key); err != nil {
		return err
	}
	_, err := u.store.put(u.key, u.body, u.metadata, Condition{})
	return err
}

func (u *memoryUpload) Abort(ctx context.Context) error {
	return u.store.fail(ctx, "abort", u.key)
}

func (m *Memory) List(ctx context.Context, opts ListOptions) (Page, error) {
	if err := m.fail(ctx, "list", opts.Prefix); err != nil {
		return Page{}, err
	}
	limit := m.PageSize
	if limit <= 0 {
		limit = 1000
	}
	if opts.Limit > 0 {
		limit = min(limit, opts.Limit)
	}
	after := max(opts.StartAfter, opts.Token)
	m.mu.Lock()
	defer m.mu.Unlock()
	var page Page
	for _, key := range slices.Sorted(maps.Keys(m.objects)) {
		rest, ok := strings.CutPrefix(key, opts.Prefix)
		if !ok || key <= after {
			continue
		}
		rolled := ""
		if opts.Delimiter != "" {
			if at := strings.Index(rest, opts.Delimiter); at >= 0 {
				rolled = opts.Prefix + rest[:at+len(opts.Delimiter)]
			}
		}
		if rolled != "" && (slices.Contains(page.Prefixes, rolled) || strings.HasPrefix(after, rolled)) {
			if page.NextToken != "" {
				page.NextToken = key
			}
			continue
		}
		if len(page.Objects)+len(page.Prefixes) == limit {
			return page, nil
		}
		if rolled != "" {
			page.Prefixes = append(page.Prefixes, rolled)
		} else {
			object := m.objects[key]
			page.Objects = append(page.Objects, Object{key, int64(len(object.body)), object.modified})
		}
		page.NextToken = key
	}
	page.NextToken = ""
	return page, nil
}

func (m *Memory) Delete(ctx context.Context, keys []string) error {
	for _, key := range keys {
		if err := m.fail(ctx, "delete", key); err != nil {
			return err
		}
		m.mu.Lock()
		delete(m.objects, key)
		m.mu.Unlock()
	}
	return nil
}
