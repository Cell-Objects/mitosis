package bucket

import (
	"context"
	"fmt"
	"io"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

type BlobConditions struct {
	IfMatch          string
	IfNoneMatch      string
	UploadedBeforeMs *int64
	UploadedAfterMs  *int64
}

func (c *BlobConditions) etagMet(etag string) bool {
	matches := func(list string) bool {
		if strings.TrimSpace(list) == "*" {
			return etag != ""
		}
		for _, candidate := range strings.Split(strings.TrimSpace(list), ",") {
			if etagEqual(candidate, etag) {
				return true
			}
		}
		return false
	}
	return (c.IfMatch == "" || matches(c.IfMatch)) && (c.IfNoneMatch == "" || !matches(c.IfNoneMatch))
}

func (c *BlobConditions) timeMet(uploadedMs int64) bool {
	return (c.UploadedBeforeMs == nil || uploadedMs < *c.UploadedBeforeMs) &&
		(c.UploadedAfterMs == nil || uploadedMs > *c.UploadedAfterMs)
}

func (c *BlobConditions) empty() bool {
	return c.IfMatch == "" && c.IfNoneMatch == "" && c.UploadedBeforeMs == nil && c.UploadedAfterMs == nil
}

func etagEqual(left, right string) bool { return bareETag(left) == bareETag(right) }

func bareETag(etag string) string {
	etag = strings.TrimSpace(etag)
	for strings.HasPrefix(etag, "W/") {
		etag = etag[2:]
	}
	return strings.Trim(etag, `"`)
}

type BlobRead struct {
	Unmet  *Meta
	Object *Object
}

func (s *Store) place(key string) (string, error) {
	path := blobPath(s.options.Prefix, key)
	if len(path) > maxStored {
		return "", &Error{Kind: KindInvalidKey, Op: "name the object", Err: fmt.Errorf(
			"the key takes %d bytes in the bucket, with what stands in front of it, and a store takes at most %d", len(path), maxStored)}
	}
	return path, nil
}

func (s *Store) listed(key string) string { return blobPath(s.options.Prefix, key) }

func (s *Store) HeadBlob(ctx context.Context, key string) (Meta, error) {
	path, err := s.place(key)
	if err != nil {
		return Meta{}, s.wrap("head", key, &Error{Kind: KindNotFound, Op: "head", Key: key, Err: err})
	}
	meta, err := s.bucket.Head(ctx, path)
	if err != nil {
		return Meta{}, s.wrap("head", key, err)
	}
	meta.Key = key
	return meta, nil
}

func (s *Store) GetBlob(ctx context.Context, key string, r Range, conditions BlobConditions) outcome.Read[BlobRead] {
	return s.getBlob(ctx, key, r, conditions, false)
}

func (s *Store) GetBlobStreamed(ctx context.Context, key string, r Range, conditions BlobConditions) outcome.Read[BlobRead] {
	return s.getBlob(ctx, key, r, conditions, !s.options.DisableResumingReads)
}

func (s *Store) getBlob(ctx context.Context, key string, r Range, conditions BlobConditions, resuming bool) outcome.Read[BlobRead] {
	path, err := s.place(key)
	if err != nil {
		return outcome.Absent[BlobRead]{}
	}
	opts := GetOptions{
		Range: r, IfMatch: conditions.IfMatch, IfNoneMatch: conditions.IfNoneMatch, WantAttributes: true,
	}
	var object *Object
	if resuming {
		object, err = OpenResuming(ctx, s.bucket, path, opts, s.options.Resume)
	} else {
		object, err = s.bucket.Get(ctx, path, opts)
	}
	switch {
	case err == nil:
	case IsNotFound(err):
		return outcome.Absent[BlobRead]{}
	case KindOf(err) == KindPrecondition || KindOf(err) == KindNotModified:
		meta, err := s.HeadBlob(ctx, key)
		if IsNotFound(err) {
			return outcome.Absent[BlobRead]{}
		}
		if err != nil {
			return outcome.Failed[BlobRead]{Err: err}
		}
		return outcome.Found[BlobRead]{Value: BlobRead{Unmet: &meta}, Token: meta.Token}
	default:
		return outcome.Failed[BlobRead]{Err: s.wrap("read", key, err)}
	}
	object.Meta.Key = key
	if !conditions.timeMet(object.Meta.ModifiedMs) {
		_ = object.Body.Close()
		return outcome.Found[BlobRead]{Value: BlobRead{Unmet: &object.Meta}, Token: object.Meta.Token}
	}
	return outcome.Found[BlobRead]{Value: BlobRead{Object: object}, Token: object.Meta.Token}
}

func (s *Store) PutBlob(ctx context.Context, key string, body []byte, attributes Attributes, conditions BlobConditions) (Meta, outcome.Write) {
	path, err := s.place(key)
	if err != nil {
		return Meta{}, outcome.NotApplied{Err: s.wrap("write", key, err)}
	}
	opts := PutOptions{Attributes: attributes.spelledFor(s.Backend()), Streaming: true}
	if !conditions.empty() {
		current, err := s.HeadBlob(ctx, key)
		switch {
		case IsNotFound(err):
			if !conditions.etagMet("") {
				return Meta{}, outcome.Rejected{}
			}
			opts.Mode = Create
		case err != nil:
			return Meta{}, outcome.NotApplied{Err: err}
		default:
			if !conditions.etagMet(current.ETag) || !conditions.timeMet(current.ModifiedMs) {
				return Meta{}, outcome.Rejected{}
			}
			if current.Token == "" {
				return Meta{}, outcome.NotApplied{Err: fmt.Errorf("conditional R2 write of %s://%s/%s cannot be fenced: "+
					"the store answered no version token", s.Scheme(), s.Name(), key)}
			}
			opts.Mode, opts.Token = Update, current.Token
		}
	}
	result, err := s.put(ctx, path, body, opts)
	if err != nil && KindOf(err) != KindNoToken {
		cause := s.wrap("write", key, err)
		decision := ClassifyCAS(result.Token, cause)
		if opts.Mode == Overwrite {
			switch decision.(type) {
			case outcome.Rejected:
				return Meta{}, outcome.NotApplied{Err: cause}
			case outcome.Applied, outcome.NotApplied, outcome.Ambiguous:
			}
		}
		return Meta{}, decision
	}
	return Meta{
		Key: key, Size: uint64(len(body)), ETag: result.ETag, Version: result.Version, Token: result.Token,
		ModifiedMs: s.options.Now().UnixMilli(), Attributes: attributes,
	}, outcome.Applied{Token: result.Token}
}

func (s *Store) PutBlobStream(ctx context.Context, key string, r io.Reader, attributes Attributes) (PutResult, error) {
	path, err := s.place(key)
	if err != nil {
		return PutResult{}, s.wrap("write", key, err)
	}
	result, err := s.putStream(ctx, path, r, attributes)
	if err != nil {
		return PutResult{}, s.wrap("write", key, err)
	}
	return result, nil
}

func (s *Store) BeginBlobMultipart(ctx context.Context, key string, attributes Attributes) (Multipart, error) {
	path, err := s.place(key)
	if err != nil {
		return nil, s.wrap("begin multipart", key, err)
	}
	upload, err := s.bucket.BeginMultipart(ctx, path, attributes.spelledFor(s.Backend()))
	if err != nil {
		return nil, s.wrap("begin multipart", key, err)
	}
	return upload, nil
}

func (s *Store) DeleteBlobs(ctx context.Context, keys []string) int {
	var paths []string
	for _, key := range keys {
		if path, err := s.place(key); err == nil {
			paths = append(paths, path)
		}
	}
	return len(keys) - len(paths) + len(s.deletePaths(ctx, paths))
}

type BlobPage struct {
	Objects   []Meta
	Prefixes  []string
	Truncated bool
	Cursor    string
}

func (s *Store) ListBlobs(ctx context.Context, prefix, after string, limit int, delimiter string) (BlobPage, error) {
	directory := ""
	if at := strings.LastIndex(prefix, "/"); at >= 0 {
		directory = prefix[:at]
	}
	opts := ListOptions{Prefix: s.listed(directory)}
	if opts.Prefix != "" {
		opts.Prefix += "/"
	}
	if delimiter == "" {
		opts.Limit = min(max(limit+1, 100), 1000)
	}
	skip := ""
	if after != "" {
		if s.Backend() == BackendAzure {
			skip = s.listed(after)
		} else {
			opts.StartAfter = s.listed(after)
		}
	}
	var page BlobPage
	cursor := ""
	rolled := map[string]bool{}
	var failed error
	err := s.each(ctx, opts, func(raw ListPage) bool {
		for _, object := range raw.Objects {
			if skip != "" && object.Key <= skip {
				continue
			}
			key, err := ListedKey(s.options.Prefix, object.Key)
			if err != nil {
				failed = err
				return false
			}
			remainder, ok := strings.CutPrefix(key, prefix)
			if !ok {
				continue
			}
			group := ""
			if delimiter != "" {
				if at := strings.Index(remainder, delimiter); at >= 0 {
					group = prefix + remainder[:at+len(delimiter)]
				}
			}
			if group != "" && rolled[group] {
				cursor = key
				continue
			}
			if len(page.Objects)+len(page.Prefixes) == limit {
				page.Truncated = true
				page.Cursor = cursor
				return false
			}
			if group != "" {
				rolled[group] = true
				page.Prefixes = append(page.Prefixes, group)
			} else {
				object.Key = key
				page.Objects = append(page.Objects, object)
			}
			cursor = key
		}
		return true
	})
	if err == nil {
		err = failed
	}
	if err != nil {
		return BlobPage{}, s.wrap("list", prefix, err)
	}
	return page, nil
}
