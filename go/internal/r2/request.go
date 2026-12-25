package r2

import (
	"crypto/md5"
	"crypto/sha1"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/hex"
	"fmt"
	"hash"
	"maps"
	"slices"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
)

type Conditional struct {
	ETagMatches      *string `json:"etagMatches"`
	ETagDoesNotMatch *string `json:"etagDoesNotMatch"`
	UploadedBefore   *int64  `json:"uploadedBefore"`
	UploadedAfter    *int64  `json:"uploadedAfter"`
}

func (c *Conditional) Conditions() bucket.BlobConditions {
	if c == nil {
		return bucket.BlobConditions{}
	}
	return bucket.BlobConditions{
		IfMatch: etagCondition(c.ETagMatches), IfNoneMatch: etagCondition(c.ETagDoesNotMatch),
		UploadedBeforeMs: c.UploadedBefore, UploadedAfterMs: c.UploadedAfter,
	}
}

func etagCondition(etag *string) string {
	switch {
	case etag == nil:
		return ""
	case *etag == "":
		return `""`
	}
	return *etag
}

type Range struct {
	Offset *uint64 `json:"offset"`
	Length *uint64 `json:"length"`
	Suffix *uint64 `json:"suffix"`
}

func (r *Range) Blob() bucket.Range {
	var offset uint64
	switch {
	case r == nil:
		return bucket.Whole()
	case r.Suffix != nil:
		return bucket.Suffix(*r.Suffix)
	case r.Offset != nil:
		offset = *r.Offset
	}
	switch {
	case r.Length != nil:
		return bucket.Bounded(offset, *r.Length)
	case r.Offset != nil:
		return bucket.From(offset)
	}
	return bucket.Whole()
}

type GetRequest struct {
	Range  *Range       `json:"range"`
	OnlyIf *Conditional `json:"onlyIf"`
}

type PutRequest struct {
	HTTP         HTTPMetadata      `json:"http"`
	Custom       map[string]string `json:"custom"`
	StorageClass *string           `json:"storageClass"`
	OnlyIf       *Conditional      `json:"onlyIf"`
	Verify       map[string]string `json:"verify"`
}

func (r *PutRequest) envelope(checksums map[string]string) *envelope {
	return &envelope{Custom: r.Custom, HTTP: r.HTTP, Checksums: checksums, StorageClass: r.StorageClass}
}

type ListRequest struct {
	Prefix     string `json:"prefix"`
	Cursor     string `json:"cursor"`
	StartAfter string `json:"startAfter"`
	Limit      int64  `json:"limit"`
	Delimiter  string `json:"delimiter"`
	Include    bool   `json:"include"`
}

type digests map[string]hash.Hash

func newDigests(asserted map[string]string) digests {
	d := digests{"md5": md5.New()}
	for name := range asserted {
		switch name {
		case "sha1":
			d[name] = sha1.New()
		case "sha256":
			d[name] = sha256.New()
		case "sha384":
			d[name] = sha512.New384()
		case "sha512":
			d[name] = sha512.New()
		}
	}
	return d
}

func (d digests) update(body []byte) {
	for _, digest := range d {
		digest.Write(body)
	}
}

func (d digests) sums() map[string]string {
	sums := make(map[string]string, len(d))
	for name, digest := range d {
		sums[name] = hex.EncodeToString(digest.Sum(nil))
	}
	return sums
}

func verify(asserted, computed map[string]string) error {
	for _, name := range slices.Sorted(maps.Keys(asserted)) {
		claimed := strings.Map(func(r rune) rune {
			if 'A' <= r && r <= 'Z' {
				return r + 'a' - 'A'
			}
			return r
		}, strings.TrimSpace(asserted[name]))
		switch actual, ok := computed[name]; {
		case !ok:
			return fmt.Errorf("R2 put: cellobjects cannot check a %s checksum", name)
		case actual != claimed:
			return fmt.Errorf("R2 put: the %s checksum of the body is %s, not the %s the caller asserted",
				name, actual, claimed)
		}
	}
	return nil
}
