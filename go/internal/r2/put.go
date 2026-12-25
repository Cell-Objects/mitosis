package r2

import (
	"context"
	"errors"
	"fmt"

	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

const streamPart = 8 << 20

type Put struct {
	Stored bool    `json:"stored"`
	Object *Object `json:"object,omitempty"`
}

func (s *Store) PutOnce(ctx context.Context, bucketName, key string, body []byte, request PutRequest) (Put, error) {
	d := newDigests(request.Verify)
	d.update(body)
	return s.putOnce(ctx, bucketName, key, body, request, d)
}

func (s *Store) putOnce(ctx context.Context, bucketName, key string, body []byte, request PutRequest, d digests) (Put, error) {
	checksums := d.sums()
	if err := verify(request.Verify, checksums); err != nil {
		return Put{}, err
	}
	attributes, err := request.envelope(checksums).attributes()
	if err != nil {
		return Put{}, err
	}
	to, err := s.target(ctx, bucketName)
	if err != nil {
		return Put{}, err
	}
	meta, result := to.store.PutBlob(ctx, to.scope+key, body, attributes, request.OnlyIf.Conditions())
	stored, err := outcome.Accepted(result)
	if err != nil {
		return Put{}, to.failed(err)
	}
	if !stored {
		return Put{}, nil
	}
	object := NewObject(key, &meta, nil)
	return Put{Stored: true, Object: &object}, nil
}

type PutStream struct {
	store      *Store
	bucketName string
	key        string
	request    PutRequest
	digests    digests
	buffered   []byte
	upload     *Upload
	err        error
}

var errPutOver = errors.New("the R2 write is already over")

func (s *Store) OpenPut(ctx context.Context, bucketName, key string, request PutRequest) (*PutStream, error) {
	if _, err := s.target(ctx, bucketName); err != nil {
		return nil, err
	}
	return &PutStream{
		store: s, bucketName: bucketName, key: key, request: request, digests: newDigests(request.Verify),
	}, nil
}

func (p *PutStream) Push(ctx context.Context, chunk []byte) error {
	if p.err != nil {
		return p.err
	}
	p.digests.update(chunk)
	for len(chunk) > 0 {
		if len(p.buffered) == streamPart {
			if err := p.part(ctx); err != nil {
				return p.fail(ctx, err)
			}
		}
		n := min(len(chunk), streamPart-len(p.buffered))
		p.grow(len(p.buffered) + n)
		p.buffered = append(p.buffered, chunk[:n]...)
		chunk = chunk[n:]
	}
	return nil
}

func (p *PutStream) grow(size int) {
	if size <= cap(p.buffered) {
		return
	}
	larger := make([]byte, len(p.buffered), min(max(size, 2*cap(p.buffered)), streamPart))
	copy(larger, p.buffered)
	p.buffered = larger
}

func (p *PutStream) part(ctx context.Context) error {
	if p.upload == nil {
		if p.request.OnlyIf != nil {
			return fmt.Errorf("R2 put of %s: cellobjects cannot apply `onlyIf` to a streamed body larger than "+
				"%d bytes, because it is written as a multipart upload and a multipart completion takes no precondition",
				p.key, streamPart)
		}
		if _, asserted := p.request.Verify["md5"]; !asserted {
			delete(p.digests, "md5")
		}
		upload, err := p.store.BeginUpload(ctx, p.bucketName, p.key, p.request)
		if err != nil {
			return err
		}
		p.upload = upload
	}
	err := p.upload.PutPart(ctx, putLabel(p.key), p.buffered)
	p.buffered = p.buffered[:0]
	return err
}

func (p *PutStream) Finish(ctx context.Context) (Put, error) {
	if p.err != nil {
		return Put{}, p.err
	}
	put, err := p.finish(ctx)
	if err != nil {
		return Put{}, p.fail(ctx, err)
	}
	p.err, p.buffered = errPutOver, nil
	return put, nil
}

func (p *PutStream) finish(ctx context.Context) (Put, error) {
	if p.upload == nil {
		return p.store.putOnce(ctx, p.bucketName, p.key, p.buffered, p.request, p.digests)
	}
	if len(p.buffered) > 0 {
		if err := p.part(ctx); err != nil {
			return Put{}, err
		}
	}
	if err := verify(p.request.Verify, p.digests.sums()); err != nil {
		return Put{}, err
	}
	object, err := p.upload.Complete(ctx, putLabel(p.key))
	if err != nil {
		return Put{}, err
	}
	return Put{Stored: true, Object: &object}, nil
}

func (p *PutStream) fail(ctx context.Context, err error) error {
	p.Abort(ctx)
	p.err = err
	return err
}

func (p *PutStream) Abort(ctx context.Context) {
	if p.err != nil {
		return
	}
	p.err, p.buffered = errPutOver, nil
	if p.upload == nil {
		return
	}
	if err := p.upload.Abort(ctx); err != nil {
		p.store.options.Logger.Warn("an R2 write could not be aborted", "key", p.key, logline.Error(err))
	}
}
