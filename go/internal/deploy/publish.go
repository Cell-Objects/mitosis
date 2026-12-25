package deploy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"golang.org/x/sync/errgroup"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/protocol"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

const assetUploadConcurrency = 16

const fleetPointerKey = "deploy/current.json"

type Bucket interface {
	Scheme() string
	Name() string
	Get(ctx context.Context, key string) outcome.Read[[]byte]
	Head(ctx context.Context, key string) outcome.Read[string]
	HeadWithMeta(ctx context.Context, key, name string) outcome.Read[bucket.ObjectMetadata]
	Put(ctx context.Context, key string, body []byte) error
	PutWithMeta(ctx context.Context, key string, body []byte, name, value string) error
	PutCAS(ctx context.Context, key string, body []byte, token *string) outcome.Write
}

func (d Deployer) Publish(ctx context.Context, bucket Bucket, built *Built) error {
	bucket = traced(bucket)
	manifest, err := encodeManifest(built.Manifest)
	if err != nil {
		return err
	}
	attachments, err := PrepareQueueAttachments(ctx, bucket, built.Manifest)
	if err != nil {
		return err
	}
	if built.UploadImages {
		images := built.Images
		if built.FenceImage != nil {
			images = append(images[:len(images):len(images)], *built.FenceImage)
		}
		for _, image := range images {
			if err := d.ensureImage(ctx, bucket, image); err != nil {
				return err
			}
		}
	}
	if built.Assets != nil {
		if err := ensureAssetBodies(ctx, bucket, built.Assets); err != nil {
			return err
		}
	}
	for _, module := range built.Modules {
		if err := bucket.Put(ctx, built.Prefix+"/"+module.Name, module.Body); err != nil {
			return err
		}
	}
	if built.Assets != nil {
		if err := bucket.Put(ctx, built.Prefix+"/assets.json", built.Assets.Index); err != nil {
			return err
		}
	}
	if err := bucket.Put(ctx, built.Prefix+"/manifest.json", manifest); err != nil {
		return err
	}
	if err := PublishQueueAttachments(ctx, bucket, built.Manifest, built.Prefix, attachments); err != nil {
		return err
	}
	pointer := protocol.EncodePretty(protocol.DeployPointer{
		ScriptName: option.Some(built.ScriptName),
		Version:    built.Version,
		Prefix:     built.Prefix,
		Rollout:    protocol.Rollout{Percent: 100},
	})
	if err := putPointer(ctx, bucket, "deploy/"+built.ScriptName+"/current.json", pointer); err != nil {
		return err
	}
	return putPointer(ctx, bucket, fleetPointerKey, pointer)
}

func encodeManifest(manifest protocol.Manifest) ([]byte, error) {
	if !json.Valid(manifest.RawMetadata) {
		return nil, errors.New("the deployment metadata is not valid JSON")
	}
	encoded := protocol.EncodePretty(manifest)
	if _, err := parseJSON(encoded); err != nil {
		return nil, fmt.Errorf("a node could not read the deployment metadata: %w", err)
	}
	return encoded, nil
}

func (d Deployer) ensureImage(ctx context.Context, bucket Bucket, image string) error {
	key := imageKey(image)
	if _, found, err := outcome.Get(bucket.Head(ctx, key)); err != nil || found {
		return err
	}
	tar, err := d.saveImage(ctx, image)
	if err != nil {
		return err
	}
	return bucket.Put(ctx, key, tar)
}

func ensureAssetBodies(ctx context.Context, bucket Bucket, assets *BuiltAssets) error {
	group, ctx := errgroup.WithContext(ctx)
	group.SetLimit(assetUploadConcurrency)
	for _, digest := range assets.blobDigests() {
		group.Go(func() error {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return ensureAssetBody(ctx, bucket, digest, assets.Blobs[digest])
		})
	}
	return group.Wait()
}

func ensureAssetBody(ctx context.Context, bucket Bucket, digest string, body []byte) error {
	key, ok := protocol.AssetBlobKey(digest)
	if !ok {
		return errors.New("asset digest is not a SHA-256: " + quoted(digest))
	}
	meta, found, err := outcome.Get(bucket.HeadWithMeta(ctx, key, "sha256"))
	if err == nil && found && meta.Size == uint64(len(body)) && meta.HasValue && meta.Value == digest {
		return nil
	}
	return bucket.PutWithMeta(ctx, key, body, "sha256", digest)
}

func putPointer(ctx context.Context, bucket Bucket, key string, body []byte) error {
	current, found, unread := outcome.Get(bucket.Head(ctx, key))
	if unread != nil {
		unread = fmt.Errorf("read the deploy pointer %s://%s/%s: %w", bucket.Scheme(), bucket.Name(), key, unread)
		created, err := outcome.Accepted(bucket.PutCAS(ctx, key, body, nil))
		switch {
		case err != nil:
			return fmt.Errorf("%w; and create it: %w", unread, err)
		case !created:
			return unread
		}
		return nil
	}
	var token *string
	if found {
		token = &current
	}
	const landedFirst = "Another deploy may have landed first; re-run `cellobjects deploy`."
	won, err := outcome.Accepted(bucket.PutCAS(ctx, key, body, token))
	if err != nil {
		return fmt.Errorf("%s: %w", landedFirst, err)
	}
	if !won {
		return fmt.Errorf("write %s://%s/%s lost a race\n%s", bucket.Scheme(), bucket.Name(), key, landedFirst)
	}
	return nil
}
