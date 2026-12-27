package deploy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"

	"golang.org/x/sync/errgroup"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/protocol"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

const assetUploadConcurrency = 16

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

func (d Deployer) Publish(ctx context.Context, bucket Bucket, built *Built) (protocol.DeployPointer, error) {
	bucket = traced(bucket)
	manifest, err := encodeManifest(built.Manifest)
	if err != nil {
		return protocol.DeployPointer{}, err
	}
	return Commit(ctx, bucket, built.Manifest, built.Prefix, built.Place, func() error {
		return d.upload(ctx, bucket, built, manifest)
	})
}

func (d Deployer) PublishWhole(ctx context.Context, bucket Bucket, all []*Built) (protocol.DeployPointer, error) {
	bucket = traced(bucket)
	c := &commit{bucket: bucket, manifests: map[string]protocol.Manifest{}, want: map[string]protocol.DeployedScript{}}
	encoded := make([][]byte, len(all))
	for i, built := range all {
		if _, twice := c.manifests[built.ScriptName]; twice {
			return protocol.DeployPointer{}, fmt.Errorf("two of the projects have the name %s; each script of an application needs its own", built.ScriptName)
		}
		var err error
		if encoded[i], err = encodeManifest(built.Manifest); err != nil {
			return protocol.DeployPointer{}, err
		}
		c.manifests[built.ScriptName] = built.Manifest
		c.want[built.ScriptName] = protocol.DeployedScript{Version: built.Version, Prefix: built.Prefix}
	}
	c.change = func(now protocol.DeployPointer) (protocol.DeployPointer, error) {
		for _, name := range sortedKeys(c.want) {
			if err := free(now, name); err != nil {
				return now, err
			}
		}
		return pointerTo(now, all[0].ScriptName, maps.Clone(c.want)), nil
	}
	return c.deploy(ctx, func() error {
		for i, built := range all {
			if err := d.upload(ctx, bucket, built, encoded[i]); err != nil {
				return err
			}
		}
		return nil
	})
}

func (d Deployer) upload(ctx context.Context, bucket Bucket, built *Built, manifest []byte) error {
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
	return bucket.Put(ctx, built.Prefix+"/manifest.json", manifest)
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
