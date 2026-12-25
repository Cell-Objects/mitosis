package deploy

import (
	"context"
	"errors"
	"fmt"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/protocol"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

type QueueAttachment struct {
	queue   string
	key     string
	current *protocol.QueueConsumerAttachment
	token   *string
	desired bool
}

func PrepareQueueAttachments(ctx context.Context, bucket Bucket, manifest protocol.Manifest) ([]QueueAttachment, error) {
	queues := map[string]bool{}
	for _, consumer := range manifest.QueueConsumers {
		queues[consumer.Queue] = true
	}
	previous, err := currentQueueConsumers(ctx, bucket, manifest.ScriptName)
	if err != nil {
		return nil, err
	}
	for _, consumer := range previous {
		queues[consumer.Queue] = queues[consumer.Queue]
	}
	attachments := make([]QueueAttachment, 0, len(queues))
	for _, queue := range sortedKeys(queues) {
		key, ok := protocol.QueueConsumerAttachmentKey(queue)
		if !ok {
			return nil, errors.New("queue name cannot name an attachment: " + quoted(queue))
		}
		attachment := QueueAttachment{queue: queue, key: key, desired: queues[queue]}
		body, token, found, err := outcome.GetVersion(bucket.Get(ctx, key))
		if err != nil {
			return nil, err
		}
		if found {
			current, err := protocol.DecodeQueueConsumerAttachment(body)
			if err != nil {
				return nil, fmt.Errorf("decode queue consumer attachment %s: %w", key, err)
			}
			if err := protocol.ValidateQueueConsumerAttachment(queue, current); err != nil {
				return nil, err
			}
			attachment.current, attachment.token = &current, &token
			if owner := current.Consumer; owner != nil && attachment.desired && owner.ScriptName != manifest.ScriptName {
				return nil, fmt.Errorf("queue %s already has consumer script %s; remove that consumer before deploying %s",
					quoted(queue), quoted(owner.ScriptName), manifest.ScriptName)
			}
		}
		attachments = append(attachments, attachment)
	}
	return attachments, nil
}

func currentQueueConsumers(ctx context.Context, bucket Bucket, scriptName string) ([]protocol.QueueConsumerConfig, error) {
	pointerKey := "deploy/" + scriptName + "/current.json"
	body, _, found, err := outcome.GetVersion(bucket.Get(ctx, pointerKey))
	if err != nil || !found {
		return nil, err
	}
	pointer, err := protocol.DecodeDeployPointer(body)
	if err != nil {
		return nil, fmt.Errorf("decode %s: %w", pointerKey, err)
	}
	if name, ok := pointer.ScriptName.Get(); !ok || name != scriptName {
		return nil, fmt.Errorf("named deployment pointer %s does not identify script %s", pointerKey, quoted(scriptName))
	}
	manifestKey := pointer.Prefix + "/manifest.json"
	body, _, found, err = outcome.GetVersion(bucket.Get(ctx, manifestKey))
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, errors.New("read " + manifestKey)
	}
	manifest, err := protocol.DecodeManifest(body)
	if err != nil {
		return nil, fmt.Errorf("decode %s: %w", manifestKey, err)
	}
	if manifest.ScriptName != scriptName {
		return nil, fmt.Errorf("named deployment pointer %s resolved script %s", pointerKey, quoted(manifest.ScriptName))
	}
	return manifest.QueueConsumers, nil
}

func PublishQueueAttachments(ctx context.Context, bucket Bucket, manifest protocol.Manifest, prefix string, attachments []QueueAttachment) error {
	for _, attachment := range attachments {
		var owner *protocol.QueueConsumerDeployment
		current := attachment.current
		if current != nil {
			owner = current.Consumer
		}
		next := protocol.QueueConsumerAttachment{
			SchemaVersion: protocol.QueueConsumerAttachmentSchemaVersion,
			Queue:         attachment.queue,
			Consumer:      nil,
		}
		if attachment.desired {
			next.Consumer = &protocol.QueueConsumerDeployment{
				ScriptName: manifest.ScriptName, Version: manifest.Version, Prefix: prefix,
			}
		} else if owner == nil || owner.ScriptName != manifest.ScriptName {
			continue
		}
		if current != nil && sameAttachment(*current, next) {
			continue
		}
		won, err := outcome.Accepted(bucket.PutCAS(ctx, attachment.key, protocol.EncodePretty(next), attachment.token))
		if err != nil {
			return fmt.Errorf("a queue consumer attachment write may have committed; re-run `cellobjects deploy`: %w", err)
		}
		if !won {
			return fmt.Errorf("queue consumer attachment %s lost a race; another deploy may have landed first; re-run `cellobjects deploy`",
				attachment.key)
		}
	}
	return nil
}

func sameAttachment(a, b protocol.QueueConsumerAttachment) bool {
	if a.SchemaVersion != b.SchemaVersion || a.Queue != b.Queue || (a.Consumer == nil) != (b.Consumer == nil) {
		return false
	}
	return a.Consumer == nil || *a.Consumer == *b.Consumer
}
