package protocol

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/fleetjson"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/cellscope"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/decode"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/rustdebug"
	"github.com/Cell-Objects/mitosis-go/go/internal/services/queue"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

const QueueConsumerAttachmentSchemaVersion uint32 = 1

type QueueConsumerAttachment struct {
	SchemaVersion uint32                   `json:"schema_version"`
	Queue         string                   `json:"queue"`
	Consumer      *QueueConsumerDeployment `json:"-"`
}

type QueueConsumerDeployment struct {
	ScriptName string `json:"script_name"`
	Version    string `json:"version"`
	Prefix     string `json:"prefix"`
}

type queueConsumerAttachmentFields QueueConsumerAttachment

type queueConsumerAttachmentWire struct {
	queueConsumerAttachmentFields
	Consumer *QueueConsumerDeployment `json:"consumer,omitempty"`
}

func (a QueueConsumerAttachment) MarshalJSON() ([]byte, error) {
	return fleetjson.Marshal(queueConsumerAttachmentWire{
		queueConsumerAttachmentFields: queueConsumerAttachmentFields(a),
		Consumer:                      a.Consumer,
	})
}

func (a *QueueConsumerAttachment) UnmarshalJSON(data []byte) error {
	var wire queueConsumerAttachmentWire
	if err := decode.Into(data, &wire, decode.Open); err != nil {
		return err
	}
	*a = QueueConsumerAttachment(wire.queueConsumerAttachmentFields)
	a.Consumer = wire.Consumer
	return nil
}

func (c *QueueConsumerDeployment) UnmarshalJSON(data []byte) error {
	type plain QueueConsumerDeployment
	return decode.Into(data, (*plain)(c), decode.Open)
}

func DecodeQueueConsumerAttachment(data []byte) (QueueConsumerAttachment, error) {
	return decode.JSON[QueueConsumerAttachment](data, decode.Open)
}

func QueueConsumerAttachmentKey(queue string) (key string, ok bool) {
	if !cellscope.ValidCellScope(queue) {
		return "", false
	}
	return "deploy/queues/" + queue + "/consumer.json", true
}

func ValidateQueueConsumerAttachment(expectedQueue string, attachment QueueConsumerAttachment) (err error) {
	if trace.Fleet.On() {
		defer func() {
			traceRefusal("fleet.protocol.validate_queue_consumer_attachment", err, slog.String("queue", expectedQueue),
				slog.String("attachment_queue", attachment.Queue), slog.Uint64("schema_version", uint64(attachment.SchemaVersion)),
				slog.Any("consumer", attachment.Consumer))
		}()
	}
	if attachment.SchemaVersion != QueueConsumerAttachmentSchemaVersion {
		return fmt.Errorf("queue consumer attachment for %s has unsupported schema version %d",
			debug(expectedQueue), attachment.SchemaVersion)
	}
	if attachment.Queue != expectedQueue {
		return fmt.Errorf("queue consumer attachment for %s names queue %s", debug(expectedQueue), debug(attachment.Queue))
	}
	if consumer := attachment.Consumer; consumer != nil {
		if consumer.ScriptName == "" || consumer.Version == "" ||
			consumer.Prefix != "deploy/"+consumer.ScriptName+"/"+consumer.Version {
			return fmt.Errorf("queue consumer attachment for %s has an invalid deployment reference", debug(expectedQueue))
		}
	}
	return nil
}

type QueueConsumerConfig struct {
	Queue           string  `json:"queue"`
	MaxBatchSize    uint16  `json:"max_batch_size"`
	MaxBatchTimeout uint16  `json:"max_batch_timeout"`
	MaxRetries      uint16  `json:"max_retries"`
	DeadLetterQueue *string `json:"-"`
	MaxConcurrency  *uint16 `json:"-"`
	RetryDelay      *uint32 `json:"-"`
}

type queueConsumerConfigFields QueueConsumerConfig

type queueConsumerConfigWire struct {
	queueConsumerConfigFields
	DeadLetterQueue *string `json:"dead_letter_queue,omitempty"`
	MaxConcurrency  *uint16 `json:"max_concurrency,omitempty"`
	RetryDelay      *uint32 `json:"retry_delay,omitempty"`
}

func (c QueueConsumerConfig) MarshalJSON() ([]byte, error) {
	return fleetjson.Marshal(queueConsumerConfigWire{
		queueConsumerConfigFields: queueConsumerConfigFields(c),
		DeadLetterQueue:           c.DeadLetterQueue,
		MaxConcurrency:            c.MaxConcurrency,
		RetryDelay:                c.RetryDelay,
	})
}

func (c *QueueConsumerConfig) UnmarshalJSON(data []byte) error {
	var wire queueConsumerConfigWire
	if err := decode.Into(data, &wire, decode.Open); err != nil {
		return err
	}
	*c = QueueConsumerConfig(wire.queueConsumerConfigFields)
	c.DeadLetterQueue = wire.DeadLetterQueue
	c.MaxConcurrency = wire.MaxConcurrency
	c.RetryDelay = wire.RetryDelay
	return nil
}

func ValidateQueueManifest(manifest Manifest) (err error) {
	if trace.Fleet.On() {
		defer func() {
			traceRefusal("fleet.protocol.validate_queue_manifest", err, slog.Int("consumers", len(manifest.QueueConsumers)),
				slog.Any("required_features", manifest.RequiredFeatures))
		}()
	}
	bindings := queueBindings(manifest.RawMetadata)
	if len(bindings) == 0 && len(manifest.QueueConsumers) == 0 {
		return nil
	}
	if !contains(manifest.RequiredFeatures, FeatureQueuesV1) {
		return errors.New("Queue deployment does not require " + FeatureQueuesV1)
	}
	if !contains(manifest.DoClasses, queue.ReservedClass) || !contains(manifest.SqliteClasses, queue.ReservedClass) {
		return errors.New("Queue deployment does not install the reserved SQLite Queue class")
	}
	for _, binding := range bindings {
		if err := validateQueueBinding(binding); err != nil {
			return err
		}
	}
	if len(manifest.QueueConsumers) > 0 && !manifest.MainModule.Ok {
		return errors.New("Queue consumer deployment has no Worker module")
	}
	consumed := make(map[string]bool)
	for _, consumer := range manifest.QueueConsumers {
		if !cellscope.ValidCellScope(consumer.Queue) {
			return fmt.Errorf("Queue consumer has an invalid queue name %s", debug(consumer.Queue))
		}
		if consumed[consumer.Queue] {
			return fmt.Errorf("Queue consumer deployment repeats queue %s", debug(consumer.Queue))
		}
		consumed[consumer.Queue] = true
		if dead := consumer.DeadLetterQueue; dead != nil &&
			(!cellscope.ValidCellScope(*dead) || *dead == consumer.Queue) {
			return fmt.Errorf("Queue consumer for %s has an invalid dead-letter queue %s", debug(consumer.Queue), debug(*dead))
		}
		err := queue.ValidateConfig(queue.QueueConfig{
			MaxBatchSize:           consumer.MaxBatchSize,
			MaxBatchTimeoutSeconds: consumer.MaxBatchTimeout,
			MaxRetries:             consumer.MaxRetries,
			MaxConcurrency:         consumer.MaxConcurrency,
			DeliveryDelaySeconds:   0,
			RetryDelaySeconds:      consumer.RetryDelay,
		})
		if err != nil {
			return fmt.Errorf("Queue consumer for %s is invalid: %w", debug(consumer.Queue), err)
		}
	}
	return nil
}

func queueBindings(metadata json.RawMessage) []map[string]json.RawMessage {
	var all []json.RawMessage
	if list, ok := member[map[string]json.RawMessage](metadata); !ok {
		return nil
	} else if all, ok = member[[]json.RawMessage](list["bindings"]); !ok {
		return nil
	}
	var queues []map[string]json.RawMessage
	for _, raw := range all {
		if binding, ok := member[map[string]json.RawMessage](raw); ok {
			if kind, ok := member[string](binding["type"]); ok && kind == "queue" {
				queues = append(queues, binding)
			}
		}
	}
	return queues
}

func member[T any](raw json.RawMessage) (value T, ok bool) {
	var read *T
	if json.Unmarshal(raw, &read) != nil || read == nil {
		return value, false
	}
	return *read, true
}

func validateQueueBinding(binding map[string]json.RawMessage) error {
	environment, ok := member[string](binding["name"])
	if !ok || !validBindingName(environment) {
		return errors.New("Queue binding has an invalid environment name")
	}
	name, ok := member[string](binding["queue"])
	if !ok || !cellscope.ValidCellScope(name) {
		return fmt.Errorf("Queue binding %s has an invalid queue name", debug(environment))
	}
	var delay uint32
	if raw, ok := binding["delivery_delay"]; ok {
		if delay, ok = member[uint32](raw); !ok {
			return fmt.Errorf("Queue binding %s has an invalid delivery_delay", debug(environment))
		}
	}
	err := queue.ValidateConfig(queue.QueueConfig{
		MaxBatchSize:           queue.DefaultMaxBatchSize,
		MaxBatchTimeoutSeconds: queue.DefaultMaxBatchTimeoutSeconds,
		MaxRetries:             queue.DefaultMaxRetries,
		MaxConcurrency:         nil,
		DeliveryDelaySeconds:   delay,
		RetryDelaySeconds:      nil,
	})
	if err != nil {
		return fmt.Errorf("Queue binding %s for %s is invalid: %w", debug(environment), debug(name), err)
	}
	return nil
}

func validBindingName(name string) bool {
	if name == "" || len(name) > 128 {
		return false
	}
	for i := 0; i < len(name); i++ {
		b := name[i]
		letter := b == '_' || b == '$' || (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z')
		if !letter && (i == 0 || b < '0' || b > '9') {
			return false
		}
	}
	return true
}

func debug(name string) string { return rustdebug.String(name) }
