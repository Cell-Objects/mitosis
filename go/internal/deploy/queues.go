package deploy

import (
	"errors"
	"fmt"
	"math"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/protocol"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/cellscope"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/services/queue"
)

func (b *bindingReader) queues() error {
	value, found := b.config["queues"]
	if !found {
		return nil
	}
	queues, ok := value.(map[string]any)
	if !ok {
		return errors.New("config `queues` must be an object")
	}
	if unsupported := unknownKeys(queues, "producers", "consumers"); len(unsupported) > 0 {
		return fmt.Errorf("config `queues` declares `%s`, which cellobjects does not model", unsupported[0])
	}
	producers, err := queueList(queues, "producers")
	if err != nil {
		return err
	}
	for _, producer := range producers {
		if err := b.queueProducer(producer); err != nil {
			return err
		}
	}
	consumers, err := queueList(queues, "consumers")
	if err != nil {
		return err
	}
	consumed := map[string]bool{}
	for _, consumer := range consumers {
		config, err := readQueueConsumer(consumer, consumed)
		if err != nil {
			return err
		}
		b.project.queueConsumers = append(b.project.queueConsumers, config)
	}
	if len(producers) == 0 && len(consumers) == 0 {
		return nil
	}
	if len(consumers) > 0 && b.project.entry == nil {
		return errors.New("config declares a queue consumer without `main`; a consumer needs a Worker module with a queue handler")
	}
	b.addRuntimeClass(QueueClass)
	b.project.hasQueues = true
	return nil
}

func queueList(queues map[string]any, key string) ([]any, error) {
	value, found := queues[key]
	if !found {
		return nil, nil
	}
	entries, ok := value.([]any)
	if !ok {
		return nil, fmt.Errorf("config `queues.%s` must be an array", key)
	}
	return entries, nil
}

func (b *bindingReader) queueProducer(producer any) error {
	if err := checkQueueKeys(producer, "producer", "binding", "queue", "delivery_delay"); err != nil {
		return err
	}
	name, ok := textMember(producer, "binding")
	if !ok {
		return errors.New("queue producer has no `binding`")
	}
	if !validBinding(name) {
		return errors.New("invalid queue binding name: " + quoted(name))
	}
	target, err := queueName(producer, "producer")
	if err != nil {
		return err
	}
	delay, found, err := outcome.Get(queueNumber[uint32](producer, "delivery_delay", math.MaxUint32))
	if err != nil {
		return err
	}
	if delay > queue.MaxDelaySeconds {
		return errors.New("queue producer delivery_delay must be between 0 and 86400 seconds")
	}
	binding := map[string]any{"type": "queue", "name": name, "queue": target}
	if found {
		binding["delivery_delay"] = delay
	}
	b.add(binding)
	return nil
}

func readQueueConsumer(consumer any, consumed map[string]bool) (config protocol.QueueConsumerConfig, err error) {
	if _, found := member(consumer, "script_name"); found {
		return config, errors.New("queue consumer declares `script_name`; cellobjects attaches it to the current script")
	}
	if err := checkQueueKeys(consumer, "consumer", "queue", "max_batch_size", "max_batch_timeout", "max_retries",
		"dead_letter_queue", "max_concurrency", "retry_delay"); err != nil {
		return config, err
	}
	if config.Queue, err = queueName(consumer, "consumer"); err != nil {
		return config, err
	}
	if consumed[config.Queue] {
		return config, errors.New("duplicate queue consumer: " + quoted(config.Queue))
	}
	consumed[config.Queue] = true
	if value, found := member(consumer, "dead_letter_queue"); found {
		name, ok := value.(string)
		if !ok {
			return config, errors.New("queue consumer dead_letter_queue must be a string")
		}
		if err := checkQueueName(name, "dead-letter queue"); err != nil {
			return config, err
		}
		if name == config.Queue {
			return config, errors.New("a queue cannot use itself as its dead-letter queue")
		}
		config.DeadLetterQueue = new(name)
	}
	for _, field := range []struct {
		name    string
		into    *uint16
		missing uint16
	}{
		{"max_batch_size", &config.MaxBatchSize, queue.DefaultMaxBatchSize},
		{"max_batch_timeout", &config.MaxBatchTimeout, queue.DefaultMaxBatchTimeoutSeconds},
		{"max_retries", &config.MaxRetries, queue.DefaultMaxRetries},
	} {
		value, found, err := outcome.Get(queueNumber[uint16](consumer, field.name, math.MaxUint16))
		if err != nil {
			return config, err
		}
		*field.into = field.missing
		if found {
			*field.into = value
		}
	}
	concurrency, found, err := outcome.Get(queueNumber[uint16](consumer, "max_concurrency", math.MaxUint16))
	if err != nil {
		return config, err
	}
	if found {
		config.MaxConcurrency = &concurrency
	}
	retryDelay, found, err := outcome.Get(queueNumber[uint32](consumer, "retry_delay", math.MaxUint32))
	if err != nil {
		return config, err
	}
	if found {
		config.RetryDelay = &retryDelay
	}
	return config, queue.ValidateConfig(queue.QueueConfig{
		MaxBatchSize:           config.MaxBatchSize,
		MaxBatchTimeoutSeconds: config.MaxBatchTimeout,
		MaxRetries:             config.MaxRetries,
		MaxConcurrency:         config.MaxConcurrency,
		DeliveryDelaySeconds:   0,
		RetryDelaySeconds:      config.RetryDelay,
	})
}

func checkQueueKeys(value any, kind string, accepted ...string) error {
	object, ok := value.(map[string]any)
	if !ok {
		return fmt.Errorf("queue %s must be an object", kind)
	}
	if unsupported := unknownKeys(object, accepted...); len(unsupported) > 0 {
		return fmt.Errorf("queue %s declares `%s`, which cellobjects does not model", kind, unsupported[0])
	}
	return nil
}

func queueName(value any, kind string) (string, error) {
	name, ok := textMember(value, "queue")
	if !ok {
		return "", fmt.Errorf("queue %s has no `queue` name", kind)
	}
	return name, checkQueueName(name, kind)
}

func checkQueueName(name, kind string) error {
	if name == "" {
		return fmt.Errorf("queue %s has an empty queue name", kind)
	}
	if !cellscope.ValidCellScope(name) {
		return fmt.Errorf("queue %s has a name that cannot name a cell: %s; use ASCII letters, digits, and `_ - . : $`",
			kind, quoted(name))
	}
	return nil
}

func queueNumber[T uint16 | uint32](value any, field string, max uint64) outcome.Read[T] {
	raw, found := member(value, field)
	if !found {
		return outcome.Absent[T]{}
	}
	number, ok := asUint(raw)
	if !ok {
		return outcome.Failed[T]{Err: fmt.Errorf("queue %s must be a non-negative integer", field)}
	}
	if number > max {
		return outcome.Failed[T]{Err: fmt.Errorf("queue %s is too large: %d", field, number)}
	}
	return outcome.Found[T]{Value: T(number)}
}
