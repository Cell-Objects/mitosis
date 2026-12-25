package node

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/cli/common"
	"github.com/Cell-Objects/mitosis-go/go/internal/deploy"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/protocol"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/assets"
	policyline "github.com/Cell-Objects/mitosis-go/go/internal/policy/line"
	policyoutcome "github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/r2"
	"github.com/Cell-Objects/mitosis-go/go/internal/services/cron"
)

const pointerKey = "deploy/current.json"

const remoteKeyPrefix = "CELLOBJECTS_R2__"

type Bucket interface {
	Get(ctx context.Context, key string) policyoutcome.Read[[]byte]
}

var errNoDeployment = errors.New("no deployment yet; run `cellobjects deploy`")

type noSuchKey struct {
	where   string
	pointer bool
}

func (e *noSuchKey) Error() string        { return "read " + e.where + ": no such key" }
func (e *noSuchKey) Is(target error) bool { return e.pointer && target == errNoDeployment }

type located interface{ Location() string }

func keyIn(bucket Bucket, key string) string {
	if b, ok := bucket.(located); ok {
		return b.Location() + "/" + key
	}
	return key
}

var errAI = errors.New("AI bindings are not supported; call the provider from application code")

type deployment struct {
	version, prefix   string
	worker            *wire.Worker
	index             *protocol.AssetIndex
	assets            *assets.Resolver
	assetOnly         bool
	defaultClass      string
	remotes           []r2.RemoteConfig
	unusableCPULimit  string
	app               policyline.AppLimits
	unusableAppLimits []unusableLimit
}

type unusableLimit struct{ key, value string }

func readPointer(ctx context.Context, bucket Bucket) (protocol.DeployPointer, error) {
	body, found, err := policyoutcome.Get(bucket.Get(ctx, pointerKey))
	if err != nil {
		return protocol.DeployPointer{}, err
	}
	if !found {
		return protocol.DeployPointer{}, &noSuchKey{where: keyIn(bucket, pointerKey), pointer: true}
	}
	if err := notUTF8("deployment module is not UTF-8", body); err != nil {
		return protocol.DeployPointer{}, err
	}
	pointer, err := protocol.DecodeDeployPointer(body)
	if err != nil {
		return pointer, fmt.Errorf("decode %s: %w", pointerKey, err)
	}
	return pointer, nil
}

func notUTF8(what string, data []byte) error {
	if err := common.UTF8Error(data); err != nil {
		return fmt.Errorf("%s: %w", what, err)
	}
	return nil
}

func get(ctx context.Context, bucket Bucket, key string) ([]byte, error) {
	body, found, err := policyoutcome.Get(bucket.Get(ctx, key))
	if err != nil {
		return nil, &unreadError{err: err}
	}
	if !found {
		return nil, &noSuchKey{where: keyIn(bucket, key)}
	}
	return body, nil
}

type binding struct {
	Type          string          `json:"type"`
	Name          string          `json:"name"`
	Text          string          `json:"text"`
	Class         string          `json:"class_name"`
	ID            string          `json:"id"`
	DatabaseID    string          `json:"database_id"`
	DatabaseName  string          `json:"database_name"`
	Queue         string          `json:"queue"`
	DeliveryDelay uint32          `json:"delivery_delay"`
	Service       string          `json:"service"`
	Entrypoint    *string         `json:"entrypoint"`
	Props         json.RawMessage `json:"props,omitempty"`
	Bucket        string          `json:"bucket_name"`
	usable        bool
}

func bindingString(members map[string]json.RawMessage, name string) policyoutcome.Read[string] {
	raw, ok := members[name]
	if !ok {
		return policyoutcome.Absent[string]{}
	}
	var value *string
	if json.Unmarshal(raw, &value) != nil || value == nil {
		return policyoutcome.Failed[string]{Err: fmt.Errorf("binding field %q must be a string", name)}
	}
	return policyoutcome.Found[string]{Value: *value}
}

func readBinding(raw json.RawMessage) (b binding, ok bool) {
	var members map[string]json.RawMessage
	if json.Unmarshal(raw, &members) != nil || members == nil {
		return binding{}, false
	}
	str := func(name string) (string, bool) {
		value, found, err := policyoutcome.Get(bindingString(members, name))
		return value, err == nil && found
	}
	text := func(name string) string { v, _ := str(name); return v }
	b = binding{
		Type: text("type"), Name: text("name"), Text: text("text"), Class: text("class_name"), ID: text("id"),
		DatabaseID: text("database_id"), DatabaseName: text("database_name"), Queue: text("queue"),
		Service: text("service"), Bucket: text("bucket_name"),
	}
	if entrypoint, ok := str("entrypoint"); ok {
		b.Entrypoint = &entrypoint
	}
	var delay uint64
	if value := members["delivery_delay"]; len(value) > 0 && value[0] >= '0' && value[0] <= '9' &&
		json.Unmarshal(value, &delay) == nil && delay <= math.MaxUint32 {
		b.DeliveryDelay = uint32(delay)
	}
	needs := func(names ...string) bool {
		for _, name := range names {
			if _, ok := str(name); !ok {
				return false
			}
		}
		return true
	}
	switch b.Type {
	case "durable_object_namespace":
		b.usable = needs("name", "class_name")
	case "plain_text":
		b.usable = needs("name", "text")
	case "kv":
		b.usable = needs("name", "id")
	case "d1":
		identity := "database_name"
		if _, present := members["database_id"]; present {
			identity = "database_id"
		}
		b.usable = needs("name", identity)
		if identity == "database_id" {
			b.DatabaseName = ""
		}
	case "d1_opener":
		b.usable = needs("name")
	case "queue":
		b.usable = needs("name", "queue")
	case "service":
		b.usable = needs("name", "service")
		b.Props = members["props"]
	case "r2_bucket":
		b.usable = needs("name", "bucket_name")
	default:
		b.usable = true
	}
	return b, true
}

func cpuLimit(limits json.RawMessage) (ms uint64, unusable string) {
	var members map[string]json.RawMessage
	if json.Unmarshal(limits, &members) != nil || len(members["cpu_ms"]) == 0 {
		return 0, ""
	}
	value := members["cpu_ms"]
	if json.Unmarshal(value, &ms) != nil || ms < 1 || ms > deploy.MaxCPULimitMS {
		return 0, string(value)
	}
	return ms, ""
}

func appLimits(limits json.RawMessage) (asked policyline.AppLimits, unusable []unusableLimit) {
	var members map[string]json.RawMessage
	if json.Unmarshal(limits, &members) != nil {
		return asked, nil
	}
	for _, key := range policyline.AppKeys() {
		value := members[key.Name]
		if len(value) == 0 {
			continue
		}
		var ms uint64
		if json.Unmarshal(value, &ms) != nil || ms < key.Min || ms > key.Max {
			unusable = append(unusable, unusableLimit{key: key.Name, value: string(value)})
			continue
		}
		key.Set(&asked, ms)
	}
	return asked, unusable
}

type metadata struct {
	Bindings []json.RawMessage
	Date     *string
	Flags    []json.RawMessage
	Limits   json.RawMessage
}

func readMetadata(raw json.RawMessage) metadata {
	var members map[string]json.RawMessage
	var meta metadata
	if json.Unmarshal(raw, &members) != nil {
		return meta
	}
	if json.Unmarshal(members["bindings"], &meta.Bindings) != nil {
		meta.Bindings = nil
	}
	if json.Unmarshal(members["compatibility_date"], &meta.Date) != nil {
		meta.Date = nil
	}
	if json.Unmarshal(members["compatibility_flags"], &meta.Flags) != nil {
		meta.Flags = nil
	}
	meta.Limits = members["limits"]
	return meta
}

func (n *Node) loadDeployment(ctx context.Context, bucket Bucket, pointer protocol.DeployPointer) (*deployment, error) {
	loaded, err := loadDeployment(ctx, bucket, pointer)
	if err != nil {
		return nil, err
	}
	if loaded.unusableCPULimit != "" {
		n.log.Warn("deployment carries an unusable limits.cpu_ms; running with the default CPU limit", "event", "cpu_limit_unusable",
			"script", loaded.worker.ScriptName, "version", loaded.version, "rejected", loaded.unusableCPULimit)
	}
	if asked, allowed := loaded.worker.GetLimits().GetCpuMs(), n.cpuLimitMs; loaded.lowerCPULimit(allowed) {
		n.log.Warn("deployment asks for a higher limits.cpu_ms than this node allows; the node's counts (CELLOBJECTS_CPU_LIMIT_MS)", "event", "cpu_limit_lowered",
			"script", loaded.worker.ScriptName, "version", loaded.version, "asked_ms", asked, "allowed_ms", allowed)
	}
	for _, bad := range loaded.unusableAppLimits {
		n.log.Warn("deployment carries an unusable limit; running with the node's", "event", "app_limit_unusable",
			"script", loaded.worker.ScriptName, "version", loaded.version, "key", bad.key, "rejected", bad.value)
	}
	for _, lowered := range loaded.lowerAppLimits(n.config.Lines) {
		n.log.Warn("deployment asks for a higher limit than this node allows; the node's counts", "event", "app_limit_lowered",
			"script", loaded.worker.ScriptName, "version", loaded.version, "key", lowered.Key,
			"asked_ms", lowered.Asked.Milliseconds(), "allowed_ms", lowered.Allowed.Milliseconds(), "setting", lowered.Setting)
	}
	return loaded, nil
}

func (d *deployment) lowerAppLimits(rules policyline.Rules) []policyline.Lowered {
	var lowered []policyline.Lowered
	d.app, lowered = rules.ForApp(d.app)
	d.giveWaits()
	return lowered
}

func (d *deployment) giveWaits() {
	ms := func(limit time.Duration) *uint64 {
		if limit <= 0 {
			return nil
		}
		return new(uint64(limit.Milliseconds()))
	}
	wait, background, alarm := ms(d.app.Wait), ms(d.app.Background), ms(d.app.Alarm)
	if d.worker.Limits == nil {
		if wait == nil && background == nil && alarm == nil {
			return
		}
		d.worker.Limits = &wire.Limits{}
	}
	d.worker.Limits.WaitMs, d.worker.Limits.BackgroundMs, d.worker.Limits.AlarmMs = wait, background, alarm
}

func (d *deployment) lowerCPULimit(allowed uint64) bool {
	if allowed == 0 || d.worker.GetLimits().GetCpuMs() <= allowed {
		return false
	}
	d.worker.Limits.CpuMs = &allowed
	return true
}

func loadDeployment(ctx context.Context, bucket Bucket, pointer protocol.DeployPointer) (*deployment, error) {
	body, err := get(ctx, bucket, pointer.Prefix+"/manifest.json")
	if err != nil {
		return nil, err
	}
	if err := notUTF8("deployment module is not UTF-8", body); err != nil {
		return nil, err
	}
	manifest, err := protocol.DecodeManifest(body)
	if err != nil {
		return nil, fmt.Errorf("decode deployment manifest: %w", err)
	}
	if manifest.Version != pointer.Version {
		return nil, fmt.Errorf("deployment pointer for version %s resolved manifest version %s", common.DebugString(pointer.Version), common.DebugString(manifest.Version))
	}
	if name, set := pointer.ScriptName.Get(); set && name != manifest.ScriptName {
		return nil, fmt.Errorf("deployment pointer for script %s resolved script %s", common.DebugString(name), common.DebugString(manifest.ScriptName))
	}
	if err := protocol.ValidateRequiredFeatures(manifest.RequiredFeatures); err != nil {
		return nil, err
	}
	if err := protocol.ValidateQueueManifest(manifest); err != nil {
		return nil, err
	}
	meta := readMetadata(manifest.RawMetadata)
	var bindings []binding
	for _, raw := range meta.Bindings {
		if b, ok := readBinding(raw); ok {
			if len(b.Props) > 0 && b.Props[0] != '{' {
				return nil, fmt.Errorf("service binding %s `props` must be an object", b.Name)
			}
			bindings = append(bindings, b)
		}
	}
	if slices.ContainsFunc(bindings, func(b binding) bool { return b.Type == "ai" }) {
		return nil, errAI
	}
	if err := runnable(manifest, bindings); err != nil {
		return nil, err
	}
	worker := &wire.Worker{ScriptName: manifest.ScriptName, Compat: compat(meta), DoClasses: manifest.DoClasses}
	for _, b := range bindings {
		if !b.usable {
			continue
		}
		if b.Type == "durable_object_namespace" {
			worker.Bindings = append(worker.Bindings, &wire.Binding{Name: b.Name, Value: b.Class})
		}
		if b.Type == "plain_text" && !strings.HasPrefix(b.Name, remoteKeyPrefix) && b.Name != cron.ReservedClass {
			worker.Vars = append(worker.Vars, &wire.Binding{Name: b.Name, Value: b.Text})
		}
		addBinding(worker, b)
	}
	worker.Vars = append(worker.Vars, cronVars(manifest.Crons)...)
	remotes, err := r2Bindings(worker, meta.Bindings)
	if err != nil {
		return nil, err
	}
	for _, consumer := range manifest.QueueConsumers {
		worker.QueueConsumers = append(worker.QueueConsumers, &wire.QueueConsumer{
			Queue: consumer.Queue, MaxBatchSize: uint32(consumer.MaxBatchSize), MaxBatchTimeout: uint32(consumer.MaxBatchTimeout),
			MaxRetries: uint32(consumer.MaxRetries), DeadLetterQueue: consumer.DeadLetterQueue,
			MaxConcurrency: widen(consumer.MaxConcurrency), RetryDelay: consumer.RetryDelay,
		})
	}
	main, _ := manifest.MainModule.Get()
	seen := false
	for _, module := range manifest.Modules {
		data, err := get(ctx, bucket, pointer.Prefix+"/"+module.Name)
		if err != nil {
			return nil, err
		}
		if err := module.Verify(data); err != nil {
			return nil, err
		}
		_, wasm := module.Kind.Get()
		switch {
		case module.Name == main && !seen:
			seen = true
			if err := notUTF8("deployment main module is not UTF-8", data); err != nil {
				return nil, err
			}
			worker.Src = string(data)
		case wasm:
			worker.Modules = append(worker.Modules, &wire.Module{Name: module.Name, Source: &wire.Module_Wasm{Wasm: data}})
		case notUTF8("deployment module is not UTF-8", data) != nil:
			return nil, notUTF8("deployment module is not UTF-8", data)
		default:
			worker.Modules = append(worker.Modules, &wire.Module{Name: "./" + module.Name, Source: &wire.Module_Text{Text: string(data)}})
		}
	}
	reference, hasFiles := manifest.Assets.Get()
	assetOnly := manifest.MainModule.IsNone()
	if assetOnly {
		worker.Src = standIn
	} else if !seen {
		return nil, fmt.Errorf("main module %s is absent from the manifest module list", common.DebugString(main))
	}
	if err := checkGraph(ctx, bucket, manifest, pointer.Prefix, bindings); err != nil {
		return nil, err
	}
	loaded := &deployment{version: manifest.Version, prefix: pointer.Prefix, worker: worker, remotes: remotes, assetOnly: assetOnly}
	if hasFiles {
		if loaded.index, err = assets.ReadIndex(ctx, bucket, pointer.Prefix, reference); err != nil {
			return nil, err
		}
		worker.AssetsBinding = loaded.index.Config.Binding.Value
	}
	var limit uint64
	if limit, loaded.unusableCPULimit = cpuLimit(meta.Limits); limit > 0 {
		worker.Limits = &wire.Limits{CpuMs: &limit}
	}
	loaded.app, loaded.unusableAppLimits = appLimits(meta.Limits)
	loaded.giveWaits()
	var own []string
	for _, class := range manifest.DoClasses {
		if !deploy.IsReservedClass(class) {
			own = append(own, class)
		}
	}
	if len(own) == 1 {
		loaded.defaultClass = own[0]
	}
	return loaded, nil
}

func runnable(manifest protocol.Manifest, bindings []binding) error {
	has := func(kind string) bool {
		return slices.ContainsFunc(bindings, func(b binding) bool { return b.Type == kind })
	}
	switch {
	case manifest.MainModule.IsNone() && manifest.Assets.IsNone():
		return errors.New("deployment has neither a main module nor assets")
	case len(manifest.Containers) > 0:
		return protocol.UnsupportedFeature(protocol.FeatureContainersV1)
	case has("workflow"):
		return protocol.UnsupportedFeature(protocol.FeatureWorkflowsV1)
	case has("worker_loader"):
		return errors.New("deployment binds Worker Loaders (`worker_loaders`), which this cellobjects build does not support")
	}
	return nil
}

func addBinding(worker *wire.Worker, b binding) {
	switch b.Type {
	case "kv":
		worker.KvBindings = append(worker.KvBindings, &wire.Binding{Name: b.Name, Value: b.ID})
	case "d1":
		database := b.DatabaseID
		if database == "" {
			database = b.DatabaseName
		}
		worker.D1Bindings = append(worker.D1Bindings, &wire.Binding{Name: b.Name, Value: database})
	case "d1_opener":
		worker.D1Bindings = append(worker.D1Bindings, &wire.Binding{Name: b.Name})
	case "queue":
		worker.QueueBindings = append(worker.QueueBindings, &wire.QueueBinding{Environment: b.Name, Queue: b.Queue, DeliveryDelay: b.DeliveryDelay})
	case "service":
		worker.Services = append(worker.Services, &wire.ServiceBinding{
			Name: b.Name, Script: b.Service, Entrypoint: b.Entrypoint, PropsJson: string(b.Props),
		})
	case "r2_bucket":
		worker.R2Bindings = append(worker.R2Bindings, &wire.Binding{Name: b.Name, Value: b.Bucket})
	}
}

func widen(value *uint16) *uint32 {
	if value == nil {
		return nil
	}
	wide := uint32(*value)
	return &wide
}

func compat(meta metadata) *wire.Compat {
	has := func(name string) bool {
		return slices.ContainsFunc(meta.Flags, func(raw json.RawMessage) bool {
			var flag string
			return json.Unmarshal(raw, &flag) == nil && flag == name
		})
	}
	choose := func(enable, disable, since string) bool {
		switch {
		case has(enable):
			return true
		case has(disable):
			return false
		}
		return meta.Date != nil && *meta.Date >= since
	}
	return &wire.Compat{
		DeleteAllDeletesAlarm:       choose("delete_all_deletes_alarm", "delete_all_preserves_alarm", "2026-02-24"),
		JsRpc:                       has("js_rpc"),
		FetcherGetPutDelete:         !choose("fetcher_no_get_put_delete", "fetcher_has_get_put_delete", "2024-03-26"),
		SqliteVec:                   has("sqlite_vec"),
		WebsocketStandardBinaryType: has("websocket_standard_binary_type"),
		QueueJsonMessages:           choose("queue_json_messages", "queue_v8_messages", "2024-03-18"),
	}
}

func checkGraph(ctx context.Context, bucket Bucket, manifest protocol.Manifest, prefix string, bindings []binding) error {
	script := manifest.ScriptName
	onlyThis := func(what, other string) error {
		return fmt.Errorf("%s: this cellobjects build runs one script per deployment, and %q is not %q", what, other, script)
	}
	queues := map[string]bool{}
	for _, b := range bindings {
		switch {
		case !b.usable:
		case b.Type == "service" && b.Service != script:
			what := "load service binding target " + b.Service
			key := "deploy/" + b.Service + "/current.json"
			body, err := get(ctx, bucket, key)
			if err != nil {
				return fmt.Errorf("%s: %w", what, err)
			}
			if err := notUTF8("deployment module is not UTF-8", body); err != nil {
				return fmt.Errorf("%s: %w", what, err)
			}
			if _, err := protocol.DecodeDeployPointer(body); err != nil {
				return fmt.Errorf("%s: decode %s: %w", what, key, err)
			}
			return onlyThis(what, b.Service)
		case b.Type == "queue" && b.Queue != "":
			queues[b.Queue] = true
		}
	}
	consumed := map[string]bool{}
	for _, consumer := range manifest.QueueConsumers {
		consumed[consumer.Queue], queues[consumer.Queue] = true, true
		if dead := consumer.DeadLetterQueue; dead != nil {
			queues[*dead] = true
		}
	}
	for _, queue := range slices.Sorted(maps.Keys(queues)) {
		consumer, err := policyoutcome.Pointer(queueConsumer(ctx, bucket, queue))
		if err != nil {
			return err
		}
		switch {
		case consumer == nil && consumed[queue]:
			return fmt.Errorf("script %s consumes queue %s, but the queue has no active consumer attachment; re-run `cellobjects deploy`",
				common.DebugString(script), common.DebugString(queue))
		case consumer == nil:
		case consumed[queue] && consumer.ScriptName != script:
			return fmt.Errorf("queue %s is attached to script %s, but loaded script %s also consumes it",
				common.DebugString(queue), common.DebugString(consumer.ScriptName), common.DebugString(script))
		case consumer.ScriptName == script && consumer.Prefix != prefix:
			return fmt.Errorf("queue %s is attached to deployment %s of script %s, but deployment %s is already loaded; re-run `cellobjects deploy`",
				common.DebugString(queue), consumer.Version, common.DebugString(script), prefix)
		case consumer.ScriptName == script && !consumed[queue]:
			return fmt.Errorf("queue %s is attached to script %s, but its loaded deployment does not consume that queue",
				common.DebugString(queue), common.DebugString(script))
		case consumer.ScriptName != script:
			return onlyThis(fmt.Sprintf("load consumer for queue %s", common.DebugString(queue)), consumer.ScriptName)
		}
	}
	return nil
}

func queueConsumer(ctx context.Context, bucket Bucket, queue string) policyoutcome.Read[*protocol.QueueConsumerDeployment] {
	key, ok := protocol.QueueConsumerAttachmentKey(queue)
	if !ok {
		return policyoutcome.FromPointer[protocol.QueueConsumerDeployment](nil, fmt.Errorf("invalid queue name %s in deployment manifest", common.DebugString(queue)))
	}
	body, found, err := policyoutcome.Get(bucket.Get(ctx, key))
	if err != nil {
		return policyoutcome.FromPointer[protocol.QueueConsumerDeployment](nil, fmt.Errorf("read %s: %w", key, err))
	}
	if !found {
		return policyoutcome.Absent[*protocol.QueueConsumerDeployment]{}
	}
	attachment, err := protocol.DecodeQueueConsumerAttachment(body)
	if err != nil {
		return policyoutcome.FromPointer[protocol.QueueConsumerDeployment](nil, fmt.Errorf("decode queue consumer attachment %s: %w", key, err))
	}
	if err := protocol.ValidateQueueConsumerAttachment(queue, attachment); err != nil {
		return policyoutcome.FromPointer[protocol.QueueConsumerDeployment](nil, err)
	}
	return policyoutcome.FromPointer[protocol.QueueConsumerDeployment](attachment.Consumer, nil)
}
