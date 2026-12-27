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
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/deploy"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/protocol"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/scope"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/assets"
	policyline "github.com/Cell-Objects/mitosis-go/go/internal/policy/line"
	policyoutcome "github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/r2"
	"github.com/Cell-Objects/mitosis-go/go/internal/servicebindings/scripts"
	"github.com/Cell-Objects/mitosis-go/go/internal/services/cron"
	"github.com/Cell-Objects/mitosis-go/go/internal/workflows"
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
	primary *script
	scripts []*script
	pointer string
	ids     map[string]string
	refusal error
}

func deploymentOf(primary *script, others ...*script) *deployment {
	return &deployment{primary: primary, scripts: append([]*script{primary}, others...)}
}

type script struct {
	name              string
	version, prefix   string
	manifest          protocol.Manifest
	worker            *wire.Worker
	index             *protocol.AssetIndex
	assets            *assets.Resolver
	assetOnly         bool
	remotes           []r2.RemoteConfig
	unusableCPULimit  string
	app               policyline.AppLimits
	unusableAppLimits []unusableLimit
}

type unusableLimit struct{ key, value string }

func (s *script) id() string { return s.worker.GetScriptName() }

type deployPointer struct {
	protocol.DeployPointer
	text string
}

func readPointer(ctx context.Context, bucket Bucket) (deployPointer, error) {
	body, found, err := policyoutcome.Get(bucket.Get(ctx, pointerKey))
	if err != nil {
		return deployPointer{}, err
	}
	if !found {
		return deployPointer{}, &noSuchKey{where: keyIn(bucket, pointerKey), pointer: true}
	}
	if err := notUTF8("deployment module is not UTF-8", body); err != nil {
		return deployPointer{}, err
	}
	pointer, err := protocol.DecodeDeployPointer(body)
	if err != nil {
		return deployPointer{}, fmt.Errorf("decode %s: %w", pointerKey, err)
	}
	return deployPointer{pointer, string(body)}, nil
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
	Date   *string
	Flags  []json.RawMessage
	Limits json.RawMessage
}

func readMetadata(raw json.RawMessage) metadata {
	var members map[string]json.RawMessage
	var meta metadata
	if json.Unmarshal(raw, &members) != nil {
		return meta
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

func (n *Node) loadDeployment(ctx context.Context, slot *appSlot, pointer deployPointer) (*deployment, error) {
	var all []*script
	manifests := map[string]protocol.Manifest{}
	for _, one := range eachScript(pointer.DeployPointer) {
		loaded, err := loadScript(ctx, slot.bucket, one)
		if err != nil {
			if len(pointer.OtherScripts) > 0 {
				err = fmt.Errorf("script %s: %w", one.ScriptName.UnwrapOr(""), err)
			}
			return nil, err
		}
		all = append(all, loaded)
		manifests[loaded.name] = loaded.manifest
	}
	if err := scripts.CheckStart(slot.app, all[0].name, manifests, pointer.ID); err != nil {
		return nil, err
	}
	for _, s := range all {
		s.keepUnder(pointer.ID)
		if s.id() != s.name {
			slot.log.Info("this script was renamed. The engine's own lines call it by its first name", "event", "script_renamed",
				"script", s.name, "first_name", s.id(), "version", s.version)
		}
		n.lowerLimits(slot, s)
	}
	d := deploymentOf(all[0], all[1:]...)
	d.pointer, d.ids = pointer.text, pointer.IDs
	d.refusal = scripts.CheckNames(manifests, manifests)
	if slot.app != (scope.App{}) {
		if same, ok := errors.AsType[*scripts.SameObjects](deploy.CheckObjects(ctx, n.config.Bucket.Get, keyIn(n.config.Bucket, ""), slot.app, "")); ok {
			d.refusal = errors.Join(d.refusal, same)
		}
	}
	return d, nil
}

func (s *script) keepUnder(id func(name string) string) {
	s.worker.ScriptName = id(s.name)
	for _, service := range s.worker.Services {
		service.Script = id(service.Script)
	}
	if at := slices.Index(s.worker.DoClasses, workflows.ClassOf(s.name)); at >= 0 {
		s.worker.DoClasses[at] = workflows.ClassOf(s.id())
	}
}

func eachScript(pointer protocol.DeployPointer) []protocol.DeployPointer {
	each := []protocol.DeployPointer{pointer}
	for _, name := range slices.Sorted(maps.Keys(pointer.OtherScripts)) {
		at := pointer.OtherScripts[name]
		each = append(each, protocol.DeployPointer{ScriptName: option.Some(name), Version: at.Version, Prefix: at.Prefix})
	}
	return each
}

func (n *Node) lowerLimits(slot *appSlot, loaded *script) {
	if loaded.unusableCPULimit != "" {
		slot.log.Warn("deployment carries an unusable limits.cpu_ms; running with the default CPU limit", "event", "cpu_limit_unusable",
			"script", loaded.name, "version", loaded.version, "rejected", loaded.unusableCPULimit)
	}
	if asked, allowed := loaded.worker.GetLimits().GetCpuMs(), n.cpuLimitMs; loaded.lowerCPULimit(allowed) {
		slot.log.Warn("deployment asks for a higher limits.cpu_ms than this node allows; the node's counts (CELLOBJECTS_CPU_LIMIT_MS)", "event", "cpu_limit_lowered",
			"script", loaded.name, "version", loaded.version, "asked_ms", asked, "allowed_ms", allowed)
	}
	for _, bad := range loaded.unusableAppLimits {
		slot.log.Warn("deployment carries an unusable limit; running with the node's", "event", "app_limit_unusable",
			"script", loaded.name, "version", loaded.version, "key", bad.key, "rejected", bad.value)
	}
	for _, lowered := range loaded.lowerAppLimits(n.config.Lines) {
		slot.log.Warn("deployment asks for a higher limit than this node allows; the node's counts", "event", "app_limit_lowered",
			"script", loaded.name, "version", loaded.version, "key", lowered.Key,
			"asked_ms", lowered.Asked.Milliseconds(), "allowed_ms", lowered.Allowed.Milliseconds(), "setting", lowered.Setting)
	}
}

func (s *script) lowerAppLimits(rules policyline.Rules) []policyline.Lowered {
	var lowered []policyline.Lowered
	s.app, lowered = rules.ForApp(s.app)
	s.giveWaits()
	return lowered
}

func (s *script) giveWaits() {
	ms := func(limit time.Duration) *uint64 {
		if limit <= 0 {
			return nil
		}
		return new(uint64(limit.Milliseconds()))
	}
	wait, background, alarm := ms(s.app.Wait), ms(s.app.Background), ms(s.app.Alarm)
	if s.worker.Limits == nil {
		if wait == nil && background == nil && alarm == nil {
			return
		}
		s.worker.Limits = &wire.Limits{}
	}
	s.worker.Limits.WaitMs, s.worker.Limits.BackgroundMs, s.worker.Limits.AlarmMs = wait, background, alarm
}

func (s *script) lowerCPULimit(allowed uint64) bool {
	if allowed == 0 || s.worker.GetLimits().GetCpuMs() <= allowed {
		return false
	}
	s.worker.Limits.CpuMs = &allowed
	return true
}

func loadScript(ctx context.Context, bucket Bucket, pointer protocol.DeployPointer) (*script, error) {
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
	bindings := protocol.Bindings(manifest.RawMetadata)
	for _, b := range bindings {
		if props := b.Members["props"]; b.Type() == protocol.BindingService && len(props) > 0 && props[0] != '{' {
			name, _ := b.Text("name")
			return nil, fmt.Errorf("service binding %s `props` must be an object", name)
		}
	}
	if slices.ContainsFunc(bindings, func(b protocol.Binding) bool { return b.Type() == protocol.BindingAI }) {
		return nil, errAI
	}
	if err := runnable(manifest); err != nil {
		return nil, err
	}
	worker := &wire.Worker{ScriptName: manifest.ScriptName, Compat: compat(meta), DoClasses: manifest.DoClasses}
	for _, b := range bindings {
		addBinding(worker, b)
	}
	worker.Vars = append(worker.Vars, cronVars(manifest.Crons)...)
	remotes, err := r2Bindings(worker, bindings)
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
	loaded := &script{name: manifest.ScriptName, version: manifest.Version, prefix: pointer.Prefix, manifest: manifest, worker: worker, remotes: remotes, assetOnly: assetOnly}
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
	return loaded, nil
}

func runnable(manifest protocol.Manifest) error {
	switch {
	case manifest.MainModule.IsNone() && manifest.Assets.IsNone():
		return errors.New("deployment has neither a main module nor assets")
	case len(manifest.Containers) > 0:
		return protocol.UnsupportedFeature(protocol.FeatureContainersV1)
	}
	return nil
}

func addBinding(worker *wire.Worker, b protocol.Binding) {
	name, named := b.Text("name")
	if !named {
		return
	}
	switch b.Type() {
	case protocol.BindingDurableObject:
		if class, ok := b.Text("class_name"); ok {
			worker.Bindings = append(worker.Bindings, &wire.Binding{Name: name, Value: class})
		}
	case protocol.BindingPlainText:
		if text, ok := b.Text("text"); ok && !strings.HasPrefix(name, remoteKeyPrefix) && name != cron.ReservedClass {
			worker.Vars = append(worker.Vars, &wire.Binding{Name: name, Value: text})
		}
	case protocol.BindingKV:
		if id, ok := b.Text("id"); ok {
			worker.KvBindings = append(worker.KvBindings, &wire.Binding{Name: name, Value: id})
		}
	case protocol.BindingD1:
		if database, _, ok := b.D1Identity(); ok {
			worker.D1Bindings = append(worker.D1Bindings, &wire.Binding{Name: name, Value: database})
		}
	case protocol.BindingD1Opener:
		worker.D1Bindings = append(worker.D1Bindings, &wire.Binding{Name: name})
	case protocol.BindingQueue:
		if queue, ok := b.Text("queue"); ok {
			worker.QueueBindings = append(worker.QueueBindings, &wire.QueueBinding{Environment: name, Queue: queue, DeliveryDelay: deliveryDelay(b)})
		}
	case protocol.BindingService:
		if script, ok := b.Text("service"); ok {
			service := &wire.ServiceBinding{Name: name, Script: script, PropsJson: string(b.Members["props"])}
			if entrypoint, ok := b.Text("entrypoint"); ok {
				service.Entrypoint = &entrypoint
			}
			worker.Services = append(worker.Services, service)
		}
	case protocol.BindingWorkflow:
		workflow, runs := b.Text("workflow_name")
		if class, ok := b.Text("class_name"); ok && runs {
			worker.WorkflowBindings = append(worker.WorkflowBindings, &wire.WorkflowBinding{Environment: name, Workflow: workflow, Class: class})
		}
	case protocol.BindingWorkerLoader:
		worker.Loaders = append(worker.Loaders, name)
	case protocol.BindingR2Bucket:
		if bucket, ok := b.Text("bucket_name"); ok {
			worker.R2Bindings = append(worker.R2Bindings, &wire.Binding{Name: name, Value: bucket})
		}
	case protocol.BindingAI, protocol.BindingAssets, protocol.BindingR2RemoteBucket, protocol.BindingR2RemoteOpener:
	}
}

func deliveryDelay(b protocol.Binding) uint32 {
	var delay uint64
	if value := b.Members["delivery_delay"]; len(value) > 0 && value[0] >= '0' && value[0] <= '9' &&
		json.Unmarshal(value, &delay) == nil && delay <= math.MaxUint32 {
		return uint32(delay)
	}
	return 0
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
		RpcParamsDupStubs:           choose("rpc_params_dup_stubs", "rpc_params_transfer_stubs", "2026-01-20"),
	}
}

var ErrStoppedWaiting = errors.New("stopped while waiting for the first deployment")

func (n *Node) awaitDeployment(ctx context.Context) (*deployment, error) {
	waited := false
	for {
		pointer, err := readPointer(ctx, n.config.Bucket)
		if err == nil {
			if waited {
				n.log.Info("", "event", "initial_deployment_found")
			}
			loaded, err := n.loadDeployment(ctx, n.first, pointer)
			if err != nil {
				return nil, err
			}
			return loaded, warm(ctx, n.first, loaded)
		}
		if !errors.Is(err, errNoDeployment) {
			return nil, err
		}
		if !waited {
			waited = true
			n.log.Info("no deployment yet; run `cellobjects deploy` and the node serves it without a restart",
				"event", "awaiting_initial_deployment")
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("%w: %w", ErrStoppedWaiting, ctx.Err())
		case <-time.After(pointerWait):
		}
	}
}
