package node

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/maphash"
	"io"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/cellhost"
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/deploy"
	"github.com/Cell-Objects/mitosis-go/go/internal/enginehost"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/scope"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/assets"
	policyoutcome "github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/tenancy"
)

type DedicatedApp struct {
	ID           string `json:"id"`
	Customer     string `json:"customer,omitempty"`
	Host         string `json:"host"`
	Quarantine   bool   `json:"quarantine,omitempty"`
	IdleSeconds  uint32 `json:"idle_seconds,omitempty"`
	Shard        string `json:"shard,omitempty"`
	RSSHighBytes uint64 `json:"rss_high_bytes,omitempty"`
}

type AppsFile struct {
	ServesCustomers bool           `json:"serves_customers,omitempty"`
	Apps            []DedicatedApp `json:"apps"`
}

func ReadDedicatedApps(path string) (AppsFile, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return AppsFile{}, err
	}
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	var file AppsFile
	if trimmed := bytes.TrimLeft(data, " \t\r\n"); len(trimmed) > 0 && trimmed[0] == '{' {
		err = d.Decode(&file)
	} else {
		err = d.Decode(&file.Apps)
	}
	if err != nil {
		return AppsFile{}, err
	}
	if d.Decode(new(any)) != io.EOF {
		return AppsFile{}, errors.New("unexpected data after dedicated apps")
	}
	if len(file.Apps) == 0 {
		return AppsFile{}, errors.New("dedicated apps file is empty")
	}
	return file, nil
}

type appSlot struct {
	*engineSlot
	id, hostname string
	customer     string
	index        uint64
	bucket       Bucket
	reloading    sync.Mutex
	loading      sync.Mutex
	deployed     *deployment
	files        *assets.Store
	before       *assets.Resolver
	failed       *ingress.Reload
	current      atomic.Pointer[generation]
	lastID       uint64
	surface      *surface
	tried        atomic.Bool
}

type engineSlot struct {
	admission   sync.RWMutex
	idle        time.Duration
	lastUse     atomic.Int64
	activeMu    sync.Mutex
	active      []*appSlot
	name        string
	relativeDir string
	class       enginehost.Class
	members     []*appSlot
	process     *enginehost.Engine
	replica     *replicated
	rssHigh     uint64
	pressured   atomic.Pointer[enginehost.Instance]
	heaps       atomic.Pointer[engineHeaps]
}

type appSlots struct {
	servesCustomers bool
	owners          *cellOwners
	ensure          func(context.Context, *appSlot) error
	engines         []*engineSlot
	ordered         []*appSlot
	hosts           map[string]*appSlot
	apps            map[string]*appSlot
}

var slotName = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)
var dnsLabel = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

func configuredSlots(config Config, main *appSlot) (*appSlots, error) {
	p := &appSlots{hosts: make(map[string]*appSlot), apps: make(map[string]*appSlot)}
	main.surface = newSurface()
	if len(config.DedicatedApps) == 0 {
		main.engineSlot = &engineSlot{name: engineID, class: config.Engine.Class, members: []*appSlot{main}}
		p.engines = []*engineSlot{main.engineSlot}
		main.id, main.bucket = engineID, config.Bucket
		p.ordered = []*appSlot{main}
		return p, nil
	}

	p.owners = &cellOwners{seed: maphash.MakeSeed()}
	shards := map[string]*engineSlot{}
	customers := make([]string, 0, len(config.DedicatedApps))
	for i, a := range config.DedicatedApps {
		if a.Customer != "" && (!tenancy.ValidID(a.Customer) || tenancy.Reserved(a.Customer)) {
			return nil, fmt.Errorf("invalid customer %q of app %q", a.Customer, a.ID)
		}
		customers = append(customers, a.Customer)
		key := tenancy.Key(a.Customer, a.ID)
		host := strings.TrimSuffix(strings.ToLower(a.Host), ".")
		if !slotName.MatchString(a.ID) || p.apps[key] != nil || len(host) > 253 || p.hosts[host] != nil {
			return nil, fmt.Errorf("invalid or duplicate app %q or host %q", key, a.Host)
		}
		for _, label := range strings.Split(host, ".") {
			if !dnsLabel.MatchString(label) {
				return nil, fmt.Errorf("invalid dedicated hostname %q", a.Host)
			}
		}

		s := main
		if i > 0 {
			s = &appSlot{surface: newSurface()}
		}
		s.id, s.customer, s.hostname, s.index = key, a.Customer, host, uint64(i+1)
		physical := &engineSlot{name: key, relativeDir: filepath.Join("dedicated", key), rssHigh: a.RSSHighBytes}
		if a.Quarantine && a.Shard != "" {
			return nil, fmt.Errorf("quarantined app %s cannot share a shard", key)
		}
		if a.IdleSeconds != 0 && a.Shard == "" && !a.Quarantine {
			return nil, errors.New("idle_seconds requires a shard or quarantine")
		}
		idle := time.Duration(a.IdleSeconds) * time.Second
		if idle == 0 {
			idle = 5 * time.Minute
		}
		if a.Quarantine {
			physical.idle = idle
			physical.name, physical.class = "quarantine."+key, enginehost.Quarantine
			physical.relativeDir = filepath.Join("quarantine", key)
		}
		if a.Shard != "" {
			if !slotName.MatchString(a.Shard) {
				return nil, fmt.Errorf("invalid shard %q", a.Shard)
			}
			if existing := shards[a.Shard]; existing != nil {
				physical = existing
				if physical.idle != idle {
					return nil, fmt.Errorf("conflicting idle times for shard %q", a.Shard)
				}
				if physical.rssHigh != a.RSSHighBytes {
					return nil, fmt.Errorf("conflicting RSS limits for shard %q", a.Shard)
				}
			} else {
				physical.idle = idle
				physical.name, physical.class = "shard."+a.Shard, enginehost.Shard
				physical.relativeDir = filepath.Join("shards", a.Shard)
				shards[a.Shard] = physical
			}
		}
		if len(physical.members) == 0 {
			p.engines = append(p.engines, physical)
		}
		physical.members = append(physical.members, s)
		s.engineSlot = physical
		s.bucket = appBucket{config.Bucket, "tenants/" + key + "/"}
		p.apps[key] = s
		p.hosts[host] = s
		p.ordered = append(p.ordered, s)
	}
	p.servesCustomers = config.ServesCustomers || tenancy.ServesCustomers(customers)
	return p, nil
}

type appBucket struct {
	Bucket
	prefix string
}

func (b appBucket) Location() string { return keyIn(b.Bucket, strings.TrimSuffix(b.prefix, "/")) }

func (b appBucket) Get(ctx context.Context, key string) policyoutcome.Read[[]byte] {
	return b.Bucket.Get(ctx, b.prefix+key)
}
func (p *appSlots) dedicated() bool { return p != nil && len(p.hosts) > 0 }
func (p *appSlots) host(authority string) *appSlot {
	if !p.dedicated() {
		return p.ordered[0]
	}
	if h, _, err := net.SplitHostPort(authority); err == nil {
		authority = h
	}
	return p.hosts[strings.TrimSuffix(strings.ToLower(authority), ".")]
}
func (s *engineSlot) dir(mainDir string) string {
	if s.relativeDir == "" {
		return mainDir
	}
	return filepath.Join(filepath.Dir(mainDir), s.relativeDir)
}
func ownsObject(app, cell string) bool {
	root, _, _ := strings.Cut(cell, "/facets/")
	class, id, ok := strings.Cut(root, ":")
	parsed, valid := scope.ParseObjectID(id)
	return ok && valid && appClass(class) && parsed.InNamespace(scope.AppNamespaceKey(app, class))
}

func appClass(class string) bool {
	return class != "" && (!deploy.IsReservedClass(class) || deploy.IsSharedReservedClass(class))
}

func (p *appSlots) forCell(cell string) (*appSlot, error) {
	if !p.dedicated() {
		return p.ordered[0], nil
	}
	root, _, _ := strings.Cut(cell, "/facets/")
	if owner := p.owners.lookup(root); owner != nil {
		return owner, nil
	}
	class, id, ok := strings.Cut(root, ":")
	parsed, valid := scope.ParseObjectID(id)
	if ok && valid && appClass(class) {
		for _, s := range p.ordered {
			if parsed.InNamespace(scope.AppNamespaceKey(s.id, class)) {
				p.owners.remember(root, s)
				return s, nil
			}
		}
	}
	return nil, fmt.Errorf("no dedicated app owns cell %q", cell)
}
func (s *appSlot) configure(d *deployment) error {
	if s.hostname == "" {
		return nil
	}
	w := d.worker
	switch {
	case len(w.WorkflowBindings) != 0:
		return fmt.Errorf("dedicated app %s binds Workflows, which the engine pool does not scope to an app yet", s.id)
	case len(cronsOf(w)) != 0:
		return fmt.Errorf("dedicated app %s has cron triggers, which the engine pool does not scope to an app yet", s.id)
	}
	for _, b := range w.R2Bindings {
		if !deploy.ValidResourceName(b.GetValue()) {
			return fmt.Errorf("dedicated app %s binds R2 bucket %q, which is not a valid bucket name", s.id, b.GetValue())
		}
	}
	for _, class := range w.DoClasses {
		if !appClass(class) {
			return fmt.Errorf("dedicated app %s declares reserved class %s", s.id, class)
		}
	}
	for _, service := range w.Services {
		if service.GetScript() == w.ScriptName {
			service.Script = s.id
		}
	}
	w.ScriptName, w.Tenant = s.id, s.id
	return nil
}
func (n *Node) publicDeployment(ctx context.Context, authority string) (ingress.Deployment, error) {
	slot := n.slots.host(authority)
	if slot == nil {
		return nil, ingress.ErrUnknownApp
	}
	if !n.slots.dedicated() {
		return n.deployment(), nil
	}
	if slot.idle == 0 {
		g, err := slot.serving()
		if err != nil {
			return nil, err
		}
		return g, nil
	}
	slot.admission.RLock()
	instance, err := slot.process.Current()
	if err == nil && slot.pressured.Load() == instance {
		slot.admission.RUnlock()
		return nil, errors.New("assigned engine under memory pressure")
	}
	if err := n.ensureApp(ctx, slot); err != nil {
		slot.admission.RUnlock()
		return nil, errAppUnavailable
	}
	g, err := slot.serving()
	if err != nil {
		slot.admission.RUnlock()
		return nil, err
	}
	return &shardRequest{generation: g, engine: slot.engineSlot}, nil
}

var errAppUnavailable = errors.New("assigned deployment unavailable")

func (slot *appSlot) serving() (*generation, error) {
	instance, err := slot.process.Current()
	if err != nil {
		return nil, errors.New("assigned engine unavailable")
	}
	g := slot.current.Load()
	if g == nil || g.instance != instance {
		return nil, errAppUnavailable
	}
	if slot.pressured.Load() == instance {
		return nil, errors.New("assigned engine under memory pressure")
	}
	return g, nil
}

func (n *Node) appHealthy(ctx context.Context, authority string) bool {
	if !n.slots.dedicated() {
		return true
	}
	s := n.slots.host(authority)
	if s == nil {
		return true
	}
	if s.idle > 0 && s.current.Load() == nil {
		if !s.process.Cold() && !s.available() {
			return false
		}
		pointer, err := readPointer(ctx, s.bucket)
		if err != nil || !s.loading.TryLock() {
			return false
		}
		defer s.loading.Unlock()
		return s.failed == nil || s.failed.Version != pointer.Version || s.failed.Prefix != pointer.Prefix
	}
	_, err := s.serving()
	return err == nil
}

func (n *Node) slotOwns(slot *engineSlot, cell string) bool {
	found, err := n.slots.forCell(cell)
	return err == nil && found.engineSlot == slot
}

func (c *cells) dedicatedScope(caller *cellhost.Request, target string) (string, error) {
	if !c.slots.dedicated() {
		return target, nil
	}
	slot := c.slots.apps[caller.App]
	if slot == nil {
		return "", errors.New("unknown calling app")
	}
	g := slot.current.Load()
	if g == nil || g.instance.Node != caller.Node {
		return "", errors.New("unknown calling engine")
	}
	root, _, _ := strings.Cut(target, "/facets/")
	if owner := c.slots.owners.lookup(root); owner != nil {
		if owner == slot {
			return target, nil
		}
		return "", errors.New("cell belongs to another dedicated app")
	}
	if !ownsObject(caller.App, target) {
		return "", errors.New("cell belongs to another dedicated app")
	}
	c.slots.owners.remember(root, slot)
	return target, nil
}

func (s *engineSlot) recordRSS(i *enginehost.Instance, rss uint64) {
	if s.rssHigh == 0 || rss == 0 {
		return
	}
	if rss >= s.rssHigh {
		s.pressured.Store(i)
	} else if rss <= s.rssHigh-s.rssHigh/10 {
		s.pressured.Store(nil)
	}
}

type engineHeaps struct {
	engine string
	next   *atomic.Uint64
	mu     sync.Mutex
	ids    map[uint64]core.HeapId
}

func (h *engineHeaps) lookup(local uint64) core.HeapId {
	h.mu.Lock()
	defer h.mu.Unlock()
	if id, ok := h.ids[local]; ok {
		return id
	}
	id := core.NewHeapId(h.next.Add(1))
	h.ids[local] = id
	return id
}
func (n *Node) reloadSelected(ctx context.Context, id string) ingress.Reload {
	if !n.slots.dedicated() && id == "" {
		return n.Reload(ctx)
	}
	if slot := n.slots.apps[id]; slot != nil {
		if slot.idle != 0 {
			slot.admission.RLock()
			defer slot.admission.RUnlock()
			slot.touch()
			slot.process.Wake()
			if _, err := slot.process.Wait(ctx); err != nil {
				return ingress.Reload{Outcome: "failed", Error: err.Error()}
			}
		}
		return n.reloadApp(ctx, true, slot)
	}
	return ingress.Reload{Outcome: "failed", Error: "reload requires a configured app ID"}
}
