package node

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/maphash"
	"io"
	"log/slog"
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
	"github.com/Cell-Objects/mitosis-go/go/internal/enginehost"
	facetplace "github.com/Cell-Objects/mitosis-go/go/internal/facets/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/scope"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/assets"
	"github.com/Cell-Objects/mitosis-go/go/internal/line"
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
	log          *slog.Logger
	cpuLimits    cpuLimits
	id, hostname string
	customer     string
	app          scope.App
	index        uint64
	bucket       Bucket
	reloading    sync.Mutex
	loading      sync.Mutex
	deployed     *deployment
	files        *assets.Store
	before       []*assets.Resolver
	failed       *refusedDeployment
	warned       string
	current      atomic.Pointer[generation]
	lastID       uint64
	surface      *surface
	tried        atomic.Bool
}

type engineSlot struct {
	whose     []slog.Attr
	log       *slog.Logger
	cpuLimits cpuLimits
	busy      busy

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
	uploads     *line.Unfinished
}

type appSlots struct {
	servesCustomers bool
	log             *slog.Logger
	owners          *cellOwners
	ensure          func(context.Context, *appSlot) error
	engines         []*engineSlot
	ordered         []*appSlot
	hosts           map[string]*appSlot
	apps            map[string]*appSlot
}

var slotName = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)
var dnsLabel = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

func (p *appSlots) boundUploads(places int, rests time.Duration) {
	for _, engine := range p.engines {
		engine.uploads = line.NewPlaces("uploads to engine "+engine.name, places, rests, engine.log)
	}
}

func configuredSlots(config Config) (*appSlots, error) {
	if config.Log == nil {
		config.Log = slog.Default()
	}
	p := &appSlots{log: config.Log, hosts: make(map[string]*appSlot), apps: make(map[string]*appSlot)}
	if len(config.DedicatedApps) == 0 {
		engine := &engineSlot{name: engineID, class: config.Engine.Class, log: config.Log}
		app := &appSlot{engineSlot: engine, id: engineID, log: config.Log, bucket: config.Bucket, surface: newSurface()}
		engine.members = []*appSlot{app}
		p.engines, p.ordered = []*engineSlot{engine}, []*appSlot{app}
		return p, nil
	}

	p.owners = &cellOwners{seed: maphash.MakeSeed()}
	p.log = slog.New(ownerLog{Handler: config.Log.Handler(), root: config.Log.Handler(), slots: p})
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

		app, err := scope.AppOf(key)
		if err != nil {
			return nil, err
		}
		s := &appSlot{id: key, app: app, customer: a.Customer, hostname: host, index: uint64(i + 1), surface: newSurface()}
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
				if err := s.sharesWith(existing.members[0], a.Shard); err != nil {
					return nil, err
				}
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
		s.bucket = appBucket{config.Bucket, s.app.Folder()}
		p.apps[key] = s
		p.hosts[host] = s
		p.ordered = append(p.ordered, s)
	}
	p.servesCustomers = config.ServesCustomers || tenancy.ServesCustomers(customers)
	p.nameLogs()
	return p, nil
}

func (s *appSlot) sharesWith(first *appSlot, shard string) error {
	if s.customer == first.customer {
		return nil
	}
	return fmt.Errorf("app %s of %s cannot be in shard %q, which holds app %s of %s: a shard holds the apps of one customer. "+
		`Give the app another shard, or leave "shard" out, and it gets an engine of its own`,
		s.id, owner(s.customer), shard, first.id, owner(first.customer))
}

func owner(customer string) string {
	if customer == "" {
		return "the operator"
	}
	return "customer " + customer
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

func (p *appSlots) ofGeneration(id uint64) *appSlot {
	if !p.dedicated() {
		return p.ordered[0]
	}
	index := id >> 32
	if index == 0 || index > uint64(len(p.ordered)) {
		return nil
	}
	return p.ordered[index-1]
}

func (s *engineSlot) dir(mainDir string) string {
	if s.relativeDir == "" {
		return mainDir
	}
	return filepath.Join(filepath.Dir(mainDir), s.relativeDir)
}
func ownsObject(app scope.App, cell string) bool {
	root := facetplace.Room(cell)
	class, _, _ := strings.Cut(root, ":")
	return scope.AppClass(class) && app.Owns(root)
}

func (p *appSlots) forCell(cell string) (*appSlot, error) {
	if !p.dedicated() {
		return p.ordered[0], nil
	}
	root := facetplace.Room(cell)
	if owner := p.owners.lookup(root); owner != nil {
		return owner, nil
	}
	class, id, ok := strings.Cut(root, ":")
	parsed, valid := scope.ParseObjectID(id)
	if ok && valid && scope.AppClass(class) {
		for _, s := range p.ordered {
			if parsed.InNamespace(s.app.Namespace("", class)) {
				p.owners.remember(root, s)
				return s, nil
			}
		}
	}
	return nil, fmt.Errorf("%w: no dedicated app owns cell %q", ingress.ErrUnknownObject, cell)
}

func (s *appSlot) own(d *deployment) {
	if s.hostname == "" {
		return
	}
	w := d.primary.worker
	for _, service := range w.Services {
		if service.GetScript() == w.ScriptName {
			service.Script = s.id
		}
	}
	w.ScriptName, w.Tenant, d.primary.name = s.id, s.id, s.id
}
func (n *Node) publicDeployment(ctx context.Context, authority string) (ingress.Deployment, *slog.Logger, error) {
	slot := n.slots.host(authority)
	if slot == nil {
		return nil, n.log, ingress.ErrUnknownApp
	}
	deployment, err := n.admitted(ctx, slot)
	return deployment, slot.log, err
}

func (n *Node) admitted(ctx context.Context, slot *appSlot) (ingress.Deployment, error) {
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
		if !s.loading.TryLock() {
			return true
		}
		failed := s.failed
		s.loading.Unlock()
		if failed == nil {
			return true
		}
		pointer, err := readPointer(ctx, s.bucket)
		return err == nil && pointer.text != failed.pointer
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
	root := facetplace.Room(target)
	if owner := c.slots.owners.lookup(root); owner != nil {
		if owner == slot {
			return target, nil
		}
		return "", errors.New("cell belongs to another dedicated app")
	}
	if !ownsObject(slot.app, target) {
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
