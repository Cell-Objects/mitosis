package r2

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"strconv"

	"github.com/Cell-Objects/mitosis-go/go/internal/deploy"
	"github.com/Cell-Objects/mitosis-go/go/internal/egress/dial"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
)

const (
	openedNamePrefix = "@open/"

	MaxRemotes = 1024

	keyFieldMax = 256
)

type openedBuckets struct {
	byName map[string]*remote
	names  map[openedKey]string
	next   uint64
	from   map[uint64]uint64
}

type openedKey struct {
	app    uint64
	digest settingsDigest
}

func appOf(generation uint64) uint64 { return generation >> 32 }

type settingsDigest [sha256.Size]byte

func digestOf(config RemoteConfig) settingsDigest {
	h := sha256.New()
	for _, field := range []string{config.Binding, config.Endpoint, config.Bucket, config.Region, config.AccessKeyID, config.SecretAccessKey} {
		var size [8]byte
		binary.BigEndian.PutUint64(size[:], uint64(len(field)))
		h.Write(size[:])
		h.Write([]byte(field))
	}
	var digest settingsDigest
	h.Sum(digest[:0])
	return digest
}

func CheckOpened(config RemoteConfig) error {
	binding := config.Binding
	if !deploy.ValidBinding(binding) {
		return errors.New("open(): `binding` is not a binding name (a letter, _ or $, then letters, digits, _ or $; at most 128)")
	}
	refused := func(text string) error { return fmt.Errorf("open() %s: %s", binding, text) }
	switch {
	case !deploy.ValidHTTPSEndpoint(config.Endpoint):
		return refused("`endpoint` must be https://HOST[:PORT] (no path, no user, no http)")
	case !ValidRemoteBucket(config.Bucket):
		return refused("`bucket` is not an R2 bucket name (3-63 of a-z 0-9 -, a letter or digit at both ends)")
	case !ValidRegion(config.Region):
		return refused("`region` is not a region name (1-32 of a-z 0-9 -)")
	case !validKeyField(config.AccessKeyID):
		return refused("`access_key_id` must be 1-" + strconv.Itoa(keyFieldMax) + " printable ASCII characters without spaces")
	case !validKeyField(config.SecretAccessKey):
		return refused("`secret_access_key` must be 1-" + strconv.Itoa(keyFieldMax) + " printable ASCII characters without spaces")
	}
	return nil
}

func ValidRegion(region string) bool {
	if region == "" || len(region) > 32 {
		return false
	}
	for _, c := range []byte(region) {
		if c != '-' && (c < '0' || c > '9') && (c < 'a' || c > 'z') {
			return false
		}
	}
	return true
}

func validKeyField(value string) bool {
	if value == "" || len(value) > keyFieldMax {
		return false
	}
	for _, c := range []byte(value) {
		if c < '!' || c > '~' {
			return false
		}
	}
	return true
}

func (s *Store) Open(generation uint64, config RemoteConfig) (name string, err error) {
	how := "refused"
	defer func() { traceOpened(generation, config, name, how, err) }()
	if err := CheckOpened(config); err != nil {
		return "", err
	}
	key := openedKey{app: appOf(generation), digest: digestOf(config)}
	s.mu.Lock()
	defer s.mu.Unlock()
	o := &s.opened
	if generation < o.from[key.app] {
		return "", fmt.Errorf("open() %s: the Worker's deployment was replaced", config.Binding)
	}
	name, named := o.names[key]
	if r := o.byName[name]; named && r != nil {
		r.generation = max(r.generation, generation)
		how = "known"
		return name, nil
	}
	if len(s.remotes)+len(o.byName) >= MaxRemotes {
		return "", fmt.Errorf("open() %s: this node holds %d remote buckets already", config.Binding, MaxRemotes)
	}
	if o.byName == nil {
		o.byName, o.names = map[string]*remote{}, map[openedKey]string{}
	}
	how = "reopened"
	if !named {
		name = openedNamePrefix + strconv.FormatUint(o.next, 10)
		o.next++
		o.names[key] = name
		how = "new"
	}
	o.byName[name] = &remote{config: config, store: s, gate: make(chan struct{}, 1), opened: true, generation: generation}
	return name, nil
}

func (s *Store) KeepOpenedFrom(first uint64) {
	var dropped []*bucket.Store
	var names []string
	s.mu.Lock()
	o := &s.opened
	app := appOf(first)
	if o.from == nil {
		o.from = map[uint64]uint64{}
	}
	o.from[app] = max(o.from[app], first)
	for name, r := range o.byName {
		if appOf(r.generation) != app || r.generation >= o.from[app] {
			continue
		}
		delete(o.byName, name)
		names = append(names, name)
		if store := r.drop(); store != nil {
			dropped = append(dropped, store)
		}
	}
	kept := len(o.byName)
	s.mu.Unlock()
	traceDropped(first, names, len(dropped), kept)
	for _, store := range dropped {
		_ = store.Close()
	}
}

func (s *Store) OpenedCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.opened.byName)
}

func Dialing(dialer *dial.Dialer) bucket.DialFunc {
	return func(ctx context.Context, _, address string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(address)
		if err != nil {
			return nil, err
		}
		number, err := strconv.ParseUint(port, 10, 16)
		if err != nil {
			return nil, err
		}
		conn, err := dialer.Dial(ctx, dial.Target{Host: host, Port: uint16(number), Channel: dial.R2Open, Scheme: "https"})
		var denied *dial.Denied
		switch {
		case errors.As(err, &denied):
			return nil, &bucket.Error{Kind: bucket.KindNotSent, Op: "connect", Err: err}
		case err != nil:
			return nil, err
		}
		return conn, nil
	}
}
