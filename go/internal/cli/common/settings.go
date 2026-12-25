package common

import (
	_ "embed"
	"errors"
	"fmt"
	"net/netip"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/peer"
)

const Version = "0.6.3"

var BuildStamp string

//go:embed help.txt
var helpText string

func PrintHelp(env *Env) error { return NewOutput(env, Text).Help(helpText) }

func PrintVersion(env *Env) error {
	stamp := ""
	if BuildStamp != "" {
		stamp = "+" + BuildStamp
	}
	return NewOutput(env, Text).Line("cellobjects %s%s", Version, stamp)
}

type ListenKind uint8

const (
	ListenAutoLoopback ListenKind = iota
	ListenLoopbackEphemeral
	ListenExplicit
)

type Listen struct {
	Kind    ListenKind
	Address string
}

type Settings struct {
	DedicatedAppsFile     string
	ControlPlane          bool
	Storage               FleetFlags
	Listen                Listen
	InternalListen        Listen
	Advertise             option.Opt[string]
	UnsafePublicAdvertise bool
	TrustForwardedHeaders bool
	Peers                 []string
	ReadOnly              bool
	JSON                  bool
	DevStore              string
}

const DevStoreVar = "CELLOBJECTS_INTERNAL_DEV_STORE"

const devBucket = "cellobjects-dev"

type Request uint8

const (
	RequestRun Request = iota
	RequestHelp
	RequestVersion
)

func ParseSettings(env *Env, args []string, diagnose bool) (Settings, Request, error) {
	var settings Settings
	refused := func(err error) (Settings, Request, error) { return Settings{}, RequestRun, err }
	if len(args) > 0 {
		switch args[0] {
		case "--help", "-h", "help":
			return settings, RequestHelp, nil
		case "--version", "-V", "version":
			return settings, RequestVersion, nil
		}
	}
	var err error
	if settings.ControlPlane, err = env.Flag("CELLOBJECTS_CLOUD", false); err != nil {
		return refused(err)
	}
	bucket := env.NonEmptyEnv("CELLOBJECTS_BUCKET")
	listen, internal := env.NonEmptyEnv("CELLOBJECTS_ADDR"), env.NonEmptyEnv("CELLOBJECTS_INTERNAL_ADDR")
	settings.Advertise = env.NonEmptyEnv("CELLOBJECTS_ADVERTISE")
	if !diagnose && len(args) == 0 && !settings.ControlPlane &&
		bucket.IsNone() && listen.IsNone() && internal.IsNone() && settings.Advertise.IsNone() {
		return settings, RequestHelp, nil
	}
	settings.Storage = FleetFlags{
		Bucket:   bucket,
		Endpoint: env.NonEmptyEnv("S3_ENDPOINT"),
		Region:   option.Some(env.regionFromEnvironment().UnwrapOr(defaultRegion)),
	}
	if settings.UnsafePublicAdvertise, err = env.Flag("CELLOBJECTS_UNSAFE_PUBLIC_ADVERTISE", false); err != nil {
		return refused(err)
	}
	if settings.TrustForwardedHeaders, err = env.Flag("CELLOBJECTS_TRUST_FORWARDED_HEADERS", false); err != nil {
		return refused(err)
	}

	for i := 0; i < len(args); i++ {
		argument := args[i]
		value := func(flag string) (string, error) {
			i++
			if i == len(args) {
				return "", errors.New(flag + " requires a value")
			}
			return args[i], nil
		}
		taken, err := settings.Storage.Consume(argument, value)
		if err != nil {
			return refused(err)
		}
		if taken {
			continue
		}
		var into *option.Opt[string]
		switch {
		case !diagnose && argument == "--dedicated-apps":
			settings.DedicatedAppsFile, err = value(argument)
			if err != nil {
				return refused(err)
			}
			if settings.DedicatedAppsFile == "" {
				return refused(errors.New("--dedicated-apps requires a path"))
			}
		case argument == "--control-plane":
			settings.ControlPlane = true
		case argument == "--no-control-plane":
			settings.ControlPlane = false
		case argument == "--listen":
			into = &listen
		case argument == "--internal-listen":
			into = &internal
		case argument == "--advertise":
			into = &settings.Advertise
		case argument == "--unsafe-public-advertise":
			settings.UnsafePublicAdvertise = true
		case argument == "--trust-forwarded-headers":
			settings.TrustForwardedHeaders = true
		case argument == "--config":
			if _, err := value(argument); err != nil {
				return refused(err)
			}
		case argument == "--peer" && diagnose:
			id, err := value(argument)
			if err != nil {
				return refused(errors.New("--peer requires a node-session ID"))
			}
			if !peer.ValidIdentity(id) {
				return refused(errors.New("--peer must be one safe node-session ID without a path or whitespace"))
			}
			settings.Peers = append(settings.Peers, id)
		case argument == "--read-only" && diagnose:
			settings.ReadOnly = true
		case argument == "--json" && diagnose:
			settings.JSON = true
		default:
			return refused(fmt.Errorf("unknown command or option: %s; run `cellobjects --help` for usage", argument))
		}
		if into != nil {
			text, err := value(argument)
			if err != nil {
				return refused(err)
			}
			*into = option.Some(text)
		}
	}
	if err := settings.resolveListeners(listen, internal); err != nil {
		return refused(err)
	}
	devStore := false
	if !diagnose {
		settings.DevStore, devStore = env.Raw(DevStoreVar)
	}
	if devStore && (settings.ControlPlane || settings.Storage.Bucket.Value != devBucket ||
		settings.Storage.Endpoint.IsSome() || settings.Advertise.IsSome()) {
		return refused(errors.New("the internal development store requires the cellobjects dev node configuration"))
	}
	return settings, RequestRun, nil
}

func (s *Settings) resolveListeners(listen, internal option.Opt[string]) error {
	switch {
	case listen.IsSome():
		s.Listen = Listen{Kind: ListenExplicit, Address: listen.Value}
	case s.ControlPlane:
		s.Listen = Listen{Kind: ListenAutoLoopback}
	default:
		s.Listen = Listen{Kind: ListenExplicit, Address: "127.0.0.1:8080"}
	}
	s.InternalListen = Listen{Kind: ListenLoopbackEphemeral}
	if internal.IsSome() {
		s.InternalListen = Listen{Kind: ListenExplicit, Address: internal.Value}
		return nil
	}
	if address, err := netip.ParseAddrPort(listen.Value); err == nil && (!address.Addr().IsLoopback() || address.Addr().Is4In6()) {
		return errors.New("a non-loopback --listen or CELLOBJECTS_ADDR requires an explicit --internal-listen or " +
			"CELLOBJECTS_INTERNAL_ADDR; cellobjects does not reuse the public Worker listener for peers")
	}
	if s.Advertise.IsSome() {
		return errors.New("--advertise or CELLOBJECTS_ADVERTISE requires an explicit --internal-listen or " +
			"CELLOBJECTS_INTERNAL_ADDR; the default internal listener uses a random loopback port")
	}
	return nil
}
