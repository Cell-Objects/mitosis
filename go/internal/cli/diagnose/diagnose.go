package diagnosecmd

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/cli/common"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/peerauth"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/records"
)

type check struct {
	verdict, subject, detail string
}

func (c check) Lines() []string {
	text := c.verdict + " " + c.subject
	if c.detail != "" {
		text += ": " + c.detail
	}
	return []string{text}
}

func (c check) JSON() any {
	return map[string]any{"verdict": c.verdict, "check": c.subject, "detail": c.detail}
}

func ok(subject, detail string) check   { return check{"ok", subject, detail} }
func fail(subject, detail string) check { return check{"fail", subject, detail} }
func skip(subject, detail string) check { return check{"skip", subject, detail} }

func Run(ctx context.Context, env *common.Env, args []string) error {
	settings, request, err := common.ParseSettings(env, args, true)
	switch {
	case err != nil:
		return err
	case request == common.RequestHelp:
		return common.PrintHelp(env)
	case request == common.RequestVersion:
		return common.PrintVersion(env)
	}
	checks, release, err := bindChecks(settings)
	if err != nil {
		return err
	}
	defer release()
	if settings.ControlPlane {
		return errors.New("managed diagnostics (--control-plane) are not in this Go build; use the Rust cellobjects binary")
	}
	if settings.Storage.Bucket.IsNone() {
		return errors.New("cellobjects diagnose requires --bucket")
	}
	store, openErr := env.OpenBucket(ctx, common.Storage{
		Bucket:   settings.Storage.Bucket.Value,
		Endpoint: settings.Storage.Endpoint,
		Region:   settings.Storage.Region.Value,
	})
	var unreachable *common.UnreachableError
	if openErr != nil && !errors.As(openErr, &unreachable) {
		return openErr
	}

	format := common.Text
	if settings.JSON {
		format = common.JSON
	}
	out := common.NewOutput(env, format)
	for _, bound := range checks {
		if err := out.Row(bound); err != nil {
			return err
		}
	}
	verdict := openErr
	if openErr == nil {
		defer func() { _ = store.Close() }()
		run := diagnosis{env: env, out: out, store: store, settings: settings}
		verdict = run.checks(ctx)
	}
	if err := out.Finish(); err != nil {
		return err
	}
	return verdict
}

type diagnosis struct {
	env      *common.Env
	out      *common.Output
	store    *bucket.Store
	settings common.Settings
}

func (d diagnosis) checks(ctx context.Context) error {
	if err := d.out.Row(ok("bucket "+d.store.Scheme()+"://"+d.store.Name(), "")); err != nil {
		return err
	}
	if err := d.probeStorage(ctx); err != nil {
		return err
	}
	directory := common.Directory{Store: d.store, Now: func() uint64 { return nowMs(d.env) }}
	peers, enumerated := d.settings.Peers, len(d.settings.Peers) == 0
	if enumerated {
		var err error
		if peers, err = directory.NodeLeaseIDs(ctx); err != nil {
			return err
		}
		if err := d.out.Row(ok("fleet", fmt.Sprintf("%d node lease(s) enumerated", len(peers)))); err != nil {
			return err
		}
	}
	if len(peers) == 0 {
		return nil
	}
	key, err := peerauth.LoadExisting(ctx, common.Secrets{Store: d.store})
	if err != nil {
		return err
	}
	auth, err := peerauth.New(key, "diagnostic")
	if err != nil {
		return err
	}
	prober := newProber(d.env, auth)
	defer prober.client.CloseIdleConnections()

	failures, expired := 0, 0
	for _, peer := range peers {
		verdict := d.peer(ctx, directory, prober, peer, enumerated)
		switch verdict.verdict {
		case "fail":
			failures++
		case "skip":
			expired++
		}
		if err := d.out.Row(verdict); err != nil {
			return err
		}
	}
	if expired > 0 {
		if err := d.out.Row(ok("fleet", fmt.Sprintf("skipped %d expired node lease(s)", expired))); err != nil {
			return err
		}
	}
	if failures > 0 {
		return fmt.Errorf("fleet diagnostics failed for %d peer(s)", failures)
	}
	return nil
}

func (d diagnosis) probeStorage(ctx context.Context) error {
	if d.settings.ReadOnly {
		return d.out.Row(skip("bucket write probe", "--read-only"))
	}
	err := d.store.ProbeCAS(ctx)
	if err == nil {
		return d.out.Row(ok("bucket conditional write", "create, reject-create, update, reject-stale"))
	}
	detail := err.Error()
	if bucket.IsUnauthorized(err) {
		detail = "the credential cannot write to the bucket, and a cellobjects node requires write " +
			"access; pass --read-only to diagnose with a read-only credential"
	}
	if err := d.out.Row(fail("bucket conditional write", detail)); err != nil {
		return err
	}
	return errors.New("bucket failed the storage conformance probe")
}

func (d diagnosis) peer(ctx context.Context, directory common.Directory, prober *prober, peer string, enumerated bool) check {
	subject := "peer " + peer
	lease, live, err := directory.LiveNodeLease(ctx, peer)
	switch {
	case err != nil:
		return fail(subject, common.Outermost(err))
	case !live && enumerated:
		return skip(subject, "lease is expired")
	case !live:
		return fail(subject, "node "+peer+" lease is expired")
	}
	advertise, err := common.ParseAdvertise(lease.Addr)
	if err != nil {
		return fail(subject, fmt.Sprintf("malformed advertise address %s: %s",
			common.DebugString(lease.Addr), common.Outermost(err)))
	}
	if advertise.IsPublicIP() && !d.settings.UnsafePublicAdvertise {
		return fail(subject, "unsafe public advertise address "+lease.Addr+
			"; use a private overlay or --unsafe-public-advertise")
	}
	if err := prober.probe(ctx, lease); err != nil {
		return fail(subject+" at "+lease.Addr, common.Outermost(err))
	}
	return ok("peer "+lease.Node+" at "+lease.Addr, describeLoad(lease, nowMs(d.env)))
}

func describeLoad(lease records.NodeLease, now uint64) string {
	load := lease.Load
	age, rss := "unknown", "unknown"
	if load.SampledMs != 0 {
		age = strconv.FormatUint(now-min(now, load.SampledMs), 10)
	}
	if load.RssBytes > 1 {
		rss = strconv.FormatUint(load.RssBytes, 10)
	}
	return fmt.Sprintf("(signed direct probe) protocol=%d owned_cells=%s resident_cells=%d "+
		"websockets=%d rss_bytes=%s in_use_bytes=%s cpu_percent=%.2f fds=%d/%d "+
		"pressured=%t shed_cells=%d restoring=%d load_age_ms=%s",
		lease.PeerProtocol, orUnknown(load.OwnedCells), load.ResidentCells,
		load.HostWebsockets, rss, orUnknown(load.InUseBytes), float64(load.CPUPercentX100)/100,
		load.OpenFds, load.FdLimit, load.Pressured, load.ShedCells, load.Restoring, age)
}

func orUnknown[T any](value option.Opt[T]) string {
	if value.IsNone() {
		return "unknown"
	}
	return fmt.Sprint(value.Value)
}

func nowMs(env *common.Env) uint64 { return uint64(max(env.Now().UnixMilli(), 0)) }

func newProber(env *common.Env, auth *peerauth.Auth) *prober {
	return &prober{
		env:  env,
		auth: auth,
		client: &http.Client{
			Transport:     &http.Transport{DialContext: (&net.Dialer{Timeout: 3 * time.Second}).DialContext},
			Timeout:       5 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}
