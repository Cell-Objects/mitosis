package draintoken

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/coretypes"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/records"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/stopwatch"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/decode"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/drain"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/parts"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

const (
	Key    = prefix + "token.json"
	prefix = "drain/"
	TTLMs  = 120_000

	retryDelay = time.Second
)

type Bucket interface {
	Lookup(ctx context.Context, key string) outcome.Read[[]byte]
	PutCAS(ctx context.Context, key string, body []byte, condition bucket.Precondition) outcome.Write
	List(ctx context.Context, prefix string) ([]bucket.Meta, error)
}

type wire struct {
	Node                string         `json:"node"`
	ExpiresMs           uint64         `json:"expires_ms"`
	RestorationBaseline []baselineWire `json:"restoration_baseline" decode:"required"`
	Writer              place.Writer   `json:"writer,omitzero"`
	HoldMs              uint64         `json:"hold_ms,omitempty"`
}

type baselineWire struct {
	Node      string `json:"node"`
	Restoring uint64 `json:"restoring"`
}

var ErrUndecodable = errors.New("the drain token does not decode, and may be held")

type UndecodableError struct {
	Cause             error
	Version           string
	WrittenMs, FreeMs uint64
}

func (e *UndecodableError) Error() string { return ErrUndecodable.Error() + ": " + e.Cause.Error() }
func (e *UndecodableError) Unwrap() []error {
	return []error{ErrUndecodable, e.Cause}
}

type Current struct {
	Token *drain.DrainToken
	etag  string
}

func Read(ctx context.Context, b Bucket, tokens *stopwatch.Watch, nowMs, ttlMs uint64) outcome.Read[Current] {
	var current Current
	var body []byte
	switch read := b.Lookup(ctx, Key).(type) {
	case outcome.Found[[]byte]:
		body, current.etag = read.Value, read.Token
	case outcome.Absent[[]byte]:
		traceRead(ctx, current, "absent", nil)
		return outcome.Absent[Current]{}
	case outcome.Failed[[]byte]:
		traceRead(ctx, current, "error", read.Err)
		return outcome.Failed[Current]{Err: read.Err}
	}
	w, undecodable := decode.JSON[wire](body, decode.Open)
	if undecodable == nil {
		token := drain.DrainToken{Node: w.Node, ExpiresMs: judge(tokens, stopwatch.Record{Key: Key,
			Version: stopwatch.HolderVersion(w.Node, w.Writer, w.ExpiresMs), ExpiresMs: w.ExpiresMs, HoldMs: w.HoldMs}, nowMs)}
		for _, b := range w.RestorationBaseline {
			token.RestorationBaseline = append(token.RestorationBaseline, drain.RestorationBaseline(b))
		}
		current.Token = &token
		traceRead(ctx, current, "found", nil)
		return outcome.Found[Current]{Value: current, Token: current.etag}
	}
	held := &UndecodableError{Cause: undecodable, Version: current.etag}
	objects, err := b.List(ctx, prefix)
	if err != nil {
		held.Cause = fmt.Errorf("%w; its age is not known: %w", undecodable, err)
		traceRead(ctx, current, "undecodable", held)
		return outcome.Failed[Current]{Err: held}
	}
	for _, object := range objects {
		if object.Key == Key {
			held.WrittenMs = uint64(max(object.ModifiedMs, 0))
			held.FreeMs = judge(tokens, stopwatch.Record{Key: Key, Version: stopwatch.StoredVersion(current.etag),
				ExpiresMs: arith.SatAddU64(held.WrittenMs, ttlMs), HoldMs: ttlMs}, nowMs)
			if held.FreeMs <= nowMs {
				traceRead(ctx, current, "undecodable_abandoned", undecodable)
				return outcome.Found[Current]{Value: current, Token: current.etag}
			}
		}
	}
	traceRead(ctx, current, "undecodable", held)
	return outcome.Failed[Current]{Err: held}
}

func judge(watch *stopwatch.Watch, rec stopwatch.Record, nowMs uint64) uint64 {
	if watch.Written() {
		return rec.ExpiresMs
	}
	return watch.Expiry(rec, nowMs)
}

func traceRead(ctx context.Context, current Current, result string, err error) {
	if trace.Fleet.On() {
		trace.Fleet.Event(ctx, "fleet.draintoken.read", append(traceHolder(current.Token), trace.Outcome(result), trace.Err(err))...)
	}
}

func traceHolder(held *drain.DrainToken) []slog.Attr {
	if held == nil {
		return nil
	}
	return []slog.Attr{slog.String("holder", held.Node), slog.Uint64("holder_expires_ms", held.ExpiresMs),
		slog.Int("holder_baseline", len(held.RestorationBaseline))}
}

func Baseline(peers []coretypes.CapacityPeer, nowMs uint64) []drain.RestorationBaseline {
	var baseline []drain.RestorationBaseline
	for _, peer := range peers {
		if peer.ExpiresMs > nowMs {
			baseline = append(baseline, drain.RestorationBaseline{Node: peer.Node, Restoring: peer.Restoring})
		}
	}
	slices.SortStableFunc(baseline, func(a, b drain.RestorationBaseline) int { return cmp.Compare(a.Node, b.Node) })
	if trace.Fleet.On() {
		trace.Fleet.Event(context.Background(), "fleet.draintoken.baseline", slog.Uint64("now_ms", nowMs),
			slog.Int("peers", len(peers)), slog.Int("live", len(baseline)), trace.Out(baseline))
	}
	return baseline
}

type Options struct {
	Bucket    Bucket        `required:"holds the token that lets one node leave at a time"`
	Stamps    *place.Stamps `optional:"the writes name a run drawn for them"`
	Node      string
	WallMs    func() uint64 `required:"judges whether the token has run out"`
	Logger    *slog.Logger
	TTLMs     uint64
	Watch     *stopwatch.Watch `required:"judges another node's token by this node's stopwatch; stopwatch.AsWritten for the comparison with the Rust reference"`
	Stopwatch func() float64   `required:"counts the holder's renewals on the node's stopwatch, which its watchers count on (D70)"`
}

type Client struct{ o Options }

func New(o Options) *Client {
	parts.Must(o)
	if o.Stamps == nil {
		o.Stamps = place.OwnStamps()
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	if o.TTLMs == 0 {
		o.TTLMs = TTLMs
	}
	return &Client{o: o}
}

type Hold struct {
	etag      string
	expiresMs uint64
	ttlMs     uint64
	baseline  []drain.RestorationBaseline
	sent      float64
	stopwatch func() float64
}

func (c *Client) Acquire(ctx context.Context, wait time.Duration, baseline []drain.RestorationBaseline) (hold *Hold, ok bool) {
	ctx, span := trace.Fleet.Begin(ctx, "fleet.draintoken.acquire", slog.String("node", c.o.Node),
		slog.Duration("wait", wait), slog.Int("baseline", len(baseline)))
	if span.On() {
		defer func() {
			if ok {
				span.End(trace.Outcome("acquired"), slog.Uint64("expires_ms", hold.expiresMs))
			} else {
				span.End(trace.Outcome("bypassed"), trace.Err(ctx.Err()))
			}
		}()
	}
	started := time.Now()
	for {
		if hold, ok := c.claim(ctx, baseline); ok {
			c.o.Logger.InfoContext(ctx, "acquired the fleet drain token", "event", "drain_token_acquired",
				"waited_ms", time.Since(started).Milliseconds(), "expires_ms", hold.expiresMs)
			return hold, true
		}
		waited := time.Since(started)
		if waited >= wait || !sleep(ctx, min(retryDelay, wait-waited)) {
			holder := ""
			current, _, err := outcome.Get(c.read(ctx))
			switch {
			case errors.Is(err, ErrUndecodable):
				holder = "unknown: the token does not decode"
			case err == nil && current.Token != nil:
				holder = current.Token.Node
			}
			if trace.Fleet.On() {
				trace.Fleet.Event(ctx, "fleet.draintoken.acquire.bypass", slog.String("holder", holder),
					slog.Duration("waited", waited), slog.Bool("wait_over", waited >= wait), trace.Err(ctx.Err()))
			}
			c.o.Logger.WarnContext(ctx, "the drain token wait ended; handing off unserialized", "event", "drain_token_bypassed",
				"holder", holder, "waited_ms", waited.Milliseconds())
			return nil, false
		}
	}
}

func sleep(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

func (c *Client) read(ctx context.Context) outcome.Read[Current] {
	return Read(ctx, c.o.Bucket, c.o.Watch, c.o.WallMs(), c.o.TTLMs)
}

func (c *Client) claim(ctx context.Context, baseline []drain.RestorationBaseline) (*Hold, bool) {
	now, sent := c.o.WallMs(), c.o.Stopwatch()
	current, found, readErr := outcome.Get(Read(ctx, c.o.Bucket, c.o.Watch, now, c.o.TTLMs))
	if errors.Is(readErr, ErrUndecodable) {
		if trace.Fleet.On() {
			trace.Fleet.Event(ctx, "fleet.draintoken.claim", trace.Outcome("undecodable"), slog.Uint64("now_ms", now), trace.Err(readErr))
		}
		return nil, false
	}
	condition := bucket.IfAbsent()
	if found {
		condition = bucket.IfToken(current.etag)
	}
	if !drain.MayClaim(current.Token, c.o.Node, now) {
		if trace.Fleet.On() {
			trace.Fleet.Event(ctx, "fleet.draintoken.claim", append(traceHolder(current.Token), trace.Outcome("held_by_other"),
				slog.Uint64("now_ms", now))...)
		}
		return nil, false
	}
	hold := &Hold{expiresMs: arith.SatAddU64(now, c.o.TTLMs), ttlMs: c.o.TTLMs, baseline: slices.Clone(baseline), sent: sent,
		stopwatch: c.o.Stopwatch}
	result := c.put(ctx, hold.expiresMs, hold.baseline, condition)
	token, applied := outcome.Landed(result)
	hold.etag = token
	if trace.Fleet.On() {
		trace.Fleet.Event(ctx, "fleet.draintoken.claim", append(traceHolder(current.Token), trace.Outcome(outcome.WriteName(result)),
			slog.Uint64("now_ms", now), slog.Bool("found", found), slog.Uint64("expires_ms", hold.expiresMs),
			slog.Any("read_err", readErr), trace.Err(outcome.WriteErr(result)))...)
	}
	return hold, applied
}

func (c *Client) put(ctx context.Context, expiresMs uint64, baseline []drain.RestorationBaseline, condition bucket.Precondition) outcome.Write {
	w := wire{Node: c.o.Node, ExpiresMs: expiresMs, RestorationBaseline: []baselineWire{}, Writer: c.o.Stamps.Next(),
		HoldMs: c.o.TTLMs}
	for _, b := range baseline {
		w.RestorationBaseline = append(w.RestorationBaseline, baselineWire(b))
	}
	return c.o.Bucket.PutCAS(ctx, Key, records.Encode(w), condition)
}

func (h *Hold) RenewDue() bool {
	return h.stopwatch()-h.sent >= float64(h.ttlMs/2)
}

func (c *Client) Renew(ctx context.Context, hold *Hold) bool {
	expires, sent := arith.SatAddU64(c.o.WallMs(), c.o.TTLMs), c.o.Stopwatch()
	result := c.put(ctx, expires, hold.baseline, bucket.IfToken(hold.etag))
	switch result := result.(type) {
	case outcome.Applied:
		hold.etag, hold.expiresMs, hold.sent = result.Token, expires, sent
		if trace.Fleet.On() {
			trace.Fleet.Event(ctx, "fleet.draintoken.renew", trace.Outcome("renewed"), slog.Uint64("expires_ms", expires))
		}
		return true
	case outcome.Rejected:
	case outcome.NotApplied, outcome.Ambiguous:
		current, _, err := outcome.Get(c.read(ctx))
		if token := current.Token; err == nil && token != nil && token.Node == c.o.Node {
			if current.etag != hold.etag {
				hold.sent, hold.expiresMs = sent, expires
			}
			hold.etag = current.etag
			if trace.Fleet.On() {
				trace.Fleet.Event(ctx, "fleet.draintoken.renew", trace.Outcome("read_back_ours"),
					slog.String("write", outcome.WriteName(result)), slog.Uint64("judged_expires_ms", token.ExpiresMs),
					slog.Any("write_err", outcome.WriteErr(result)))
			}
			return true
		}
		if trace.Fleet.On() {
			trace.Fleet.Event(ctx, "fleet.draintoken.renew.read_back", append(traceHolder(current.Token),
				slog.String("write", outcome.WriteName(result)), trace.Err(err))...)
		}
	}
	if trace.Fleet.On() {
		trace.Fleet.Event(ctx, "fleet.draintoken.renew", trace.Outcome("lost"), slog.String("write", outcome.WriteName(result)),
			slog.Uint64("held_expires_ms", hold.expiresMs), trace.Err(outcome.WriteErr(result)))
	}
	c.o.Logger.WarnContext(ctx, "the drain token was lost; continuing unserialized", "event", "drain_token_renew_lost",
		"outcome", outcome.WriteName(result))
	return false
}

func (c *Client) Release(ctx context.Context, hold *Hold) {
	result := c.put(ctx, 0, hold.baseline, bucket.IfToken(hold.etag))
	if trace.Fleet.On() {
		trace.Fleet.Event(ctx, "fleet.draintoken.release", trace.Outcome(outcome.WriteName(result)),
			slog.Uint64("held_expires_ms", hold.expiresMs), trace.Err(outcome.WriteErr(result)))
	}
	switch result.(type) {
	case outcome.Applied:
		c.o.Logger.InfoContext(ctx, "released the fleet drain token", "event", "drain_token_released")
	case outcome.Rejected:
		c.o.Logger.DebugContext(ctx, "the drain token already has a new holder", "event", "drain_token_release_superseded")
	case outcome.NotApplied, outcome.Ambiguous:
		c.o.Logger.WarnContext(ctx, "the drain token release did not confirm; its lifetime bounds the residue",
			"event", "drain_token_release_ambiguous", logline.Error(outcome.WriteErr(result)))
	}
}
