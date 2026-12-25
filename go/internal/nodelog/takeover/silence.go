package takeover

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

const (
	silenceAsk  = 3 * time.Second
	silenceGap  = 5 * time.Second
	silenceAsks = 5
	watchTurn   = 30 * time.Second
	quietFor    = 30 * time.Second
)

func watchLimit(grace time.Duration) time.Duration {
	return 2 * max(grace+askLimit+silenceAsk, silenceAsks*(askLimit+silenceAsk))
}

type silence struct {
	watched time.Duration
	ended   time.Duration
	asks    int
}

func (s silence) lasted(grace time.Duration) bool {
	return s.asks >= silenceAsks && s.watched >= grace
}

func aboutMember(session, member string) string { return session + " " + member + " " }

func (r *Recoverer) unanswered(session, member, addr string, asked, ended time.Duration) silence {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.silences == nil {
		r.silences, r.quiet = map[string]silence{}, map[string]time.Duration{}
	}
	r.quiet[member+" "+addr] = ended
	about := aboutMember(session, member) + addr
	s, running := r.silences[about]
	took := ended - asked
	switch {
	case took > askLimit+silenceGap:
		s = silence{}
	case !running || asked-s.ended > silenceGap:
		s = silence{watched: took}
	default:
		s.watched += ended - s.ended
	}
	s.ended, s.asks = ended, s.asks+1
	r.silences[about] = s
	return s
}

func (r *Recoverer) isQuiet(member, addr string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	at, known := r.quiet[member+" "+addr]
	return known && r.Clock.Now()-at < quietFor
}

func (r *Recoverer) answered(session, member, addr string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.quiet, member+" "+addr)
	r.forget(aboutMember(session, member))
}

func (r *Recoverer) newSilences(session string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.forget(session + " ")
}

func (r *Recoverer) forget(prefix string) {
	for about := range r.silences {
		if strings.HasPrefix(about, prefix) {
			delete(r.silences, about)
		}
	}
}

type silentMember struct {
	name, addr string
	place      place.ID
	leaseOldMs uint64
	silence    silence
	notAsked   error
}

func (m silentMember) gone(grace time.Duration, now uint64) bool {
	return m.silence.lasted(grace) && m.leaseOldMs < now
}

type refusal struct {
	text   string
	silent []silentMember
	others int
	grace  time.Duration
	why    map[string]string
}

func (e *refusal) Error() string {
	text := e.text
	for _, member := range slices.Sorted(maps.Keys(e.why)) {
		text += "; " + member + ": " + e.why[member]
	}
	return text
}

func (e *refusal) worthWatching() bool { return len(e.silent) > 0 && e.others == 0 }

func (r *Recoverer) watch(ctx context.Context, held *claim, refused *refusal, until time.Duration) error {
	for _, member := range refused.silent {
		if r.due("silent " + aboutMember(held.dead, member.name)) {
			r.Log.Warn("a log member does not answer a recovery that needs it; it is asked until it answers or counts as gone, "+
				"and the acknowledged writes only it held are then given up", "member", member.name, "dead", held.dead,
				"silent_ms", member.silence.watched.Milliseconds(), "gone_after_ms", refused.grace.Milliseconds())
		}
	}
	_, err := during(ctx, held, func(ctx context.Context) (struct{}, error) {
		watching, stop := context.WithCancel(ctx)
		defer stop()
		var mu sync.Mutex
		over := func() bool {
			now := r.Clock.WallMs()
			return r.Clock.Now() >= until ||
				!slices.ContainsFunc(refused.silent, func(m silentMember) bool { return !m.gone(refused.grace, now) })
		}
		var asking sync.WaitGroup
		for i, member := range refused.silent {
			asking.Go(func() {
				for sleep(watching, r.Clock, silenceAsk) == nil {
					read := r.relocate(watching, &member, refused.grace)
					there := member.notAsked == nil && r.askAt(watching, held.dead, &member, read)
					mu.Lock()
					refused.silent[i] = member
					ends := there || member.notAsked != nil || over()
					mu.Unlock()
					if ends {
						stop()
					}
				}
			})
		}
		asking.Wait()
		return struct{}{}, ctx.Err()
	})
	return err
}

func (r *Recoverer) ask(ctx context.Context, session string, member *silentMember) (there bool) {
	asked := r.Clock.Now()
	member.notAsked = nil
	there, err := r.Followers.Ask(ctx, member.target())
	outcome := "answered"
	switch {
	case there:
		r.answered(session, member.name, member.addr)
		member.silence = silence{}
	case ctx.Err() != nil:
		outcome = "left"
	case errors.Is(err, errNotAsked):
		outcome, member.notAsked = "not_asked", err
	default:
		outcome = "silent"
		member.silence = r.unanswered(session, member.name, member.addr, asked, r.Clock.Now())
	}
	decided(ctx, "nodelog.takeover.member.asked", "a question that reads no file", trace.Outcome(outcome), slog.String("dead", session),
		trace.Peer(member.name), slog.String("addr", member.addr), slog.String("place", placeText(member.place)),
		slog.Int64("silent_ms", member.silence.watched.Milliseconds()),
		slog.Int("asks", member.silence.asks), trace.Err(err))
	return there
}

func (r *Recoverer) lastWord(ctx context.Context, held *claim, gone []silentMember) (string, error) {
	if len(gone) == 0 {
		return "", nil
	}
	said := make([]string, len(gone))
	var asking sync.WaitGroup
	var open atomic.Int64
	open.Store(int64(len(gone)))
	for i, member := range gone {
		asking.Go(func() {
			if r.relocate(ctx, &member, 0); member.notAsked != nil || member.addr == "" {
				open.Add(-1)
				if member.notAsked != nil {
					said[i] = member.name + ": " + member.notAsked.Error()
				}
				return
			}
			for first := true; ; first = false {
				asked := r.Clock.Now()
				there, err := r.Followers.Ask(ctx, member.target())
				if first {
					open.Add(-1)
				}
				switch {
				case there:
					r.answered(held.dead, member.name, member.addr)
					said[i] = member.name + " answered at the last moment"
					return
				case errors.Is(err, errNotAsked):
					said[i] = member.name + ": " + err.Error()
					return
				}
				const quick = time.Second
				if open.Load() == 0 || r.Clock.Now()-asked > quick || sleep(ctx, r.Clock, quick) != nil {
					return
				}
			}
		})
	}
	asking.Wait()
	said = slices.DeleteFunc(said, func(one string) bool { return one == "" })
	decided(ctx, "nodelog.takeover.member.last_word", "before a loss is declared", slog.String("dead", held.dead),
		slog.Int("asked", len(gone)), slog.Any("said", said))
	return strings.Join(said, "; "), ctx.Err()
}
