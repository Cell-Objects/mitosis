package common

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
	"unicode"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/shown"
)

type Resume struct {
	After *string
	Token *string
}

func (r Resume) Boundary() (string, bool) {
	if r.Token != nil || r.After == nil {
		return "", false
	}
	return *r.After, true
}

type Page[R Resumable] struct {
	Rows []R
	Next *string
}

const (
	DefaultLimit = 1_000
	MaxPage      = 1_000

	progressEvery = 100_000
)

type Bounds struct {
	Limit int
	After *string
	All   bool
}

func (b *Bounds) Consume(arg string, value func(flag string) (string, error)) (bool, error) {
	switch arg {
	case "--limit":
		raw, err := value(arg)
		if err != nil {
			return false, err
		}
		limit, problem := parseUint(raw, math.MaxUint64)
		if problem != "" || limit == 0 {
			return false, fmt.Errorf("--limit takes a positive whole number, not %s", DebugString(raw))
		}
		b.Limit = int(min(limit, math.MaxInt))
	case "--after":
		raw, err := value(arg)
		if err != nil {
			return false, err
		}
		b.After = &raw
	case "--all":
		b.All = true
	default:
		return false, nil
	}
	return true, nil
}

func (b Bounds) Validate() error {
	if b.All && b.Limit != 0 {
		return errors.New("--all and --limit contradict each other; pass one of them")
	}
	return nil
}

func (b Bounds) limit() int {
	if b.Limit == 0 {
		return DefaultLimit
	}
	return b.Limit
}

func (b Bounds) want(printed int) int {
	if b.All || printed >= b.limit() {
		return MaxPage
	}
	return min(b.limit()-printed, MaxPage-1) + 1
}

type Listed struct {
	Printed   int
	Requests  int
	More      bool
	Resume    *string
	Abandoned bool
}

func List[R Resumable](ctx context.Context, out *Output, b Bounds, fetch func(ctx context.Context, limit int, after Resume) (Page[R], error)) (Listed, error) {
	var listed Listed
	after := b.After
	resume := Resume{After: after}
	reported := 0
walk:
	for {
		page, err := fetch(ctx, b.want(listed.Printed), resume)
		if err != nil {
			return Listed{}, err
		}
		listed.Requests++
		for _, row := range page.Rows {
			if !b.All && listed.Printed >= b.limit() {
				listed.More = true
				break walk
			}
			if err := out.Row(row); err != nil {
				return Listed{}, err
			}
			if out.Closed() {
				break walk
			}
			after = new(row.Cursor())
			listed.Printed++
		}
		if b.All && listed.Printed >= reported+progressEvery {
			reported = listed.Printed - listed.Printed%progressEvery
			out.env.Note("listed %d…", reported)
		}
		if page.Next == nil {
			break
		}
		resume = Resume{Token: page.Next}
	}
	if listed.More {
		listed.Resume = after
	}
	listed.Abandoned = out.Closed()
	return listed, nil
}

func (l Listed) Report(env *Env, noun, resumeFlag string) {
	if l.Abandoned || !l.More || l.Resume == nil {
		return
	}
	if strings.Contains(*l.Resume, "\x00") {
		env.Note("%d %s%s shown; more exist. The last one has a NUL character, which no command can be given, so %s cannot continue here: raise --limit or pass --all",
			l.Printed, noun, plural(l.Printed), resumeFlag)
		return
	}
	env.Note("%d %s%s shown; more exist. Continue with %s %s",
		l.Printed, noun, plural(l.Printed), resumeFlag, pasted(*l.Resume))
	if env.StderrIsTerminal {
		env.Note("Pass --all to list every %s.", noun)
	}
}

func pasted(cursor string) Clean {
	bare := func(r rune) bool {
		return unicode.IsLetter(r) || unicode.IsDigit(r) || strings.ContainsRune("_./:@%+=,-", r)
	}
	if cursor != "" && strings.TrimFunc(cursor, bare) == "" && cursor[0] != '-' && cursor[0] != '=' {
		return Clean(cursor)
	}
	return Clean("$'" + shown.Line(strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(cursor)) + "'")
}

func (l Listed) ReportAll(env *Env, noun string, elapsed time.Duration) {
	if l.Abandoned {
		return
	}
	took := fmt.Sprintf("%.1fs", elapsed.Seconds())
	if elapsed < time.Second {
		took = fmt.Sprintf("%dms", elapsed.Milliseconds())
	}
	env.Note("%d %s%s in %s (%d list request%s)",
		l.Printed, noun, plural(l.Printed), took, l.Requests, plural(l.Requests))
}

func plural(count int) string {
	if count == 1 {
		return ""
	}
	return "s"
}
