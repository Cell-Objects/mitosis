package cellcmd

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/Cell-Objects/mitosis-go/go/internal/cli/common"
	"github.com/Cell-Objects/mitosis-go/go/internal/explorer"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

const widest = 60

func runShow(ctx context.Context, env *common.Env, args []string) error {
	options, help, err := parseShow(args)
	if err != nil {
		return err
	}
	if help {
		return common.NewOutput(env, common.Text).Help(showHelp)
	}
	storage, err := options.fleet.Resolve(env, "cellobjects cell show")
	if err != nil {
		return err
	}
	store, err := env.OpenBucket(ctx, storage)
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()

	look := explorer.New(replicaStore(store), store.Prefix())
	out := common.NewOutput(env, options.format())
	view, err := look.Look(ctx, options.question)
	if err != nil {
		return failed(out, options.json, visibleError{err})
	}
	if err := out.Row(shown(view)); err != nil {
		return err
	}
	if !options.json {
		explain(ctx, env, look, options.question, view)
	}
	return out.Finish()
}

type failure struct{ error }

func (f failure) Text() string { return f.Error() }
func (f failure) JSON() any {
	return map[string]string{"code": string(explorer.CodeOf(f.error)), "error": f.Error()}
}

func failed(out *common.Output, json bool, err error) error {
	if json && out.Row(failure{err}) == nil {
		_ = out.Finish()
	}
	return err
}

func explain(ctx context.Context, env *common.Env, look *explorer.Explorer, q explorer.Question, view explorer.View) {
	if !view.Complete {
		env.Note("it is open on node %s, and its newest saves may be missing here", visible(view.Node))
	}
	if view.State == explorer.None && q.Script == "" {
		live, found, err := outcome.Get(look.Live(ctx, q.App))
		switch {
		case err != nil:
			env.Note("whether there is a class %s could not be read: %s", q.Class, visible(err.Error()))
		case found && !slices.Contains(live.Classes, q.Class):
			env.Note("the live version of %s has no class %s; it has: %s", live.Script, q.Class, strings.Join(live.Classes, ", "))
		}
	}
	if view.Rows == nil {
		return
	}
	if view.Rows.Next != "" {
		env.Note("there are more rows; to go on: --after %s", view.Rows.Next)
	}
	if view.Rows.Cut {
		env.Note("there are more rows, and this table's key does not let us go on")
	}
}

type shown explorer.View

func (s shown) JSON() any { return explorer.View(s) }

func (s shown) Text() string {
	var b strings.Builder
	title := s.Object.Class + " " + s.Object.ID
	if s.Object.Name != "" {
		title = visible(s.Object.Name) + "  (" + title + ")"
	}
	b.WriteString(title + "\n")
	switch s.State {
	case explorer.None:
		b.WriteString("there is no such object")
		return b.String()
	case explorer.NotSavedYet:
		b.WriteString("it has been opened, and nothing is saved here yet")
		return b.String()
	case explorer.Saved:
	}
	fmt.Fprintf(&b, "save %d, %s, %s\n", s.Save, moment(s.SavedAt), size(s.Bytes))
	if !s.AlarmAt.IsZero() {
		fmt.Fprintf(&b, "next alarm %s\n", moment(s.AlarmAt))
	}
	b.WriteString("\n")
	if s.Rows != nil {
		b.WriteString(rowsText(*s.Rows))
		return b.String()
	}
	var tables [][]string
	for _, t := range s.Tables {
		kind := string(t.Kind)
		if t.Kind == explorer.EntriesTable {
			kind = "key-value entries"
		}
		tables = append(tables, []string{visible(t.Name), kind})
	}
	b.WriteString(aligned([]string{"TABLE", "KIND"}, tables))
	if len(tables) == 0 {
		b.WriteString("\n(no tables)")
	}
	if s.TablesCut {
		b.WriteString("\n(and more)")
	}
	return b.String()
}

func rowsText(rows explorer.Rows) string {
	var b strings.Builder
	if rows.SQL != "" {
		b.WriteString(visible(rows.SQL) + "\n\n")
	}
	columns := make([]string, len(rows.Columns))
	for i, c := range rows.Columns {
		columns[i] = short(c.Name)
	}
	values := make([][]string, len(rows.Values))
	for i, row := range rows.Values {
		for _, v := range row {
			values[i] = append(values[i], valueText(v))
		}
	}
	b.WriteString(aligned(columns, values))
	if len(values) == 0 {
		b.WriteString("\n(no rows)")
	}
	return b.String()
}

func valueText(v *explorer.Value) string {
	switch {
	case v == nil:
		return "NULL"
	case v.Type == explorer.Blob && v.Cut:
		return "x'" + short(v.Value) + "' (" + size(v.Bytes) + ")"
	case v.Type == explorer.Blob:
		return "x'" + short(v.Value) + "'"
	case v.Cut:
		return short(v.Value) + " (" + size(v.Bytes) + ")"
	}
	return short(v.Value)
}

func aligned(columns []string, rows [][]string) string {
	header, rule, lines := common.Align(columns, rows)
	return strings.Join(slices.Concat([]string{header, rule}, lines), "\n")
}

func visible(text string) string {
	var b strings.Builder
	for _, c := range text {
		if unicode.IsPrint(c) {
			b.WriteRune(c)
		} else {
			quoted := strconv.QuoteRune(c)
			b.WriteString(quoted[1 : len(quoted)-1])
		}
	}
	return b.String()
}

func short(text string) string {
	characters := []rune(visible(text))
	if len(characters) <= widest {
		return string(characters)
	}
	return string(characters[:widest-1]) + "\u2026"
}

type visibleError struct{ error }

func (e visibleError) Error() string { return visible(e.error.Error()) }
func (e visibleError) Unwrap() error { return e.error }

func moment(t time.Time) string { return t.Format("2006-01-02 15:04:05 UTC") }

func size(bytes int64) string {
	switch {
	case bytes < 10<<10:
		return strconv.FormatInt(bytes, 10) + " bytes"
	case bytes < 1<<20:
		return strconv.FormatInt(bytes>>10, 10) + " KB"
	}
	return strconv.FormatFloat(float64(bytes)/(1<<20), 'f', 1, 64) + " MB"
}
