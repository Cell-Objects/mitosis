package cellcmd

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/cli/common"
	"github.com/Cell-Objects/mitosis-go/go/internal/explorer"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/scope"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/shown"
)

const widest = 60

func runShow(ctx context.Context, env *common.Env, args []string) error {
	options, help, err := parseShow(args)
	if err != nil {
		return refused(env, args, err)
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
	options.question.App = storage.App
	view, err := look.Look(ctx, options.question)
	if err == nil && view.State == explorer.None && storage.App != (scope.App{}) || errors.Is(err, explorer.ErrNothingDeployed) {
		if whose := common.CheckApp(ctx, store, storage.App); whose != nil {
			err = whose
		}
	}
	if err != nil {
		return failed(out, options.json, visibleError{err})
	}
	if err := out.Row(picture(view)); err != nil {
		return err
	}
	if !options.json {
		explain(ctx, env, look, options.question, view)
	}
	return out.Finish()
}

type failure struct{ error }

func (f failure) Lines() []string { return []string{f.Error()} }
func (f failure) JSON() any {
	code := explorer.CodeOf(f.error)
	if _, wrong := errors.AsType[*common.AppError](f.error); wrong {
		code = explorer.BadQuestion
	}
	return map[string]string{"code": string(code), "error": f.Error()}
}

func refused(env *common.Env, args []string, err error) error {
	_, app := errors.AsType[*common.AppError](err)
	return failed(common.NewOutput(env, common.JSON), app && slices.Contains(args, "--json"), err)
}

func failed(out *common.Output, json bool, err error) error {
	if json && out.Row(failure{err}) == nil {
		_ = out.Finish()
	}
	return err
}

func explain(ctx context.Context, env *common.Env, look *explorer.Explorer, q explorer.Question, view explorer.View) {
	if !view.Complete {
		env.Note("it is open on node %s, and its newest saves may be missing here", view.Node)
	}
	if view.State == explorer.None && q.Script == "" {
		live, found, err := outcome.Get(look.Live(ctx, q.App))
		switch {
		case err != nil:
			env.Note("whether there is a class %s could not be read: %s", q.Class, err)
		case found && live.ScriptOf[q.Class] == "":
			env.Note("the application has no class %s; it has: %s. The objects of a script that left are found with --script", q.Class, strings.Join(live.Classes(), ", "))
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

type picture explorer.View

func (p picture) JSON() any { return explorer.View(p) }

func (p picture) Lines() []string {
	title := p.Object.Class + " " + p.Object.ID
	if p.Object.Name != "" {
		title = p.Object.Name + "  (" + title + ")"
	}
	switch p.State {
	case explorer.None:
		return []string{title, "there is no such object"}
	case explorer.NotSavedYet:
		return []string{title, "it has been opened, and nothing is saved here yet"}
	case explorer.Saved:
	}
	text := []string{title, fmt.Sprintf("save %d, %s, %s", p.Save, moment(p.SavedAt), size(p.Bytes))}
	if !p.AlarmAt.IsZero() {
		text = append(text, "next alarm "+moment(p.AlarmAt))
	}
	text = append(text, "")
	if p.Rows != nil {
		return append(text, rowsText(*p.Rows)...)
	}
	var tables [][]string
	for _, t := range p.Tables {
		kind := string(t.Kind)
		if t.Kind == explorer.EntriesTable {
			kind = "key-value entries"
		}
		tables = append(tables, []string{t.Name, kind})
	}
	text = append(text, aligned([]string{"TABLE", "KIND"}, tables)...)
	if len(tables) == 0 {
		text = append(text, "(no tables)")
	}
	if p.TablesCut {
		text = append(text, "(and more)")
	}
	return text
}

func rowsText(rows explorer.Rows) (text []string) {
	if rows.SQL != "" {
		text = append(text, rows.SQL, "")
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
	text = append(text, aligned(columns, values)...)
	if len(values) == 0 {
		text = append(text, "(no rows)")
	}
	return text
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

func aligned(columns []string, rows [][]string) []string {
	header, rule, lines := common.Align(columns, rows)
	return slices.Concat([]string{header, rule}, lines)
}

func short(text string) string {
	characters := []rune(shown.Line(text))
	if len(characters) <= widest {
		return string(characters)
	}
	return string(characters[:widest-1]) + "\u2026"
}

type visibleError struct{ error }

func (e visibleError) Error() string { return shown.Line(e.error.Error()) }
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
