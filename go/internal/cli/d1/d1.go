package d1cmd

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/cli/common"
	"github.com/Cell-Objects/mitosis-go/go/internal/deploy"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/fleetjson"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/operator"
)

func Run(ctx context.Context, env *common.Env, args []string) error {
	c, help, err := parse(args)
	if err != nil {
		return err
	}
	if help {
		_ = common.NewOutput(env, common.Text).Help(helpText)
		return nil
	}
	declarations, err := deploy.ReadD1Project(c.project)
	if err != nil {
		return err
	}
	declaration, err := declared(declarations, c.database)
	if err != nil {
		return err
	}
	storage, err := c.fleet.Resolve(env, "cellobjects d1")
	if err != nil {
		return err
	}
	storage.UnsafePublicAdvertise = c.allowPublic
	subject := operator.Subject{Noun: "database", Source: "d1", Timeout: 120 * time.Second, Writes: c.action != migrationsList}
	cell, err := env.OpenOperator(ctx, storage, subject,
		storage.App.D1Cell(declaration.DatabaseIdentity), nil)
	if err != nil {
		return err
	}
	defer cell.Close()
	db := database{cell: cell}

	format := common.Text
	if c.json {
		format = common.JSON
	}
	out := common.NewOutput(env, format)
	defer func() { _ = out.Finish() }()
	switch c.action {
	case execute:
		err = runSQL(ctx, env, out, db, c)
	case migrationsList:
		err = listMigrations(ctx, env, out, db, declaration)
	case migrationsApply:
		err = applyMigrations(ctx, env, db, declaration)
	}
	return cmp.Or(err, out.Finish())
}

func declared(declarations []deploy.D1Declaration, name string) (deploy.D1Declaration, error) {
	names := make([]string, len(declarations))
	for i, declaration := range declarations {
		if declaration.DatabaseName == name {
			return declaration, nil
		}
		names[i] = common.DebugString(declaration.DatabaseName)
	}
	return deploy.D1Declaration{}, fmt.Errorf("the project declares no D1 database named %s; it declares %s",
		common.DebugString(name), cmp.Or(strings.Join(names, ", "), "none"))
}

func runSQL(ctx context.Context, env *common.Env, out *common.Output, db database, c command) error {
	source := ""
	if c.sql != nil {
		source = *c.sql
	}
	if c.file != nil {
		var err error
		if source, err = readText(*c.file); err != nil {
			return err
		}
	}
	result, err := db.exec(ctx, source)
	if err != nil {
		return err
	}
	for i, set := range result.Results {
		if err := printSet(out, set, i == 0); err != nil {
			return err
		}
	}
	env.Note("Executed %d statement(s) in %s", result.Count, took(result.Duration))
	return nil
}

func printSet(out *common.Output, set resultSet, first bool) error {
	cells := make([][]string, len(set.Rows))
	for i, values := range set.Rows {
		cells[i] = make([]string, len(values))
		for j, value := range values {
			text, err := cell(value)
			if err != nil {
				return err
			}
			cells[i][j] = text
		}
	}
	header, rule, lines := common.Align(set.Columns, cells)
	heading := []string{"", header, rule}
	if first {
		heading = heading[1:]
	}
	for _, line := range heading {
		if err := out.Header(line); err != nil {
			return err
		}
	}
	for i, values := range set.Rows {
		if err := out.Row(row{columns: set.Columns, values: values, text: lines[i]}); err != nil {
			return err
		}
	}
	return nil
}

func cell(value any) (string, error) {
	switch value := value.(type) {
	case nil:
		return "", nil
	case string:
		return value, nil
	default:
		text, err := fleetjson.Marshal(value)
		return string(text), err
	}
}

func took(milliseconds float64) string {
	if milliseconds < 1000 {
		return fmt.Sprintf("%dms", uint64(max(math.Round(milliseconds), 0)))
	}
	return fmt.Sprintf("%.2f sec", milliseconds/1000)
}

func listMigrations(ctx context.Context, env *common.Env, out *common.Output, db database, declaration deploy.D1Declaration) error {
	pending, err := db.pending(ctx, declaration)
	if err != nil {
		return err
	}
	if len(pending) == 0 {
		env.Note("No migrations to apply.")
		return nil
	}
	env.Note("Migrations to be applied:")
	for _, m := range pending {
		if err := out.Row(pendingRow(m.name)); err != nil {
			return err
		}
	}
	return nil
}

func applyMigrations(ctx context.Context, env *common.Env, db database, declaration deploy.D1Declaration) error {
	pending, err := db.pending(ctx, declaration)
	if err != nil {
		return err
	}
	if len(pending) == 0 {
		env.Note("No migrations to apply.")
		return nil
	}
	for _, m := range pending {
		if err := db.apply(ctx, m, declaration.MigrationsTable); err != nil {
			return err
		}
		env.Note("Applied %s", m.name)
	}
	return nil
}

type row struct {
	columns []string
	values  []any
	text    string
}

func (r row) Lines() []string { return []string{r.text} }

func (r row) JSON() any {
	object := make(map[string]any, len(r.columns))
	for i, column := range r.columns[:min(len(r.columns), len(r.values))] {
		object[column] = r.values[i]
	}
	return object
}

type pendingRow string

func (p pendingRow) Lines() []string { return []string{string(p)} }

func (p pendingRow) JSON() any { return map[string]string{"migration": string(p)} }
