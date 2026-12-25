package d1cmd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/Cell-Objects/mitosis-go/go/internal/deploy"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/operator"
)

type (
	execRequest struct {
		Exec execBody `json:"exec"`
	}
	execBody struct {
		SQL  string `json:"sql"`
		Rows bool   `json:"rows"`
	}
	queryRequest struct {
		Statements []statement `json:"statements"`
	}
	statement struct {
		SQL    string `json:"sql"`
		Params []any  `json:"params"`
	}
	migrateRequest struct {
		Migrate migrateBody `json:"migrate"`
	}
	migrateBody struct {
		Name  string `json:"name"`
		SQL   string `json:"sql"`
		Table string `json:"table"`
	}
)

type (
	execResult struct {
		Count    uint64      `json:"count"`
		Duration float64     `json:"duration"`
		Results  []resultSet `json:"results"`
	}
	resultSet struct {
		Columns []string `json:"columns"`
		Rows    [][]any  `json:"rows"`
	}
)

type database struct{ cell *operator.Reachable }

func (d database) call(ctx context.Context, request, result any) error {
	reply, err := d.cell.Call(ctx, request)
	if err != nil {
		return err
	}
	decoder := json.NewDecoder(bytes.NewReader(reply))
	decoder.UseNumber()
	if err := decoder.Decode(result); err != nil {
		return fmt.Errorf("decode the database reply: %w", err)
	}
	return nil
}

func (d database) exec(ctx context.Context, source string) (execResult, error) {
	var result execResult
	err := d.call(ctx, execRequest{Exec: execBody{SQL: source, Rows: true}}, &result)
	return result, err
}

func (d database) query(ctx context.Context, sql string) ([][]any, error) {
	var results []resultSet
	request := queryRequest{Statements: []statement{{SQL: sql, Params: []any{}}}}
	if err := d.call(ctx, request, &results); err != nil {
		return nil, err
	}
	if len(results) == 0 || results[0].Rows == nil {
		return nil, errors.New("the database reply carried no rows")
	}
	return results[0].Rows, nil
}

func (d database) pending(ctx context.Context, declaration deploy.D1Declaration) ([]migration, error) {
	migrations, err := readMigrations(declaration.MigrationsDir)
	if err != nil {
		return nil, err
	}
	table := `"` + declaration.MigrationsTable + `"`
	if _, err := d.exec(ctx, "CREATE TABLE IF NOT EXISTS "+table+" ("+
		"id INTEGER PRIMARY KEY AUTOINCREMENT, "+
		"name TEXT UNIQUE, "+
		"applied_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP);"); err != nil {
		return nil, err
	}
	rows, err := d.query(ctx, "SELECT name FROM "+table)
	if err != nil {
		return nil, err
	}
	applied := make(map[string]bool, len(rows))
	for _, row := range rows {
		if len(row) > 0 {
			if name, ok := row[0].(string); ok {
				applied[name] = true
			}
		}
	}
	return slices.DeleteFunc(migrations, func(m migration) bool { return applied[m.name] }), nil
}

func (d database) apply(ctx context.Context, m migration, table string) error {
	var ignored json.RawMessage
	request := migrateRequest{Migrate: migrateBody{Name: m.name, SQL: m.sql, Table: table}}
	if err := d.call(ctx, request, &ignored); err != nil {
		return fmt.Errorf("apply %s: %w", m.name, err)
	}
	return nil
}
