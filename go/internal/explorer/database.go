package explorer

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"modernc.org/sqlite"
	"modernc.org/sqlite/vfs"

	"github.com/Cell-Objects/mitosis-go/go/internal/explorer/image"
)

const largestRow = 4 << 20

const (
	limitLength   = 0
	limitAttached = 7
)

type database struct {
	conn   *sql.Conn
	pages  *image.Image
	limits Limits
	close  func()
}

func openDatabase(ctx context.Context, pages *image.Image, limits Limits) (_ *database, err error) {
	d := &database{pages: pages, limits: limits}
	name, files, err := vfs.New(pages)
	if err != nil {
		return nil, fmt.Errorf("give SQLite the pages: %w", err)
	}
	pool, err := sql.Open("sqlite", "file:"+image.Name+"?mode=ro&immutable=1&vfs="+name+
		"&_dqs=0&_defensive=1&_pragma=trusted_schema(0)&_pragma=cell_size_check(1)")
	if err != nil {
		_ = files.Close()
		return nil, fmt.Errorf("open SQLite: %w", err)
	}
	d.close = func() {
		if d.conn != nil {
			_ = d.conn.Close()
		}
		_ = pool.Close()
		_ = files.Close()
	}
	defer func() {
		if err != nil {
			err = d.why(err)
			d.close()
		}
	}()
	if d.conn, err = pool.Conn(ctx); err != nil {
		return nil, err
	}
	for id, most := range map[int]int{limitLength: largestRow, limitAttached: 0} {
		if _, err := sqlite.Limit(d.conn, id, most); err != nil {
			return nil, err
		}
	}
	return d, nil
}

func (d *database) why(err error) error {
	if cause := d.pages.Err(); cause != nil {
		return cause
	}
	return err
}

func (d *database) describe(ctx context.Context, q Question, view *View) error {
	tables, cut, err := d.tables(ctx)
	if err != nil {
		return err
	}
	has := func(name string) bool {
		return slices.ContainsFunc(tables, func(t table) bool { return t.name == name })
	}
	if has(metadataTable) {
		if view.Object.Name, err = d.objectName(ctx, view.Object.cell()); err != nil {
			return err
		}
	}
	if has(alarmTable) {
		if view.AlarmAt, err = d.alarm(ctx, view.Object.cell()); err != nil {
			return err
		}
	}
	entries := false
	if has(entriesTable) {
		if entries, err = d.hasEntries(ctx, view.Object.cell()); err != nil {
			return err
		}
	}
	view.Tables, view.TablesCut = shownTables(tables, entries, d.limits.Tables)
	view.TablesCut = view.TablesCut || cut
	if q.Table == "" {
		return nil
	}
	view.Rows, err = d.rows(ctx, view.Object.cell(), q, tables)
	return err
}

func (d *database) objectName(ctx context.Context, cell string) (string, error) {
	var name sql.NullString
	err := d.conn.QueryRowContext(ctx, `SELECT CAST(actor_name AS TEXT) FROM `+metadataTable+` WHERE scope = ?`, cell).Scan(&name)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return "", err
	}
	return cutText(name.String, d.limits.Text), nil
}

func (d *database) alarm(ctx context.Context, cell string) (time.Time, error) {
	var at sql.Null[any]
	err := d.conn.QueryRowContext(ctx, `SELECT +at_ms FROM `+alarmTable+` WHERE scope = ?`, cell).Scan(&at)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return time.Time{}, err
	}
	if ms, ok := at.V.(int64); ok && ms > 0 {
		return time.UnixMilli(ms).UTC(), nil
	}
	return time.Time{}, nil
}

func (d *database) hasEntries(ctx context.Context, cell string) (there bool, err error) {
	err = d.conn.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM `+entriesTable+` WHERE scope = ?)`, cell).Scan(&there)
	return there, err
}

func quoted(name string) string { return `"` + strings.ReplaceAll(name, `"`, `""`) + `"` }

func cutText(text string, most int) string {
	value := stored{kind: "text", size: int64(len(text)), value: []byte(text)}.shown(most, 0)
	return value.Value
}
