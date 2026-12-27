package explorer

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"modernc.org/sqlite"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/decode"
)

type Order string

const (
	Newest Order = "newest"
	ByKey  Order = "key"
)

type Rows struct {
	Table   string     `json:"table"`
	Order   Order      `json:"order"`
	SQL     string     `json:"sql,omitempty"`
	Columns []Column   `json:"columns"`
	Values  [][]*Value `json:"values"`
	Next    string     `json:"next,omitempty"`
	Cut     bool       `json:"cut,omitempty"`
}

type Column struct {
	Name      string `json:"name"`
	Type      string `json:"type,omitempty"`
	Key       bool   `json:"key,omitempty"`
	Generated bool   `json:"generated,omitempty"`
}

type mark struct {
	Table string    `json:"t"`
	Key   []keyPart `json:"k"`
}

type keyPart struct {
	Kind  string `json:"t"`
	Value []byte `json:"v"`
}

type sortKey struct {
	expression string
	descending bool
}

type listing struct {
	columns []Column
	names   []string
	from    string
	where   string
	args    []any
	sorted  Order
	order   []sortKey
	entries bool
}

func (d *database) rows(ctx context.Context, cell string, q Question, tables []table) (*Rows, error) {
	at := slices.IndexFunc(tables, func(t table) bool { return t.name == q.Table })
	if at < 0 || hidden[q.Table] {
		return nil, ErrNoTable
	}
	t := tables[at]
	if t.kind == "view" {
		return nil, ErrView
	}
	answer := &Rows{Table: t.name}
	var page listing
	var err error
	if t.name == entriesTable {
		page = entries(cell)
	} else if page, answer.SQL, err = d.plain(ctx, t); err != nil {
		return nil, d.cannot(t, err)
	}
	after, err := readMark(q, page.order)
	if err != nil {
		return nil, err
	}
	answer.Columns, answer.Order = page.columns, page.sorted
	if err := d.page(ctx, page, after, answer); err != nil {
		return nil, d.cannot(t, err)
	}
	return answer, nil
}

func (d *database) cannot(t table, err error) error {
	const logic, tooBig = 1, 18
	refused := (*sqlite.Error)(nil)
	if d.pages.Err() == nil && errors.As(err, &refused) && (refused.Code() == logic || refused.Code() == tooBig) {
		return &CannotShowError{t.name, err}
	}
	return err
}

func entries(cell string) listing {
	return listing{
		columns: []Column{{Name: "key", Type: "TEXT", Key: true}, {Name: "value"}},
		names:   []string{"k", "v"}, from: entriesTable, where: "scope = ?", args: []any{cell},
		sorted: ByKey, order: []sortKey{{expression: "k"}}, entries: true,
	}
}

func (d *database) plain(ctx context.Context, t table) (page listing, made string, err error) {
	page = listing{from: quoted(t.name), sorted: ByKey}
	if err := d.conn.QueryRowContext(ctx, `SELECT CAST(ifnull(sql, '') AS TEXT) FROM sqlite_schema WHERE type = 'table' AND name = ?`, t.name).Scan(&made); err != nil {
		return listing{}, "", err
	}
	made = cutText(made, d.limits.Schema)
	taken := map[string]bool{}
	err = d.pragma(ctx, "table_xinfo", t.name, func(scan func(...any) error) error {
		var name, declared string
		var key, special int
		var skip any
		if err := scan(&skip, &name, &declared, &skip, &skip, &key, &special); err != nil {
			return err
		}
		taken[strings.ToLower(name)] = true
		const inside, virtual, kept = 1, 2, 3
		if special != inside && len(page.columns) < d.limits.Columns {
			page.names = append(page.names, quoted(name))
			page.columns = append(page.columns, Column{
				Name: cutText(name, d.limits.Name), Type: cutText(declared, d.limits.Name), Key: key > 0, Generated: special == virtual || special == kept,
			})
		}
		return nil
	})
	if err != nil {
		return listing{}, "", err
	}
	if t.noRowid {
		page.order, err = d.primaryKey(ctx, t)
		return page, made, err
	}
	for _, name := range []string{"rowid", "_rowid_", "oid"} {
		if !taken[name] {
			page.sorted, page.order = Newest, []sortKey{{expression: name, descending: true}}
			break
		}
	}
	return page, made, nil
}

func (d *database) primaryKey(ctx context.Context, t table) (key []sortKey, err error) {
	var index, name, origin, collation string
	var skip any
	err = d.pragma(ctx, "index_list", t.name, func(scan func(...any) error) error {
		err := scan(&skip, &name, &skip, &origin, &skip)
		if origin == "pk" {
			index = name
		}
		return err
	})
	if err != nil || index == "" {
		return nil, err
	}
	err = d.pragma(ctx, "index_xinfo", index, func(scan func(...any) error) error {
		var descending, ordered bool
		var column sql.NullString
		if err := scan(&skip, &skip, &column, &descending, &collation, &ordered); err != nil {
			return err
		}
		if ordered {
			key = append(key, sortKey{quoted(column.String) + " COLLATE " + quoted(collation), descending})
		}
		return nil
	})
	if slices.ContainsFunc(key, func(o sortKey) bool { return o.descending != key[0].descending }) {
		return nil, err
	}
	return key, err
}

func (d *database) pragma(ctx context.Context, question, of string, row func(scan func(...any) error) error) error {
	if of != "" {
		question += "(" + quoted(of) + ")"
	}
	return d.each(ctx, "PRAGMA main."+question, nil, row)
}

func (d *database) each(ctx context.Context, query string, args []any, row func(scan func(...any) error) error) error {
	rows, err := d.conn.QueryContext(ctx, query, args...)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		if err := row(rows.Scan); err != nil {
			return err
		}
	}
	return rows.Err()
}

func (l listing) query(after []any, limits Limits) (text string, args []any) {
	var b strings.Builder
	b.WriteString("SELECT ")
	for _, o := range l.order {
		b.WriteString("+" + o.expression + ", ")
	}
	for i, name := range l.names {
		if i > 0 {
			b.WriteString(", ")
		}
		fmt.Fprintf(&b, "typeof(%[1]s), octet_length(%[1]s), CASE WHEN typeof(%[1]s) NOT IN ('text', 'blob') THEN +%[1]s WHEN octet_length(%[1]s) <= %[2]d THEN %[3]s END",
			name, limits.Read, l.first(name, limits))
	}
	b.WriteString(" FROM " + l.from)
	args = slices.Clone(l.args)
	conditions := []string{}
	if l.where != "" {
		conditions = append(conditions, l.where)
	}
	if len(after) > 0 {
		columns, places, than := make([]string, len(l.order)), make([]string, len(l.order)), ">"
		for i, o := range l.order {
			columns[i], places[i] = o.expression, "?"
		}
		if l.order[0].descending {
			than = "<"
		}
		conditions = append(conditions, "("+strings.Join(columns, ", ")+") "+than+" ("+strings.Join(places, ", ")+")")
		args = append(args, after...)
	}
	if len(conditions) > 0 {
		b.WriteString(" WHERE " + strings.Join(conditions, " AND "))
	}
	for i, o := range l.order {
		b.WriteString([]string{" ORDER BY ", ", "}[min(i, 1)] + o.expression)
		if o.descending {
			b.WriteString(" DESC")
		}
	}
	b.WriteString(" LIMIT " + strconv.Itoa(limits.Rows+1))
	return b.String(), args
}

func (l listing) first(name string, limits Limits) string {
	if l.entries {
		return "CAST(" + name + " AS BLOB)"
	}
	return fmt.Sprintf("substr(CAST(%s AS BLOB), 1, %d)", name, max(limits.Text, limits.Blob)+1)
}

func (d *database) page(ctx context.Context, l listing, after []any, answer *Rows) error {
	text, args := l.query(after, d.limits)
	most := min(d.limits.Text, d.limits.Answer/(6*max(len(l.columns), 1)))
	size, last := 0, []any(nil)
	began := time.Now()
	fetched := d.pages.Fetched()
	answer.Values = [][]*Value{}
	errFull := errors.New("full")
	err := d.each(ctx, text, args, func(scan func(...any) error) error {
		enough := d.pages.Fetched()-fetched > d.limits.Fetch || time.Since(began) > d.limits.Time/2
		if len(answer.Values) == d.limits.Rows || enough && len(answer.Values) > 0 {
			return errFull
		}
		key, values := make([]any, len(l.order)), make([]stored, len(l.columns))
		into := make([]any, 0, len(key)+3*len(values))
		for i := range key {
			into = append(into, &key[i])
		}
		lengths := make([]sql.NullInt64, len(values))
		for i := range values {
			into = append(into, &values[i].kind, &lengths[i], &values[i].value)
		}
		if err := scan(into...); err != nil {
			return err
		}
		row := make([]*Value, len(values))
		for i, value := range values {
			value.size = lengths[i].Int64
			if l.entries && i == 1 {
				row[i] = value.entry(most, d.limits.Blob)
			} else {
				row[i] = value.shown(most, d.limits.Blob)
			}
		}
		body, err := json.Marshal(row)
		if err != nil {
			return err
		}
		if size += len(body); size > d.limits.Answer && len(answer.Values) > 0 {
			return errFull
		}
		answer.Values, last = append(answer.Values, row), key
		return nil
	})
	if !errors.Is(err, errFull) {
		return err
	}
	answer.Next = writeMark(answer.Table, last, d.limits.Next)
	answer.Cut = answer.Next == ""
	return nil
}

func writeMark(name string, key []any, most int) string {
	if len(key) == 0 {
		return ""
	}
	m := mark{Table: name, Key: make([]keyPart, len(key))}
	for i, value := range key {
		switch value := value.(type) {
		case int64:
			m.Key[i] = keyPart{string(Integer), strconv.AppendInt(nil, value, 10)}
		case float64:
			m.Key[i] = keyPart{string(Real), strconv.AppendFloat(nil, value, 'g', -1, 64)}
		case string:
			m.Key[i] = keyPart{string(Text), []byte(value)}
		case []byte:
			m.Key[i] = keyPart{string(Blob), value}
		default:
			return ""
		}
	}
	body, err := json.Marshal(m)
	if err != nil || base64.RawURLEncoding.EncodedLen(len(body)) > most {
		return ""
	}
	return base64.RawURLEncoding.EncodeToString(body)
}

func readMark(q Question, key []sortKey) ([]any, error) {
	if q.After == "" {
		return nil, nil
	}
	body, err := base64.RawURLEncoding.DecodeString(q.After)
	if err != nil {
		return nil, ErrAfter
	}
	m, err := decode.JSON[mark](body, decode.Closed)
	if err != nil || m.Table != q.Table || len(m.Key) != len(key) {
		return nil, ErrAfter
	}
	after := make([]any, len(m.Key))
	for i, part := range m.Key {
		switch Kind(part.Kind) {
		case Integer:
			after[i], err = strconv.ParseInt(string(part.Value), 10, 64)
		case Real:
			after[i], err = strconv.ParseFloat(string(part.Value), 64)
		case Text:
			after[i] = string(part.Value)
		case Blob:
			after[i] = part.Value
		case JS:
			err = ErrAfter
		default:
			err = ErrAfter
		}
		if err != nil {
			return nil, ErrAfter
		}
	}
	return after, nil
}
