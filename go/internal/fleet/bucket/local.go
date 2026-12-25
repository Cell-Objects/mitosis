package bucket

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	_ "modernc.org/sqlite"

	"github.com/Cell-Objects/mitosis-go/go/internal/alarm/fleetclock"
)

type Local struct {
	database string
	db       *sql.DB
	now      func() time.Time
}

const localSchema = `CREATE TABLE IF NOT EXISTS objects (
   key TEXT PRIMARY KEY,
   body BLOB NOT NULL,
   etag INTEGER NOT NULL,
   modified_ms INTEGER NOT NULL,
   attributes TEXT NOT NULL
 );
 CREATE TABLE IF NOT EXISTS store_sequence (
   singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
   next_etag INTEGER NOT NULL
 );
 INSERT OR IGNORE INTO store_sequence(singleton, next_etag) VALUES (1, 1);`

func OpenLocal(path string) (*Local, error) {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return nil, localError("open", "", err)
	}
	query := url.Values{}
	query.Add("_pragma", "busy_timeout(30000)")
	query.Add("_pragma", "synchronous(FULL)")
	query.Set("_txlock", "immediate")
	dsn := (&url.URL{Scheme: "file", Opaque: (&url.URL{Path: absolute}).EscapedPath(), RawQuery: query.Encode()}).String()
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, localError("open", "", err)
	}
	store := &Local{database: absolute, db: db, now: fleetclock.Now}
	if err := store.init(); err != nil {
		_ = db.Close()
		return nil, err
	}
	return store, nil
}

func (l *Local) init() error {
	ctx := context.Background()
	conn, err := l.db.Conn(ctx)
	if err != nil {
		return localError("open", "", err)
	}
	defer func() { _ = conn.Close() }()
	var mode string
	if err := conn.QueryRowContext(ctx, "PRAGMA journal_mode = WAL").Scan(&mode); err != nil {
		return localError("open", "", err)
	}
	if !strings.EqualFold(mode, "wal") {
		return localError("open", "", fmt.Errorf("the development store needs WAL journaling, and SQLite answered %q", mode))
	}
	if _, err := conn.ExecContext(ctx, localSchema); err != nil {
		return localError("open", "", err)
	}
	return nil
}

func localError(op, key string, err error) error {
	return &Error{Kind: KindOther, Op: op, Key: key, Err: err}
}

func (l *Local) Backend() Backend { return BackendLocal }

func (l *Local) Name() string { return l.database }

func (l *Local) Close() error { return l.db.Close() }

type localRow struct {
	key        string
	body       []byte
	size       int64
	etag       int64
	modifiedMs int64
	attributes string
}

func (r *localRow) meta() Meta {
	token := strconv.FormatInt(r.etag, 10)
	modified := r.modifiedMs
	if modified < 0 {
		modified = 0
	}
	return Meta{
		Key:        r.key,
		Size:       uint64(r.size),
		ETag:       token,
		Token:      token,
		ModifiedMs: modified,
	}
}

func (l *Local) read(ctx context.Context, op, key string, withBody bool) (*localRow, error) {
	column := "body"
	if !withBody {
		column = "X''"
	}
	row := &localRow{key: key}
	err := l.db.QueryRowContext(ctx,
		"SELECT "+column+", length(body), etag, modified_ms, attributes FROM objects WHERE key = ?1", key).
		Scan(&row.body, &row.size, &row.etag, &row.modifiedMs, &row.attributes)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, &Error{Kind: KindNotFound, Op: op, Key: key, Err: errAbsent}
	}
	if err != nil {
		return nil, localError(op, key, err)
	}
	return row, nil
}

func (l *Local) Head(ctx context.Context, key string) (Meta, error) {
	row, err := l.read(ctx, "head", key, false)
	if err != nil {
		return Meta{}, err
	}
	meta := row.meta()
	meta.Attributes, err = decodeAttributes(row.attributes)
	if err != nil {
		return Meta{}, localError("head", key, err)
	}
	return meta, nil
}

func (l *Local) Get(ctx context.Context, key string, opts GetOptions) (*Object, error) {
	row, err := l.read(ctx, "get", key, true)
	if err != nil {
		return nil, err
	}
	meta := row.meta()
	if err := checkConditions("get", key, meta.ETag, opts, meta.Token); err != nil {
		return nil, err
	}
	start, end, err := opts.Range.resolve(uint64(len(row.body)))
	if err != nil {
		return nil, &Error{Kind: KindOther, Status: 416, Op: "get", Key: key, Err: err}
	}
	meta.Attributes, err = decodeAttributes(row.attributes)
	if err != nil {
		return nil, localError("get", key, err)
	}
	return &Object{
		Meta:   meta,
		Offset: start,
		Length: end - start,
		Body:   io.NopCloser(bytes.NewReader(row.body[start:end])),
	}, nil
}

func (l *Local) Put(ctx context.Context, key string, body []byte, opts PutOptions) (PutResult, error) {
	attributes, err := encodeAttributes(opts.Attributes)
	if err != nil {
		return PutResult{}, localError("put", key, err)
	}
	return l.put(ctx, "put", key, body, attributes, opts.Mode, opts.Token)
}

func (l *Local) put(ctx context.Context, op, key string, body []byte, attributes string, mode PutMode, token string) (PutResult, error) {
	if body == nil {
		body = []byte{}
	}
	modifiedMs := l.now().UnixMilli()
	var etag int64
	err := l.immediate(ctx, func(tx *sql.Tx) error {
		var current int64
		exists := true
		err := tx.QueryRowContext(ctx, "SELECT etag FROM objects WHERE key = ?1", key).Scan(&current)
		if errors.Is(err, sql.ErrNoRows) {
			exists = false
		} else if err != nil {
			return localError(op, key, err)
		}
		switch mode {
		case Create:
			if exists {
				return &Error{Kind: KindAlreadyExists, Op: op, Key: key, Err: errors.New("the object already exists")}
			}
		case Update:
			if !exists || strconv.FormatInt(current, 10) != token {
				return &Error{Kind: KindPrecondition, Op: op, Key: key, Err: errors.New("the ETag does not match")}
			}
		case Overwrite:
		}
		if err := tx.QueryRowContext(ctx,
			"UPDATE store_sequence SET next_etag = next_etag + 1 WHERE singleton = 1 RETURNING next_etag - 1").
			Scan(&etag); err != nil {
			return localError(op, key, err)
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO objects(key, body, etag, modified_ms, attributes)
			 VALUES (?1, ?2, ?3, ?4, ?5)
			 ON CONFLICT(key) DO UPDATE SET
			   body = excluded.body,
			   etag = excluded.etag,
			   modified_ms = excluded.modified_ms,
			   attributes = excluded.attributes`,
			key, body, etag, modifiedMs, attributes); err != nil {
			return localError(op, key, err)
		}
		return nil
	})
	if err != nil {
		return PutResult{}, err
	}
	answer := strconv.FormatInt(etag, 10)
	return PutResult{Token: answer, ETag: answer}, nil
}

func (l *Local) immediate(ctx context.Context, body func(tx *sql.Tx) error) error {
	tx, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		return localError("begin", "", err)
	}
	if err := body(tx); err != nil {
		_ = tx.Rollback()
		return err
	}
	if err := tx.Commit(); err != nil {
		return localError("commit", "", err)
	}
	return nil
}

func (l *Local) Delete(ctx context.Context, key string) error {
	if _, err := l.db.ExecContext(ctx, "DELETE FROM objects WHERE key = ?1", key); err != nil {
		return localError("delete", key, err)
	}
	return nil
}

func (l *Local) DeleteMany(ctx context.Context, keys []string) ([]string, error) {
	return deleteEach(ctx, keys, l.Delete)
}

func (l *Local) List(ctx context.Context, opts ListOptions) (ListPage, error) {
	var rows *sql.Rows
	defer func() {
		if rows != nil {
			_ = rows.Close()
		}
	}()
	page, err := paginate(opts, func(seek string) (Meta, bool, error) {
		if rows == nil {
			var err error
			rows, err = l.db.QueryContext(ctx,
				"SELECT key, length(body), etag, modified_ms FROM objects WHERE key >= ?1 ORDER BY key", seek)
			if err != nil {
				return Meta{}, false, err
			}
		}
		if !rows.Next() {
			return Meta{}, false, rows.Err()
		}
		var row localRow
		if err := rows.Scan(&row.key, &row.size, &row.etag, &row.modifiedMs); err != nil {
			return Meta{}, false, err
		}
		return row.meta(), true, nil
	})
	if err != nil {
		return ListPage{}, localError("list", opts.Prefix, err)
	}
	return page, nil
}

func (l *Local) Copy(ctx context.Context, from, to string, opts CopyOptions) error {
	source, err := l.read(ctx, "copy", from, true)
	if err != nil {
		return err
	}
	mode := Overwrite
	if opts.IfNotExists {
		mode = Create
	}
	_, err = l.put(ctx, "copy", to, source.body, source.attributes, mode, "")
	return err
}

func (l *Local) BeginMultipart(_ context.Context, key string, attributes Attributes) (Multipart, error) {
	encoded, err := encodeAttributes(attributes)
	if err != nil {
		return nil, localError("multipart", key, err)
	}
	return &bufferedMultipart{
		complete: func(ctx context.Context, body []byte) (PutResult, error) {
			return l.put(ctx, "multipart", key, body, encoded, Overwrite, "")
		},
	}, nil
}

type storedAttribute struct {
	Kind  string  `json:"kind"`
	Name  *string `json:"name"`
	Value string  `json:"value"`
}

var storedHeaders = []struct {
	kind   string
	header Headers
}{
	{"content-disposition", HeaderContentDisposition},
	{"content-encoding", HeaderContentEncoding},
	{"content-language", HeaderContentLanguage},
	{"content-type", HeaderContentType},
	{"cache-control", HeaderCacheControl},
}

func encodeAttributes(a Attributes) (string, error) {
	stored := []storedAttribute{}
	for _, header := range storedHeaders {
		if value, present := a.Header(header.header); present {
			stored = append(stored, storedAttribute{Kind: header.kind, Value: value})
		}
	}
	for _, entry := range a.Metadata {
		name := entry.Name
		stored = append(stored, storedAttribute{Kind: "metadata", Name: &name, Value: entry.Value})
	}
	var out bytes.Buffer
	encoder := json.NewEncoder(&out)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(stored); err != nil {
		return "", err
	}
	return strings.TrimSuffix(out.String(), "\n"), nil
}

func decodeAttributes(encoded string) (Attributes, error) {
	var stored []storedAttribute
	if err := json.Unmarshal([]byte(encoded), &stored); err != nil {
		return Attributes{}, err
	}
	var a Attributes
entries:
	for _, entry := range stored {
		for _, header := range storedHeaders {
			if entry.Kind == header.kind {
				a.SetHeader(header.header, entry.Value)
				continue entries
			}
		}
		switch entry.Kind {
		case "storage-class":
		case "metadata":
			name := ""
			if entry.Name != nil {
				name = *entry.Name
			}
			a.Metadata = append(a.Metadata, MetadataEntry{Name: name, Value: entry.Value})
		default:
			return Attributes{}, fmt.Errorf("unknown stored attribute %q", entry.Kind)
		}
	}
	return a, nil
}
