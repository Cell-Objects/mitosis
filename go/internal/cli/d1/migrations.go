package d1cmd

import (
	"cmp"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/Cell-Objects/mitosis-go/go/internal/cli/common"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/oserror"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

type migration struct {
	number uint64
	name   string
	sql    string
}

func readMigrations(directory string) ([]migration, error) {
	entries, found, err := outcome.Get(outcome.File(os.ReadDir(directory)))
	if err != nil {
		return nil, readError(directory, err)
	}
	if !found {
		return nil, fmt.Errorf("no migrations directory at %s; create it, or set `migrations_dir` on the d1_databases entry", directory)
	}
	var migrations []migration
	for _, entry := range entries {
		path := strings.TrimSuffix(directory, "/") + "/" + entry.Name()
		info, err := os.Stat(path)
		if err != nil {
			return nil, readError(path, err)
		}
		if info.IsDir() {
			nested, err := os.ReadDir(path)
			if err != nil {
				return nil, readError(path, err)
			}
			if slices.ContainsFunc(nested, func(entry fs.DirEntry) bool { return hasSQLExtension(entry.Name()) }) {
				return nil, fmt.Errorf("%s holds .sql files, and cellobjects reads migrations from a flat "+
					"directory only; move them into %s itself", path, directory)
			}
			continue
		}
		if !hasSQLExtension(entry.Name()) {
			continue
		}
		if !utf8.ValidString(entry.Name()) {
			return nil, fmt.Errorf("migration %s has a non-UTF-8 name", strings.ToValidUTF8(path, "�"))
		}
		sql, err := readText(path)
		if err != nil {
			return nil, err
		}
		migrations = append(migrations, migration{number: 0, name: entry.Name(), sql: sql})
	}
	for i := range migrations {
		if migrations[i].number, err = migrationNumber(migrations[i].name); err != nil {
			return nil, err
		}
	}
	slices.SortFunc(migrations, func(a, b migration) int {
		return cmp.Or(cmp.Compare(a.number, b.number), cmp.Compare(a.name, b.name))
	})
	return migrations, nil
}

func migrationNumber(name string) (uint64, error) {
	digits := name[:len(name)-len(strings.TrimLeft(name, "0123456789"))]
	if digits == "" {
		return 0, fmt.Errorf("migration %s has no numeric prefix; wrangler names migrations "+
			"NNNN_description.sql, and the prefix is the application order", common.DebugString(name))
	}
	number, err := strconv.ParseUint(digits, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("migration %s has a numeric prefix that does not fit in an "+
			"unsigned 64-bit number; use a shorter prefix", common.DebugString(name))
	}
	return number, nil
}

func hasSQLExtension(name string) bool {
	extension := filepath.Ext(name)
	return extension != name && arith.ASCIIEqualFold(extension, ".sql")
}

func readText(path string) (string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", readError(path, err)
	}
	if !utf8.Valid(data) {
		return "", readError(path, errors.New("stream did not contain valid UTF-8"))
	}
	return string(data), nil
}

func readError(path string, err error) error {
	return fmt.Errorf("read %s: %w", path, oserror.Rust(err))
}
