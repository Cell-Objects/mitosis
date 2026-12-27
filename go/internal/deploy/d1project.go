package deploy

import (
	"errors"
	"fmt"
	"path/filepath"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/protocol"
)

type D1Declaration struct {
	DatabaseName     string
	DatabaseIdentity string
	MigrationsDir    string
	MigrationsTable  string
}

func (d D1Declaration) sameMigrations(other D1Declaration) bool {
	return d.MigrationsTable == other.MigrationsTable &&
		filepath.Clean(d.MigrationsDir) == filepath.Clean(other.MigrationsDir)
}

func ReadD1Project(given *string) ([]D1Declaration, error) {
	path, err := ResolveConfig(given)
	if err != nil {
		return nil, err
	}
	root := parentPath(path)
	object, err := readConfig(path)
	if err != nil {
		return nil, err
	}
	if _, ok := textMember(object, "name"); !ok {
		return nil, fmt.Errorf("%s has no `name`", path)
	}
	var unique []D1Declaration
	var declared []D1Declaration
	entries, _ := object["d1_databases"].([]any)
	for _, entry := range entries {
		name, ok := textMember(entry, "database_name")
		if !ok {
			continue
		}
		declaration, err := readD1Declaration(entry, name, root)
		if err != nil {
			return nil, err
		}
		declared = append(declared, declaration)
	}
	for _, declaration := range declared {
		repeated, err := checkD1Aliases(unique, declaration)
		if err != nil {
			return nil, err
		}
		if !repeated {
			unique = append(unique, declaration)
		}
	}
	return unique, nil
}

func readD1Declaration(entry any, name, root string) (D1Declaration, error) {
	refused := func(format string, args ...any) (D1Declaration, error) {
		return D1Declaration{}, fmt.Errorf("d1 database %s %s", quoted(name), fmt.Sprintf(format, args...))
	}
	if _, found := member(entry, "migrations_pattern"); found {
		return D1Declaration{}, errors.New("d1 database " + quoted(name) + " sets `migrations_pattern`, which cellobjects " +
			"does not support; cellobjects reads `*.sql` from `migrations_dir`")
	}
	table := "d1_migrations"
	if value, found := member(entry, "migrations_table"); found {
		text, ok := value.(string)
		if !ok {
			return refused("has a non-string `migrations_table`")
		}
		table = text
	}
	if !isIdentifier(table) {
		return refused("has a `migrations_table` that is not a plain identifier: %s", quoted(table))
	}
	var id option.Opt[string]
	if value, found := member(entry, "database_id"); found {
		text, _ := value.(string)
		if text == "" {
			return refused("has an invalid `database_id`")
		}
		id = option.Some(text)
	}
	directory := "migrations"
	if value, found := member(entry, "migrations_dir"); found {
		text, ok := value.(string)
		if !ok {
			return refused("has a non-string `migrations_dir`")
		}
		relative, err := projectRelativePath(text, "migrations_dir")
		if err != nil {
			return D1Declaration{}, err
		}
		directory = relative
	}
	return D1Declaration{
		DatabaseName:     name,
		DatabaseIdentity: protocol.D1Identity(name, id),
		MigrationsDir:    joinPath(root, directory),
		MigrationsTable:  table,
	}, nil
}

func checkD1Aliases(unique []D1Declaration, declaration D1Declaration) (repeated bool, err error) {
	for _, previous := range unique {
		if previous.DatabaseName != declaration.DatabaseName {
			continue
		}
		if previous.DatabaseIdentity != declaration.DatabaseIdentity || !previous.sameMigrations(declaration) {
			return false, fmt.Errorf("d1 database %s has ambiguous aliases with different database_id, "+
				"migrations_dir, or migrations_table values", quoted(declaration.DatabaseName))
		}
		return true, nil
	}
	for _, previous := range unique {
		if previous.DatabaseIdentity != declaration.DatabaseIdentity {
			continue
		}
		if !previous.sameMigrations(declaration) {
			return false, fmt.Errorf("d1 database identity %s has ambiguous aliases %s and %s with "+
				"different migrations_dir or migrations_table values",
				quoted(declaration.DatabaseIdentity), quoted(previous.DatabaseName), quoted(declaration.DatabaseName))
		}
		break
	}
	return false, nil
}
