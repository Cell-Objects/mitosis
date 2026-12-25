package d1cmd

import (
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/cli/common"
)

type action int

const (
	execute action = iota
	migrationsList
	migrationsApply
)

type command struct {
	action      action
	database    string
	sql, file   *string
	project     *string
	fleet       common.FleetFlags
	json        bool
	allowPublic bool
}

func parse(args []string) (c command, help bool, err error) {
	next := func() (string, bool) {
		if len(args) == 0 {
			return "", false
		}
		arg := args[0]
		args = args[1:]
		return arg, true
	}
	value := func(flag string) (string, error) {
		text, ok := next()
		if !ok {
			return "", common.Usagef("%s requires a value", flag)
		}
		return text, nil
	}

	first, ok := next()
	if !ok {
		return c, true, nil
	}
	switch first {
	case "--help", "-h", "help":
		return c, true, nil
	case "execute":
		c.action = execute
	case "migrations":
		switch sub, ok := next(); {
		case sub == "apply":
			c.action = migrationsApply
		case sub == "list":
			c.action = migrationsList
		case ok && !strings.HasPrefix(sub, "-"):
			return c, false, common.Usagef("unknown `cellobjects d1 migrations` subcommand: %s", sub)
		default:
			return c, false, common.Usagef("`cellobjects d1 migrations` needs `apply` or `list`")
		}
	default:
		return c, false, common.Usagef("unknown `cellobjects d1` subcommand: %s", first)
	}
	if c.database, ok = next(); !ok || strings.HasPrefix(c.database, "-") {
		return c, false, common.Usagef("cellobjects d1 needs a database name")
	}

	for {
		arg, ok := next()
		if !ok {
			break
		}
		switch arg {
		case "--command", "--file":
			text, err := value(arg)
			if err != nil {
				return c, false, err
			}
			if arg == "--file" {
				c.file = &text
			} else {
				c.sql = &text
			}
		case "--json":
			c.json = true
		case "--unsafe-public-advertise":
			c.allowPublic = true
		case "--help", "-h":
			return c, true, nil
		default:
			consumed, err := c.fleet.Consume(arg, value)
			if err != nil {
				return c, false, err
			}
			if consumed {
				continue
			}
			if strings.HasPrefix(arg, "-") {
				return c, false, common.Usagef("unknown option: %s; run `cellobjects d1 --help` for usage", arg)
			}
			c.project = &arg
		}
	}

	if c.action == execute {
		if (c.sql != nil) == (c.file != nil) {
			return c, false, common.Usagef("cellobjects d1 execute requires exactly one of --command or --file")
		}
	} else if c.sql != nil || c.file != nil {
		return c, false, common.Usagef("`cellobjects d1 migrations` takes no --command or --file; " +
			"migrations come from the migrations directory")
	}
	return c, false, nil
}

const helpText = `cellobjects d1 — run SQL and migrations against a deployed D1 database

USAGE:
  cellobjects d1 execute DATABASE (--command SQL | --file PATH) [PROJECT] --bucket NAME
  cellobjects d1 migrations apply DATABASE [PROJECT] --bucket NAME
  cellobjects d1 migrations list  DATABASE [PROJECT] --bucket NAME

DATABASE is a ` + "`database_name` the project declares in `d1_databases`" + `. PROJECT
is the directory holding wrangler.jsonc, and defaults to the working directory.
The ` + "`database_id`" + ` is the stable database identity when the declaration has one.
Otherwise, cellobjects uses the ` + "`database_name`" + ` as the identity.

cellobjects d1 needs a running fleet. It finds a node through the bucket's node
leases and sends the SQL to that node, which forwards it to the node that owns
the database. It signs each request with the fleet's shared secret, which it
reads from the bucket, so it needs the same bucket credentials cellobjects deploy
needs.

Migration files are ` + "`NNNN_description.sql` in `migrations/`. The `sql`" + `
extension is ASCII case-insensitive. cellobjects applies the files in the order of
their numeric prefixes as wrangler applies them. ` + "`migrations_dir`" + ` on the
d1_databases entry moves the directory, and ` + "`migrations_table`" + ` renames the
bookkeeping table. cellobjects records applied migrations in that table
(` + "`d1_migrations`" + ` by default), the same table and columns
` + "`wrangler d1 migrations`" + ` uses.

` + "`execute`" + ` prints a table, and every message goes to stderr, so its stdout
carries only result rows. Pass --json for one JSON object per row.

OPTIONS:
  --command SQL       SQL to run; several statements are permitted
  --file PATH         Read the SQL from a file instead
  --json              Print one JSON object per row instead of a table
` + common.FleetHelp + `
  --unsafe-public-advertise
                      Permit a node whose advertised address is a public IP
  -h, --help          Show this help`
