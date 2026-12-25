package kvcmd

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/cli/common"
)

type verb string

const (
	verbGet        verb = "get"
	verbPut        verb = "put"
	verbDelete     verb = "delete"
	verbList       verb = "list"
	verbInfo       verb = "info"
	verbBulkGet    verb = "bulk-get"
	verbBulkPut    verb = "bulk-put"
	verbBulkDelete verb = "bulk-delete"
)

type command struct {
	verb          verb
	namespace     string
	keys          []string
	value         *string
	file          *string
	expirationTTL *int64
	expiration    *int64
	metadata      *string
	prefix        string
	bounds        common.Bounds
	json          bool
	fleet         common.FleetFlags
	unsafePublic  bool
}

func parse(args []string) (c command, help bool, err error) {
	if len(args) == 0 {
		return c, true, nil
	}
	next := func() (string, bool) {
		if len(args) == 0 {
			return "", false
		}
		arg := args[0]
		args = args[1:]
		return arg, true
	}
	first, _ := next()
	switch first {
	case "--help", "-h", "help":
		return c, true, nil
	case "get", "put", "delete", "list", "info":
		c.verb = verb(first)
	case "bulk":
		switch second, ok := next(); {
		case second == "get" || second == "put" || second == "delete":
			c.verb = verb("bulk-" + second)
		case !ok || strings.HasPrefix(second, "-"):
			return c, false, common.Usagef("`cellobjects kv bulk` needs `get`, `put`, or `delete`")
		default:
			return c, false, common.Usagef("unknown `cellobjects kv bulk` subcommand: %s", second)
		}
	default:
		return c, false, common.Usagef("unknown `cellobjects kv` subcommand: %s", first)
	}
	namespace, ok := next()
	if !ok || strings.HasPrefix(namespace, "-") {
		return c, false, common.Usagef("cellobjects kv needs a namespace id")
	}
	c.namespace = namespace

	value := func(flag string) (string, error) {
		text, ok := next()
		if !ok {
			return "", common.Usagef("%s requires a value", flag)
		}
		return text, nil
	}
	var positional []string
	for len(args) > 0 {
		arg, _ := next()
		switch arg {
		case "--path":
			c.file, err = flagText(value, "--path")
		case "--ttl", "--expiration-ttl":
			c.expirationTTL, err = number(value, "--ttl")
		case "--expiration":
			c.expiration, err = number(value, "--expiration")
		case "--metadata":
			c.metadata, err = flagText(value, "--metadata")
		case "--prefix":
			c.prefix, err = value("--prefix")
		case "--json":
			c.json = true
		case "--unsafe-public-advertise":
			c.unsafePublic = true
		case "--local", "--remote", "--preview":
			return c, false, common.Usagef("cellobjects kv does not take %s: cellobjects runs neither a local "+
				"miniflare store nor a Cloudflare account, and it has no preview namespace. "+
				"A namespace id addresses one namespace in one fleet.", arg)
		case "--help", "-h":
			return c, true, nil
		default:
			var taken bool
			taken, err = c.fleet.Consume(arg, value)
			if err == nil && !taken {
				taken, err = c.bounds.Consume(arg, value)
			}
			switch {
			case err != nil || taken:
			case strings.HasPrefix(arg, "-"):
				return c, false, common.Usagef("unknown option: %s; run `cellobjects kv --help` for usage", arg)
			default:
				positional = append(positional, arg)
			}
		}
		if err != nil {
			return c, false, err
		}
	}
	if err := c.assign(positional); err != nil {
		return c, false, err
	}
	return c, false, c.bounds.Validate()
}

func (c *command) assign(positional []string) error {
	refuse := func(flag string, set bool) error {
		if set {
			return common.Usagef("`cellobjects kv %s` takes no %s", c.verb, flag)
		}
		return nil
	}
	switch c.verb {
	case verbGet:
		if err := refuse("--path", c.file != nil); err != nil {
			return err
		}
		if err := refuse("--ttl", c.expirationTTL != nil); err != nil {
			return err
		}
		if err := refuse("--metadata", c.metadata != nil); err != nil {
			return err
		}
		if len(positional) != 1 {
			return common.Usagef("cellobjects kv get needs exactly one key")
		}
		c.keys = positional
	case verbPut:
		if len(positional) == 0 {
			return common.Usagef("cellobjects kv put needs a key")
		}
		if inline := len(positional) > 1; inline == (c.file != nil) {
			return common.Usagef("cellobjects kv put requires exactly one of a value or --path")
		}
		if len(positional) > 2 {
			return common.Usagef("cellobjects kv put takes one key and at most one value")
		}
		c.keys = positional[:1]
		if len(positional) == 2 {
			c.value = &positional[1]
		}
	case verbDelete:
		if err := refuse("--path", c.file != nil); err != nil {
			return err
		}
		if len(positional) == 0 {
			return common.Usagef("cellobjects kv delete needs at least one key")
		}
		c.keys = positional
	case verbList:
		if err := refuse("--path", c.file != nil); err != nil {
			return err
		}
		if len(positional) != 0 {
			return common.Usagef("cellobjects kv list takes no positional arguments; use --prefix")
		}
	case verbInfo:
		if len(positional) != 0 {
			return common.Usagef("cellobjects kv info takes no positional arguments")
		}
	case verbBulkGet, verbBulkPut, verbBulkDelete:
		if c.file == nil && len(positional) > 0 {
			c.file = &positional[0]
		}
		if c.file == nil && c.verb != verbBulkGet {
			return common.Usagef("cellobjects kv %s needs a file", c.verb)
		}
	}
	return nil
}

func flagText(value func(string) (string, error), flag string) (*string, error) {
	raw, err := value(flag)
	if err != nil {
		return nil, err
	}
	return &raw, nil
}

func text(flag *string) string {
	if flag == nil {
		return ""
	}
	return *flag
}

func number(value func(string) (string, error), flag string) (*int64, error) {
	raw, err := value(flag)
	if err != nil {
		return nil, err
	}
	parsed, err := strconv.ParseInt(raw, 10, 64)
	if err == nil {
		return &parsed, nil
	}
	problem := "invalid digit found in string"
	switch {
	case raw == "":
		problem = "cannot parse integer from empty string"
	case errors.Is(err, strconv.ErrRange) && parsed < 0:
		problem = "number too small to fit in target type"
	case errors.Is(err, strconv.ErrRange):
		problem = "number too large to fit in target type"
	}
	return nil, fmt.Errorf("%s takes a number, got %s: %w", flag, common.DebugString(raw), errors.New(problem))
}

const help = `cellobjects kv — read and write a deployed KV namespace

USAGE
  cellobjects kv get    <namespace-id> <key>          [fleet options]
  cellobjects kv put    <namespace-id> <key> <value>  [put options] [fleet options]
  cellobjects kv delete <namespace-id> <key>...       [fleet options]
  cellobjects kv list   <namespace-id>                [--prefix P] [listing options]
  cellobjects kv info   <namespace-id>                [fleet options]
  cellobjects kv bulk get    <namespace-id> [FILE]    [fleet options]
  cellobjects kv bulk put    <namespace-id> FILE      [fleet options]
  cellobjects kv bulk delete <namespace-id> FILE      [fleet options]

The namespace id is the ` + "`id`" + ` from the project's ` + "`kv_namespaces`" + ` entry,
verbatim. ` + "`get`" + ` writes the value to stdout as bytes, so a value stored as
bytes comes back byte for byte.

PUT OPTIONS
  --path FILE           read the value from a file instead of the command line
  --ttl SECONDS         expire this many seconds from now (at least 60)
  --expiration SECONDS  expire at this absolute unix time
  --metadata JSON       store metadata beside the value (at most 1024 bytes)

LISTING OPTIONS (list)
  --prefix P          list only the keys under this prefix
` + common.ListingHelp + `

FLEET OPTIONS
` + common.FleetHelp + `
  --unsafe-public-advertise
                      Trust a node advertising a public address

BULK
  The file format is Wrangler's, so ` + "`wrangler kv bulk get`" + ` writes a file this
  command reads: an array of {key, value, expiration?, expiration_ttl?,
  metadata?, base64?}. ` + "`bulk get`" + ` writes that shape, to FILE or to stdout, so
  an export here imports there too. ` + "`bulk delete`" + ` takes an array of key names.

  A bulk import is chunked beneath the binding's 100-key ceiling rather than
  refused at it, because that ceiling belongs to ` + "`env.KV`" + ` and not to a
  migration.

` + "`info`" + ` reports live keys, their bytes, and stored rows. Stored above live is
the expired population the sweeper has not reclaimed yet; those keys are
already invisible to a read.`
