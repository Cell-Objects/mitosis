package devcmd

import (
	"errors"
	"fmt"
	"net/netip"
	"strconv"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/cli/common"
)

const defaultPort = 9876

const helpText = `cellobjects dev — run an application with persistent local storage

USAGE:
  cellobjects dev [PROJECT ...] [--host IP] [--port PORT] [--logs] [--no-watch] [--clean]

PROJECT is a directory or a Wrangler config. It defaults to the current
directory. cellobjects stores all local state in PROJECT/.cellobjects/dev, and it keeps
that state across a restart. A configuration change does not migrate the
state, so a cell can keep a value that the new configuration rejects. Use
--clean to start from an empty local state.

With several PROJECTs they are the scripts of one application. The first is the
one that visitors reach, and it holds the local state.

A .dev.vars file beside the config supplies Worker variables in dotenv form,
as for wrangler dev. Without one, .env and then .env.local supply them, and
an entry of these files that cannot be a binding is skipped with a warning.
The entries override the vars of the config.

OPTIONS:
  --host IP              Worker listener host (default: 127.0.0.1)
  --port PORT            Worker listener port (default: 9876)
  --clean                Delete PROJECT/.cellobjects/dev before the server starts
  --logs                 Show the node warning and information logs
  --no-watch             Do not rebuild when a project file changes
  --watch-ignore PATTERN Ignore a project-relative glob; repeat as needed
  -h, --help             Show this help`

type options struct {
	projects []string
	clean    bool
	stack    stackOptions
}

type stackOptions struct {
	listener     netip.AddrPort
	logs         bool
	watch        bool
	watchIgnores []pattern
}

func parseArguments(arguments []string) (options, bool, error) {
	host := netip.AddrFrom4([4]byte{127, 0, 0, 1})
	port := uint16(defaultPort)
	parsed := options{stack: stackOptions{watch: true}}
	refused := func(format string, args ...any) (options, bool, error) {
		return options{}, false, common.Usagef(format, args...)
	}
	invalid := func(flag, value string, cause error) (options, bool, error) {
		return options{}, false, fmt.Errorf("invalid %s %s: %w", flag, common.DebugString(value), cause)
	}
	for i := 0; i < len(arguments); i++ {
		argument := arguments[i]
		switch argument {
		case "--help", "-h":
			return options{}, false, nil
		case "--clean":
			parsed.clean = true
			continue
		case "--logs":
			parsed.stack.logs = true
			continue
		case "--no-watch":
			parsed.stack.watch = false
			continue
		case "--watch-ignore", "--host", "--port":
		default:
			if strings.HasPrefix(argument, "-") {
				return refused("unknown argument for `cellobjects dev`: %s", argument)
			}
			parsed.projects = append(parsed.projects, argument)
			continue
		}
		i++
		if i == len(arguments) {
			return refused("%s requires a value", argument)
		}
		value := arguments[i]
		switch argument {
		case "--watch-ignore":
			ignored, err := newPattern(value)
			if err != nil {
				return invalid("--watch-ignore pattern", value, err)
			}
			parsed.stack.watchIgnores = append(parsed.stack.watchIgnores, ignored)
		case "--host":
			address, err := netip.ParseAddr(value)
			if err != nil || address.Zone() != "" {
				return invalid("--host value", value, errors.New("invalid IP address syntax"))
			}
			host = address
		case "--port":
			number, err := parsePort(value)
			if err != nil {
				return invalid("--port value", value, err)
			}
			if number == 0 {
				return refused("--port must be between 1 and 65535")
			}
			port = number
		}
	}
	if !parsed.stack.watch && len(parsed.stack.watchIgnores) > 0 {
		return refused("--watch-ignore cannot be used with --no-watch")
	}
	parsed.stack.listener = netip.AddrPortFrom(host, port)
	return parsed, true, nil
}

func parsePort(text string) (uint16, error) {
	if text == "" {
		return 0, errors.New("cannot parse integer from empty string")
	}
	value, err := strconv.ParseUint(strings.TrimPrefix(text, "+"), 10, 16)
	switch {
	case errors.Is(err, strconv.ErrRange):
		return 0, errors.New("number too large to fit in target type")
	case err != nil:
		return 0, errors.New("invalid digit found in string")
	}
	return uint16(value), nil
}
