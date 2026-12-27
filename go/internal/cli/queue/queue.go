package queuecmd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/cli/common"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/operator"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/cellscope"
)

const help = `cellobjects queue — inspect and operate a deployed Queue

USAGE
  cellobjects queue info    QUEUE                  [fleet options]
  cellobjects queue peek    QUEUE [--limit N]      [fleet options]
  cellobjects queue purge   QUEUE --force          [fleet options]
  cellobjects queue pause   QUEUE                  [fleet options]
  cellobjects queue resume  QUEUE                  [fleet options]
  cellobjects queue redrive QUEUE [--limit N]      [fleet options]

QUEUE OPERATIONS
  info       report the backlog, stored rows, and delivery state
  peek       read up to 10 head messages without consuming them
  purge      delete visible and delayed messages, and mark live leases
  pause      stop new delivery while producers continue to send
  resume     restart delivery from the retained backlog
  redrive    return up to 100 dead-lettered messages to their recorded sources

` + "`peek` and `redrive`" + ` accept a limit from 1 through 100. The Queue cell checks
the limit. ` + "`peek`" + ` encodes each body as base64 and reports its content type.
` + "`redrive`" + ` skips a message with a live consumer lease and safely replays an
interrupted cross-queue move.

FLEET OPTIONS
` + common.FleetHelp + `
  --json                Print one JSON object instead of formatted JSON
  --unsafe-public-advertise  trust a node advertising a public address`

func Run(ctx context.Context, env *common.Env, args []string) error {
	command, ok, err := parse(args)
	if err != nil {
		return err
	}
	if !ok {
		_ = common.NewOutput(env, common.Text).Help(help)
		return nil
	}
	storage, err := command.fleet.Resolve(env, "cellobjects queue")
	if err != nil {
		return err
	}
	storage.UnsafePublicAdvertise = command.unsafePublicAdvertise
	queue, err := env.OpenOperator(ctx, storage,
		operator.Subject{Noun: "queue", Source: "queue", Timeout: 60 * time.Second, Writes: command.op != "info" && command.op != "peek"},
		storage.App.QueueCell(command.queue), &command.queue)
	if err != nil {
		return err
	}
	defer queue.Close()

	request := map[string]any{"op": command.op}
	if takesLimit(command.op) {
		request["limit"] = command.limit
	}
	result, err := queue.Call(ctx, request)
	if err != nil {
		return err
	}
	output := common.NewOutput(env, command.format)
	if err := output.Row(reply(result)); err != nil {
		return err
	}
	return output.Finish()
}

type reply json.RawMessage

func (r reply) JSON() any {
	decoder := json.NewDecoder(bytes.NewReader(r))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return json.RawMessage(r)
	}
	return value
}

func (r reply) Lines() []string {
	var text strings.Builder
	encoder := json.NewEncoder(&text)
	encoder.SetEscapeHTML(false)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(r.JSON()); err != nil {
		return []string{string(r)}
	}
	return strings.Split(strings.TrimSuffix(text.String(), "\n"), "\n")
}

type command struct {
	op                    string
	queue                 string
	limit                 *int64
	fleet                 common.AppFlags
	format                common.Format
	unsafePublicAdvertise bool
}

func takesLimit(op string) bool { return op == "peek" || op == "redrive" }

func parse(args []string) (command, bool, error) {
	var c command
	none := command{}
	if len(args) == 0 {
		return none, false, nil
	}
	switch args[0] {
	case "--help", "-h", "help":
		return none, false, nil
	case "info", "purge", "pause", "resume", "peek", "redrive":
		c.op = args[0]
	default:
		return none, false, common.Usagef("unknown `cellobjects queue` subcommand: %s", args[0])
	}
	if len(args) < 2 || strings.HasPrefix(args[1], "-") {
		return none, false, common.Usagef("cellobjects queue %s needs a queue name", c.op)
	}
	c.queue = args[1]
	if !cellscope.ValidCellScope(c.queue) {
		return none, false, common.Usagef("queue name %s cannot name a cell; use ASCII letters, digits, and `_ - . : $`",
			common.DebugString(c.queue))
	}

	force := false
	rest := args[2:]
	value := func(flag string) (string, error) {
		if len(rest) == 0 {
			return "", common.Usagef("%s requires a value", flag)
		}
		next := rest[0]
		rest = rest[1:]
		return next, nil
	}
	for len(rest) > 0 {
		arg := rest[0]
		rest = rest[1:]
		switch arg {
		case "--json":
			c.format = common.JSON
		case "--unsafe-public-advertise":
			c.unsafePublicAdvertise = true
		case "--force":
			force = true
		case "--limit":
			raw, err := value(arg)
			if err != nil {
				return none, false, err
			}
			limit, err := parseInt(raw)
			if err != nil {
				return none, false, fmt.Errorf("--limit takes an integer, got %s: %w", common.DebugString(raw), err)
			}
			c.limit = &limit
		case "--local", "--remote":
			return none, false, common.Usagef(
				"cellobjects queue does not take %s; a queue name addresses one queue in one fleet", arg)
		case "--help", "-h":
			return none, false, nil
		default:
			taken, err := c.fleet.Consume(arg, value)
			switch {
			case err != nil:
				return none, false, err
			case taken:
			case strings.HasPrefix(arg, "-"):
				return none, false, common.Usagef("unknown option: %s; run `cellobjects queue --help` for usage", arg)
			default:
				return none, false, common.Usagef("cellobjects queue %s takes no positional argument after the queue name: %s",
					c.op, common.DebugString(arg))
			}
		}
	}
	switch {
	case c.op != "purge" && force:
		return none, false, common.Usagef("`cellobjects queue %s` takes no --force", c.op)
	case c.op == "purge" && !force:
		return none, false, common.Usagef("cellobjects queue purge permanently removes messages; repeat with --force")
	case !takesLimit(c.op) && c.limit != nil:
		return none, false, common.Usagef("`cellobjects queue %s` takes no --limit", c.op)
	}
	return c, true, nil
}

func parseInt(text string) (int64, error) {
	number, err := strconv.ParseInt(text, 10, 64)
	switch {
	case err == nil:
		return number, nil
	case text == "":
		return 0, errors.New("cannot parse integer from empty string")
	case !errors.Is(err, strconv.ErrRange):
		return 0, errors.New("invalid digit found in string")
	case number < 0:
		return 0, errors.New("number too small to fit in target type")
	default:
		return 0, errors.New("number too large to fit in target type")
	}
}
