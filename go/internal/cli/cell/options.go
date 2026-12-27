package cellcmd

import (
	"context"
	"strconv"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/cli/common"
	"github.com/Cell-Objects/mitosis-go/go/internal/explorer"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/scope"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/cellscope"
)

type listOptions struct {
	fleet  common.AppFlags
	bounds common.Bounds
	class  *string
	json   bool
}

func (o listOptions) prefix() string {
	if o.class != nil {
		return "cells/" + *o.class + ":"
	}
	return "cells/"
}

func (o listOptions) checkApp(ctx context.Context, store *bucket.Store) error {
	if o.fleet.App == (scope.App{}) {
		return nil
	}
	return common.CheckApp(ctx, store, o.fleet.App)
}

func (o listOptions) format() common.Format {
	if o.json {
		return common.JSON
	}
	return common.Text
}

func valueOf(args *[]string) func(flag string) (string, error) {
	return func(flag string) (string, error) {
		if len(*args) == 0 {
			return "", common.Usagef("%s requires a value", flag)
		}
		value := (*args)[0]
		*args = (*args)[1:]
		return value, nil
	}
}

func parseListing(args []string, command string) (options listOptions, help bool, err error) {
	value := valueOf(&args)
	for len(args) > 0 {
		arg := args[0]
		args = args[1:]
		switch arg {
		case "-h", "--help":
			return listOptions{}, true, nil
		case "--json":
			options.json = true
			continue
		}
		if ok, err := options.fleet.Consume(arg, value); ok || err != nil {
			if err != nil {
				return listOptions{}, false, err
			}
			continue
		}
		if ok, err := options.bounds.Consume(arg, value); ok || err != nil {
			if err != nil {
				return listOptions{}, false, err
			}
			continue
		}
		if strings.HasPrefix(arg, "-") {
			return listOptions{}, false, common.Usagef(
				"unknown cell %s option: %s; run `cellobjects cell %s --help` for usage", command, arg, command)
		}
		if options.class != nil {
			return listOptions{}, false, common.Usagef(
				"cellobjects cell %s takes one class, and already has %s", command, common.DebugString(*options.class))
		}
		options.class = &arg
	}
	if err := options.bounds.Validate(); err != nil {
		return listOptions{}, false, err
	}
	if class := options.class; class != nil && !cellscope.ValidClass(*class) {
		return listOptions{}, false, common.Usagef(
			"a cell class must use ASCII letters, digits, and `_ - . $`, not %s", common.DebugString(*class))
	}
	if after := options.bounds.After; after != nil && !cellscope.ValidCellScope(*after) {
		return listOptions{}, false, common.Usagef(
			"--after takes a cell scope this command printed, not %s", common.DebugString(*after))
	}
	return options, false, nil
}

type gcOptions struct{ list listOptions }

func parseGC(args []string) (options gcOptions, help bool, err error) {
	dryRun := false
	var rest []string
	for len(args) > 0 {
		arg := args[0]
		args = args[1:]
		switch arg {
		case "-h", "--help":
			return gcOptions{}, true, nil
		case "--dry-run":
			dryRun = true
		default:
			rest = append(rest, arg)
		}
	}
	if !dryRun {
		return gcOptions{}, false, common.Usagef("cellobjects cell gc deletes nothing itself; pass --dry-run to report " +
			"what the owners will delete when the cells are open the next time")
	}
	options.list, help, err = parseListing(rest, "gc")
	if help || err != nil {
		return gcOptions{}, help, err
	}
	return options, false, nil
}

type showOptions struct {
	fleet    common.AppFlags
	question explorer.Question
	json     bool
}

type classesOptions struct {
	fleet common.AppFlags
	json  bool
}

func (o showOptions) format() common.Format    { return listOptions{json: o.json}.format() }
func (o classesOptions) format() common.Format { return listOptions{json: o.json}.format() }

func parseShow(args []string) (options showOptions, help bool, err error) {
	q := &options.question
	texts := map[string]*string{"--table": &q.Table, "--after": &q.After, "--script": &q.Script}
	words, help, err := parseWords(args, "show", &options.fleet, &options.json, texts)
	switch {
	case help || err != nil:
		return showOptions{}, help, err
	case len(words) != 2:
		return showOptions{}, false, common.Usagef("cellobjects cell show takes a class and the name or id of an object; run `cellobjects cell show --help` for usage")
	}
	q.Class, q.Object = words[0], words[1]
	return options, false, nil
}

func parseClasses(args []string) (options classesOptions, help bool, err error) {
	words, help, err := parseWords(args, "classes", &options.fleet, &options.json, nil)
	switch {
	case help || err != nil:
		return classesOptions{}, help, err
	case len(words) > 0:
		return classesOptions{}, false, common.Usagef("cellobjects cell classes takes no %s", common.DebugString(words[0]))
	}
	return options, false, nil
}

func parseWords(args []string, command string, fleet *common.AppFlags, json *bool, texts map[string]*string) (words []string, help bool, err error) {
	value := valueOf(&args)
	for len(args) > 0 {
		arg := args[0]
		args = args[1:]
		switch into := texts[arg]; {
		case arg == "--":
			return append(words, args...), false, nil
		case arg == "-h" || arg == "--help":
			return nil, true, nil
		case arg == "--json":
			*json = true
			continue
		case into != nil:
			text, err := value(arg)
			if err == nil && text == "" {
				err = common.Usagef("%s requires a value", arg)
			}
			if err != nil {
				return nil, false, err
			}
			*into = text
			continue
		}
		if ok, err := fleet.Consume(arg, value); err != nil {
			return nil, false, err
		} else if ok {
			continue
		}
		if strings.HasPrefix(arg, "-") {
			return nil, false, common.Usagef("unknown cell %s option: %s; run `cellobjects cell %s --help` for usage", command, arg, command)
		}
		words = append(words, arg)
	}
	return words, false, nil
}

var listHelp = `List the Durable Object instances in the fleet bucket.

USAGE:
  cellobjects cell list [CLASS] --bucket [s3://|gs://|az://]NAME[/PREFIX] [OPTIONS]

` + "Run `cellobjects cell show --help` to look into one of them, and\n`cellobjects cell gc --help` for the report of superseded epochs." + `

The listing is bounded by default, because a fleet can hold far more cells
than an operator wants to read and each request returns at most ` + strconv.Itoa(common.MaxPage) + `
children. A bounded answer reports on stderr that more cells exist.

It has the cells of every application, and behind each cell of a shared node
the application that it belongs to. With --app it has only that one's.

OPTIONS:
` + common.FleetHelp + `
` + common.ListingHelp + `
  -h, --help          Show this help

Output is in the store's key order, which is what makes --after resume
exactly where the previous answer stopped.`

var fsckHelp = `Prove that cells are whole, from what is in the bucket alone.

USAGE:
  cellobjects cell fsck [CLASS] --bucket [s3://|gs://|az://]NAME[/PREFIX] [OPTIONS]

For each cell it reads every package of its database, and checks that none is
missing or damaged, that each goes on from the one before it, and that all
pages together have the sum of the last save. It reads and writes nothing.

OPTIONS:
` + common.FleetHelp + `
` + common.ListingHelp + `
  -h, --help          Show this help`

var gcHelp = `Report the packages in the bucket that no cell needs any more.

USAGE:
  cellobjects cell gc --dry-run [CLASS] --bucket [s3://|gs://|az://]NAME[/PREFIX] [OPTIONS]

For each cell, the report reads which packages make up its database, the way
an opening does, and prints the epochs that hold others. This command reads
the bucket and writes nothing.

The owner of a cell deletes them itself while the cell is open, as soon as it
has put one package in the place of several; merged packages and whole copies
stay for 7 days after that (go/internal/history/DESIGN.md).

OPTIONS:
  --dry-run           Required; report without deleting
` + common.FleetHelp + `
` + common.ListingHelp + `
  -h, --help          Show this help`

var showHelp = `Show what one Durable Object has saved: its tables, and the rows of one.

USAGE:
  cellobjects cell show CLASS NAME|ID [--table TABLE] --bucket [s3://|gs://|az://]NAME[/PREFIX] [OPTIONS]

It reads the saves in the bucket. The object is not opened, does not wake up,
and does not notice; its node may even be off. Nothing can be changed.

In a fleet of several nodes the newest saves of an object that is open reach
its place in the bucket later. The answer says so when that can be the case.

OPTIONS:
  --table TABLE       Show 50 rows of this table: the newest first, or by key
                      for the key-value entries and a table WITHOUT ROWID
  --after MARK        Go on where an earlier answer stopped
  --script NAME       The script whose class it is; the live version's unless set
` + common.FleetHelp + `
  --json              Print one JSON object, with longer values than the text has
  -h, --help          Show this help

Put -- before a CLASS and NAME that begin with a dash. Characters that a
terminal would obey, such as line feeds and color codes, are shown as \n, \x1b.`

var classesHelp = `List the Durable Object classes of the live version.

USAGE:
  cellobjects cell classes --bucket [s3://|gs://|az://]NAME[/PREFIX] [OPTIONS]

OPTIONS:
` + common.FleetHelp + `
  --json              Print one JSON object for each class
  -h, --help          Show this help`
