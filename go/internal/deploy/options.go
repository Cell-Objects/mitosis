package deploy

import (
	"errors"
	"fmt"
	"strings"
	"unicode"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/scope"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

type Options struct {
	Config      option.Opt[string]
	Bucket      option.Opt[string]
	Endpoint    option.Opt[string]
	Region      option.Opt[string]
	DryRun      bool
	JSON        bool
	Place       Place
	Vars        VarOverrides
	LocalImages bool
}

const helpText = `cellobjects deploy — build a Worker with esbuild and write it to the fleet bucket

USAGE:
  cellobjects deploy [PROJECT] --bucket [s3://|gs://|az://]NAME[/PREFIX] [OPTIONS]

PROJECT is a directory or a Wrangler config; it defaults to the working
directory, where cellobjects looks for wrangler.jsonc or wrangler.json.

OPTIONS:
  --config PATH          Same as passing PROJECT positionally
  --bucket [s3://|gs://|az://]NAME[/PREFIX]
                         Fleet bucket and prefix; defaults to CELLOBJECTS_BUCKET.
                         gs:// selects a Google Cloud Storage bucket, az://
                         an Azure Blob Storage container with its account in
                         AZURE_STORAGE_ACCOUNT_NAME; cellobjects then rejects
                         --endpoint and ignores --region
  --endpoint URL         S3-compatible endpoint; defaults to S3_ENDPOINT
  --region REGION        Storage region; defaults to AWS_REGION
  --app APP              An application of a shared node (--dedicated-apps), such
                         as shop, or anna.shop for a customer's. --bucket names
                         the fleet, not the folder of the application
  --primary              Make this script the one visitors reach. The script
                         that was it stays in the application
  --rename NAME          This script had the name NAME until now. It keeps its
                         objects, workflows and schedules
  --replace NAME         Put this script in the place of the script NAME, which
                         leaves the application. What NAME stored stays in the
                         bucket, and this script starts without it
  --dry-run              Bundle and print the version without writing
  --json                 Print the deployment as one JSON object
  -h, --help             Show this help

Credentials come from the standard AWS credential chain, from Google
Application Default Credentials for a gs:// bucket, or from an Azure storage
account key, managed identity, or workload identity for an az:// bucket.

Worker projects are bundled with the esbuild built into cellobjects; set
CELLOBJECTS_ESBUILD to run another one. Static assets, service bindings, and
string vars are supported. Routes are not; use Wrangler for route
configuration.

An application is one script or several. The first one deployed to a bucket is
its primary script, the one visitors reach. Another one is added beside it, and
the primary stays, unless --primary or --replace says otherwise. cellobjects
delete NAME takes a script out. The first name of a renamed script is never
given to another one.

A running node polls the deployment pointer and adopts the new version in
place; nothing restarts.
The config ` + "`name`" + ` uses lowercase ASCII letters, digits, and internal hyphens. It is at most %d bytes.`

func HelpText() string { return fmt.Sprintf(helpText, maxScriptNameBytes) }

func ParseArguments(arguments []string) (Options, bool, error) {
	var options Options
	var app, rename, replace option.Opt[string]
	refused := func(err error) (Options, bool, error) { return Options{}, false, err }
	for i := 0; i < len(arguments); i++ {
		argument := arguments[i]
		var into *option.Opt[string]
		switch argument {
		case "--help", "-h":
			return Options{}, false, nil
		case "--dry-run":
			options.DryRun = true
			continue
		case "--json":
			options.JSON = true
			continue
		case "--primary":
			options.Place.Primary = true
			continue
		case "--app":
			into = &app
		case "--rename":
			into = &rename
		case "--replace":
			into = &replace
		case "--config":
			into = &options.Config
		case "--bucket":
			into = &options.Bucket
		case "--endpoint":
			into = &options.Endpoint
		case "--region":
			into = &options.Region
		default:
			if strings.HasPrefix(argument, "-") {
				return refused(errors.New("unknown argument for `cellobjects deploy`: " + argument))
			}
			if options.Config.IsSome() {
				return refused(errors.New("`cellobjects deploy` takes one project path, and already has one: " + argument))
			}
			options.Config = option.Some(argument)
			continue
		}
		i++
		if i == len(arguments) {
			return refused(errors.New(argument + " requires a value"))
		}
		*into = option.Some(arguments[i])
	}
	if app.IsSome() {
		var err error
		if options.Place.App, err = scope.AppOf(app.Value); err != nil {
			return refused(err)
		}
	}
	options.Place.Rename, options.Place.Replace = rename.Value, replace.Value
	switch {
	case rename.IsSome() && rename.Value == "":
		return refused(errors.New("--rename needs the name that the script had until now"))
	case rename.IsSome() && (replace.IsSome() || options.Place.Primary):
		return refused(errors.New("--rename goes neither with --replace nor with --primary: the script keeps the place it has"))
	case replace.IsSome() && replace.Value == "":
		return refused(errors.New("--replace needs the name of the script to replace"))
	case replace.IsSome() && options.Place.Primary:
		return refused(errors.New("--primary and --replace do not go together: " +
			"--replace gives this script the place of the other one, and with it the primary's when that was the primary"))
	}
	return options, true, nil
}

type VarSource uint8

const (
	VarsNone VarSource = iota
	VarsDevVars
	VarsDotEnv
)

type VarOverrides struct {
	Source  VarSource
	Entries map[string]string
}

func ReadDevVars(config string) (VarOverrides, error) {
	directory := parentPath(config)
	contents, found, err := outcome.Get(readOptional(joinPath(directory, ".dev.vars")))
	if err != nil {
		return VarOverrides{}, err
	}
	if found {
		return VarOverrides{Source: VarsDevVars, Entries: parseDotenv(contents)}, nil
	}
	entries := map[string]string{}
	for _, name := range []string{".env", ".env.local"} {
		contents, _, err := outcome.Get(readOptional(joinPath(directory, name)))
		if err != nil {
			return VarOverrides{}, err
		}
		for name, value := range parseDotenv(contents) {
			entries[name] = value
		}
	}
	return VarOverrides{Source: VarsDotEnv, Entries: entries}, nil
}

func parseDotenv(contents string) map[string]string {
	vars := map[string]string{}
	lines := textLines(contents)
	for len(lines) > 0 {
		line := strings.TrimSpace(lines[0])
		lines = lines[1:]
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if rest, found := strings.CutPrefix(line, "export "); found {
			line = strings.TrimLeftFunc(rest, unicode.IsSpace)
		}
		name, value, found := strings.Cut(line, "=")
		name, value = strings.TrimSpace(name), strings.TrimSpace(value)
		if !found || name == "" {
			continue
		}
		if joined, used := quotedLines(value, lines); used > 0 {
			value, lines = joined, lines[used:]
		} else if len(value) >= 2 && isQuote(value[0]) && value[len(value)-1] == value[0] {
			value = value[1 : len(value)-1]
		}
		vars[name] = value
	}
	return vars
}

func isQuote(c byte) bool { return c == '"' || c == '\'' }

func quotedLines(value string, following []string) (joined string, used int) {
	if value == "" || !isQuote(value[0]) || strings.HasSuffix(value[1:], value[:1]) {
		return "", 0
	}
	joined = value[1:]
	for i, line := range following {
		joined += "\n"
		if last, closed := strings.CutSuffix(strings.TrimRightFunc(line, unicode.IsSpace), value[:1]); closed {
			return joined + last, i + 1
		}
		joined += line
	}
	return "", 0
}

func textLines(text string) []string {
	var lines []string
	for text != "" {
		line, rest, found := strings.Cut(text, "\n")
		if found {
			line = strings.TrimSuffix(line, "\r")
		}
		lines = append(lines, line)
		text = rest
	}
	return lines
}
