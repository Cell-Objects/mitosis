package common

import (
	"errors"
	"strings"
	"unicode/utf8"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/scope"
)

const defaultRegion = "us-east-1"

const AppHelp = `  --app APP           An application of a shared node (--dedicated-apps), such as
                      shop, or anna.shop for a customer's
`

const FleetHelp = AppHelp + `  --bucket NAME       Fleet bucket (or CELLOBJECTS_BUCKET)
  --endpoint URL      Optional S3-compatible endpoint (or S3_ENDPOINT)
  --region REGION     Storage region (default: AWS_REGION or us-east-1)`

const ListingHelp = `  --limit N           Maximum rows to print (default: 1000)
  --after CURSOR      Resume after this row
  --all               Print every row; this reads the whole listing
  --json              Print one JSON object per line instead of text`

func (e *Env) NonEmptyEnv(name string) option.Opt[string] {
	value, ok := e.Raw(name)
	if !ok || !utf8.ValidString(value) || strings.TrimSpace(value) == "" {
		return option.None[string]()
	}
	return option.Some(value)
}

func (e *Env) BucketFromEnvironment() option.Opt[string] {
	value := e.NonEmptyEnv("CELLOBJECTS_BUCKET")
	value.Value = strings.TrimSpace(value.Value)
	return value
}

type FleetFlags struct {
	Bucket, Endpoint, Region option.Opt[string]
}

type AppFlags struct {
	FleetFlags
	App scope.App
}

func (f *AppFlags) Consume(arg string, value func(flag string) (string, error)) (bool, error) {
	if arg != "--app" {
		return f.FleetFlags.Consume(arg, value)
	}
	key, err := value(arg)
	if err == nil {
		if f.App, err = scope.AppOf(key); err != nil {
			err = &AppError{Text: err.Error()}
		}
	}
	return true, err
}

func (f AppFlags) Resolve(env *Env, command string) (Storage, error) {
	storage, err := f.FleetFlags.Resolve(env, command)
	storage.App = f.App
	return storage, err
}

type Storage struct {
	Bucket                string
	Endpoint              option.Opt[string]
	Region                string
	App                   scope.App
	UnsafePublicAdvertise bool
	Timeouts              bucket.Timeouts
}

func (f *FleetFlags) Consume(arg string, value func(flag string) (string, error)) (bool, error) {
	var into *option.Opt[string]
	switch arg {
	case "--bucket":
		into = &f.Bucket
	case "--endpoint":
		into = &f.Endpoint
	case "--region":
		into = &f.Region
	default:
		return false, nil
	}
	text, err := value(arg)
	if err != nil {
		return false, err
	}
	*into = option.Some(text)
	return true, nil
}

func (f FleetFlags) WithEnvironment(env *Env) FleetFlags {
	if f.Bucket.IsNone() {
		f.Bucket = env.BucketFromEnvironment()
	}
	if f.Endpoint.IsNone() {
		f.Endpoint = env.NonEmptyEnv("S3_ENDPOINT")
	}
	if f.Region.IsNone() {
		f.Region = env.regionFromEnvironment()
	}
	return f
}

func (e *Env) regionFromEnvironment() option.Opt[string] {
	if region := e.NonEmptyEnv("AWS_REGION"); region.IsSome() {
		return region
	}
	return e.NonEmptyEnv("AWS_DEFAULT_REGION")
}

func (f FleetFlags) Resolve(env *Env, command string) (Storage, error) {
	resolved := f.WithEnvironment(env)
	if resolved.Bucket.Value == "" {
		return Storage{}, errors.New(command +
			" requires --bucket s3://NAME, gs://NAME or az://CONTAINER (or CELLOBJECTS_BUCKET)")
	}
	return Storage{
		Bucket:   resolved.Bucket.Value,
		Endpoint: resolved.Endpoint,
		Region:   resolved.Region.UnwrapOr(defaultRegion),
	}, nil
}
