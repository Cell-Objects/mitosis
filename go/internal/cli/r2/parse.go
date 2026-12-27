package r2cmd

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/cli/common"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/scope"
	"github.com/Cell-Objects/mitosis-go/go/internal/r2"
)

type command struct {
	verb                  string
	bucket, stored, place string
	keys                  []string
	path                  *string
	http                  r2.HTTPMetadata
	custom                map[string]string
	prefix                string
	bounds                common.Bounds
	direct                bool
	fleet                 common.AppFlags
	json                  bool
}

type httpFlag struct {
	flag, field string
	into        func(*r2.HTTPMetadata) **string
}

var httpFlags = []httpFlag{
	{"--content-type", "contentType", func(h *r2.HTTPMetadata) **string { return &h.ContentType }},
	{"--content-language", "contentLanguage", func(h *r2.HTTPMetadata) **string { return &h.ContentLanguage }},
	{"--content-disposition", "contentDisposition", func(h *r2.HTTPMetadata) **string { return &h.ContentDisposition }},
	{"--content-encoding", "contentEncoding", func(h *r2.HTTPMetadata) **string { return &h.ContentEncoding }},
	{"--cache-control", "cacheControl", func(h *r2.HTTPMetadata) **string { return &h.CacheControl }},
}

func parse(env *common.Env, args []string) (c command, wantsHelp bool, err error) {
	if len(args) == 0 {
		return command{}, true, nil
	}
	c = command{verb: args[0]}
	switch c.verb {
	case "--help", "-h", "help":
		return command{}, true, nil
	case "get", "head", "put", "delete", "list":
	default:
		return command{}, false, common.Usagef("unknown `cellobjects r2` subcommand: %s", c.verb)
	}
	if len(args) < 2 || strings.HasPrefix(args[1], "-") {
		return command{}, false, common.Usagef("cellobjects r2 needs an r2 bucket name")
	}
	c.bucket = args[1]
	if !scope.ValidResourceName(c.bucket) {
		return command{}, false, common.Usagef("invalid r2 bucket name %s: use letters, digits, `-` and `_` "+
			"(not starting with `-`), at most 64 characters", common.DebugString(c.bucket))
	}

	var pipe, contentFlags bool
	var metadata *string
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
		var err error
		switch arg {
		case "--path", "--file":
			err = set(&c.path, value, "--path")
		case "--pipe":
			pipe = true
		case "--metadata":
			err = set(&metadata, value, arg)
		case "--cache-expiry":
			var expiry int64
			expiry, err = milliseconds(value)
			c.http.CacheExpiry = &expiry
			contentFlags = true
		case "--prefix":
			c.prefix, err = value(arg)
		case "--json":
			c.json = true
		case "--direct":
			c.direct = true
		case "--local", "--remote", "--jurisdiction":
			return command{}, false, common.Usagef("cellobjects r2 does not take %s: cellobjects runs neither a local "+
				"miniflare store nor a Cloudflare account, and it has no jurisdiction. An r2 bucket name "+
				"addresses one key space in one fleet.", arg)
		case "--help", "-h":
			return command{}, true, nil
		default:
			if i := slices.IndexFunc(httpFlags, func(f httpFlag) bool { return f.flag == arg }); i >= 0 {
				var text string
				text, err = value(arg)
				*httpFlags[i].into(&c.http) = &text
				contentFlags = true
				break
			}
			var known bool
			if known, err = c.fleet.Consume(arg, value); err == nil && !known {
				known, err = c.bounds.Consume(arg, value)
			}
			if err != nil || known {
				break
			}
			if strings.HasPrefix(arg, "-") {
				return command{}, false, common.Usagef("unknown option: %s; run `cellobjects r2 --help` for usage", arg)
			}
			c.keys = append(c.keys, arg)
		}
		if err != nil {
			return command{}, false, err
		}
	}

	if c.verb == "put" {
		if err := c.checkPut(pipe, metadata); err != nil {
			return command{}, false, err
		}
	} else if err := c.checkOther(pipe, contentFlags || metadata != nil); err != nil {
		return command{}, false, err
	}
	if err := c.bounds.Validate(); err != nil {
		return command{}, false, err
	}
	if c.direct {
		if err := c.checkDirect(env); err != nil {
			return command{}, false, err
		}
	}
	return c, false, nil
}

func set(into **string, value func(string) (string, error), flag string) error {
	text, err := value(flag)
	if err == nil {
		*into = &text
	}
	return err
}

func (c *command) needOneKey() error {
	if len(c.keys) != 1 {
		return common.Usagef("cellobjects r2 %s needs exactly one key", c.verb)
	}
	return nil
}

func (c *command) checkPut(pipe bool, metadata *string) error {
	if err := c.needOneKey(); err != nil {
		return err
	}
	if (c.path != nil) == pipe {
		return common.Usagef("cellobjects r2 put requires exactly one of --path FILE or --pipe")
	}
	var err error
	if metadata != nil {
		c.custom, err = parseMetadata(*metadata)
	}
	return err
}

func (c *command) checkOther(pipe, writeFlags bool) error {
	for _, refused := range []struct {
		flag string
		set  bool
	}{
		{"--path", c.path != nil}, {"--pipe", pipe}, {"--metadata or a content flag", writeFlags},
	} {
		if refused.set {
			return common.Usagef("`cellobjects r2 %s` takes no %s", c.verb, refused.flag)
		}
	}
	switch c.verb {
	case "delete":
		if len(c.keys) == 0 {
			return common.Usagef("cellobjects r2 delete needs at least one key")
		}
	case "list":
		if len(c.keys) != 0 {
			return common.Usagef("cellobjects r2 list takes no positional arguments; use --prefix")
		}
	default:
		return c.needOneKey()
	}
	return nil
}

func (c *command) checkDirect(env *common.Env) error {
	if c.fleet.App != (scope.App{}) {
		return common.Usagef("cellobjects r2 --direct takes a bucket that no fleet is in, and so no --app")
	}
	if c.fleet.Bucket.IsNone() || c.fleet.Endpoint.IsNone() {
		return common.Usagef("cellobjects r2 --direct needs --bucket s3://<bucket> and --endpoint https://<host> " +
			"on the command line; it never takes CELLOBJECTS_BUCKET or S3_ENDPOINT, which name the fleet")
	}
	named := c.fleet.Bucket.Value
	spec := bucket.ParseSpec(strings.TrimSpace(named))
	if fleet := env.BucketFromEnvironment(); fleet.IsSome() && bucket.ParseSpec(fleet.Value).Name == spec.Name {
		return common.Usagef("--bucket %s is the fleet bucket (CELLOBJECTS_BUCKET): cellobjects r2 --direct "+
			"never acts on the fleet", common.DebugString(named))
	}
	if spec.Prefix != "" {
		return common.Usagef("cellobjects r2 --direct takes a whole bucket, --bucket s3://<bucket> with no "+
			"prefix (got %s)", common.DebugString(named))
	}
	return nil
}

func milliseconds(value func(string) (string, error)) (int64, error) {
	raw, err := value("--cache-expiry")
	if err != nil {
		return 0, err
	}
	parsed, err := strconv.ParseInt(raw, 10, 64)
	if err == nil {
		return parsed, nil
	}
	problem := "invalid digit found in string"
	switch {
	case raw == "":
		problem = "cannot parse integer from empty string"
	case errors.Is(err, strconv.ErrRange) && strings.HasPrefix(raw, "-"):
		problem = "number too small to fit in target type"
	case errors.Is(err, strconv.ErrRange):
		problem = "number too large to fit in target type"
	}
	return 0, fmt.Errorf("--cache-expiry takes unix milliseconds, got %s: %w",
		common.DebugString(raw), errors.New(problem))
}

func parseMetadata(text string) (map[string]string, error) {
	var parsed any
	if err := json.Unmarshal([]byte(text), &parsed); err != nil {
		return nil, fmt.Errorf("parse --metadata as JSON: %w", err)
	}
	object, ok := parsed.(map[string]any)
	if !ok {
		return nil, common.Usagef("--metadata takes a JSON object of strings")
	}
	custom := make(map[string]string, len(object))
	for _, name := range slices.Sorted(maps.Keys(object)) {
		value, ok := object[name].(string)
		if !ok {
			return nil, common.Usagef("--metadata value for %s must be a string, because R2 stores "+
				"customMetadata as strings", common.DebugString(name))
		}
		custom[name] = value
	}
	return custom, nil
}
