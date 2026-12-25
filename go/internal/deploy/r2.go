package deploy

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
)

const r2CredentialPrefix = "CELLOBJECTS_R2__"

func (b *bindingReader) r2() error {
	entries, err := b.list("r2_buckets")
	if err != nil {
		return err
	}
	b.r2Names = map[string]bool{}
	buckets := map[string]bool{}
	for _, entry := range entries {
		name, ok := textMember(entry, "binding")
		if !ok {
			return errors.New("r2 bucket has no `binding`")
		}
		if !validBinding(name) {
			return errors.New("invalid r2 binding name: " + quoted(name))
		}
		if b.r2Names[name] {
			return errors.New("duplicate r2 binding name: " + quoted(name))
		}
		b.r2Names[name] = true
		bucket, ok := textMember(entry, "bucket_name")
		if !ok {
			return fmt.Errorf("r2 binding %s has no `bucket_name`; cellobjects uses the name to place the bucket's keys in the fleet bucket", name)
		}
		if !validResourceName(bucket) {
			return fmt.Errorf("invalid r2 bucket name %s: use letters, digits, `-` and `_` "+
				"(not starting with `-`), at most 64 characters", quoted(bucket))
		}
		if buckets[bucket] {
			return errors.New("two r2 bindings name the same bucket: " + quoted(bucket))
		}
		buckets[bucket] = true
		if _, found := member(entry, "jurisdiction"); found {
			return fmt.Errorf("r2 binding %s sets `jurisdiction`, which cellobjects does not have", name)
		}
		if remote, found := member(entry, "remote"); found {
			if _, ok := remote.(bool); !ok {
				return fmt.Errorf("r2 binding %s: `remote` may only be Wrangler's boolean; "+
					"a bucket of its own is an `r2_remote_buckets` entry", name)
			}
		}
		b.add(map[string]any{"type": "r2_bucket", "name": name, "bucket_name": bucket})
	}
	return nil
}

func (b *bindingReader) r2Remote() error {
	var err error
	value, found := b.config["r2_remote_buckets"]
	if found {
		b.remoteBuckets, err = readR2RemoteBuckets(value)
	}
	b.bindings = append(b.bindings, b.remoteBuckets...)
	b.project.hasR2 = len(b.r2Names) > 0 || len(b.remoteBuckets) > 0
	return err
}

func readR2RemoteBuckets(value any) ([]any, error) {
	entries, ok := value.([]any)
	if !ok {
		return nil, errors.New("config `r2_remote_buckets` must be an array")
	}
	type place struct{ account, bucket string }
	places := map[place]bool{}
	bindings := make([]any, 0, len(entries))
	for _, entry := range entries {
		object, ok := entry.(map[string]any)
		if !ok {
			return nil, errors.New("an r2_remote_buckets entry must be an object")
		}
		name, _ := textMember(object, "binding")
		if !validBinding(name) {
			return nil, errors.New("r2_remote_buckets: invalid binding name " + quoted(name))
		}
		refused := func(format string, args ...any) error {
			return fmt.Errorf("r2 remote bucket %s: %s", name, fmt.Sprintf(format, args...))
		}
		for _, key := range sortedKeys(object) {
			if !slices.Contains([]string{"binding", "endpoint", "bucket", "region"}, key) {
				return nil, refused("unknown field `%s`", key)
			}
			if _, ok := object[key].(string); !ok {
				return nil, refused("`%s` must be a string", key)
			}
		}
		endpoint, _ := textMember(object, "endpoint")
		if !ValidHTTPSEndpoint(endpoint) {
			return nil, refused("`endpoint` must be https://HOST[:PORT] (no path, no user, no http), got %s", quoted(endpoint))
		}
		bucket, _ := textMember(object, "bucket")
		if !validR2Bucket(bucket) {
			return nil, refused("`bucket` %s is not an R2 bucket name "+
				"(3-63 of a-z 0-9 -, a letter or digit at both ends)", quoted(bucket))
		}
		region, ok := textMember(object, "region")
		if !ok {
			region = "auto"
		}
		if region == "" || len(region) > 32 || !every(region, isR2NameByte) {
			return nil, refused("`region` %s is not a region name", quoted(region))
		}
		at := place{account: r2Account(endpoint), bucket: bucket}
		if places[at] {
			return nil, refused("another binding already uses bucket %s at %s", quoted(bucket), endpoint)
		}
		places[at] = true
		bindings = append(bindings, map[string]any{
			"type": "r2_remote_bucket", "name": name, "endpoint": endpoint, "bucket": bucket, "region": region,
		})
	}
	return bindings, nil
}

func isR2NameByte(c byte) bool { return c == '-' || isDigit(c) || c >= 'a' && c <= 'z' }

func validR2Bucket(name string) bool {
	return len(name) >= 3 && len(name) <= 63 && name[0] != '-' && name[len(name)-1] != '-' && every(name, isR2NameByte)
}

func ValidHTTPSEndpoint(endpoint string) bool {
	authority, found := strings.CutPrefix(endpoint, "https://")
	if !found {
		return false
	}
	host := strings.TrimSuffix(authority, "/")
	if colon := strings.LastIndexByte(host, ':'); colon >= 0 {
		port := host[colon+1:]
		host = host[:colon]
		number, err := strconv.Atoi(port)
		if err != nil || len(port) > 5 || !every(port, isDigit) || number < 1 || number > 65535 {
			return false
		}
	}
	if len(host) > 253 {
		return false
	}
	for _, label := range strings.Split(host, ".") {
		if label == "" || !every(label, func(c byte) bool { return c == '-' || isDigit(c) || isASCIILetter(c) }) {
			return false
		}
	}
	return true
}

func r2Account(endpoint string) string {
	rest := asciiLower(strings.TrimRight(strings.TrimPrefix(endpoint, "https://"), "/"))
	colon := strings.LastIndexByte(rest, ':')
	if colon <= 0 {
		return strings.TrimRight(rest, ".")
	}
	host := strings.TrimRight(rest[:colon], ".")
	port, err := strconv.ParseUint(strings.TrimPrefix(rest[colon+1:], "+"), 10, 32)
	switch {
	case err != nil:
		return rest
	case port == 443:
		return host
	}
	return host + ":" + strconv.FormatUint(port, 10)
}

func asciiLower(text string) string {
	return strings.Map(func(r rune) rune {
		if r >= 'A' && r <= 'Z' {
			return r + 'a' - 'A'
		}
		return r
	}, text)
}

func checkR2Credentials(remoteBuckets []any, vars map[string]string) error {
	expected := map[string]bool{}
	for _, remote := range remoteBuckets {
		binding, _ := textMember(remote, "name")
		for _, suffix := range []string{"__ACCESS_KEY_ID", "__SECRET_ACCESS_KEY"} {
			name := r2CredentialPrefix + binding + suffix
			if vars[name] == "" {
				return fmt.Errorf("r2 remote bucket %s: no value for the var %s", binding, name)
			}
			expected[name] = true
		}
	}
	for _, name := range sortedKeys(vars) {
		if strings.HasPrefix(name, r2CredentialPrefix) && !expected[name] {
			return fmt.Errorf("var %s: the prefix %s is reserved for the keys of r2_remote_buckets", name, r2CredentialPrefix)
		}
	}
	return nil
}

func needsR2Remote(metadata map[string]any) bool {
	bindings, _ := metadata["bindings"].([]any)
	return slices.ContainsFunc(bindings, func(binding any) bool {
		kind, _ := textMember(binding, "type")
		return kind == "r2_remote_bucket"
	})
}
