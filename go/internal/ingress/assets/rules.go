package assets

import (
	"errors"
	"fmt"
	"maps"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/egress/weburl"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/reply"
)

type parsedURL struct{ Scheme, Host, Path, Query string }

func parseURL(text string) (parsedURL, error) {
	u, err := weburl.Parse(text)
	if err != nil {
		return parsedURL{}, err
	}
	return parsedURL{Scheme: u.Scheme, Host: u.Hostname(), Path: u.Path, Query: u.Query}, nil
}

type pattern struct {
	host *component
	path component
}

type component struct {
	fixed      glob
	expression *regexp.Regexp
}

type glob []string

func (g glob) match(text string) bool {
	last := len(g) - 1
	if last == 0 {
		return text == g[0]
	}
	rest, ok := strings.CutPrefix(text, g[0])
	for i := 1; ok && i < last; i++ {
		_, rest, ok = strings.Cut(rest, g[i])
	}
	return ok && strings.HasSuffix(rest, g[last])
}

type headerRule struct {
	pattern    pattern
	operations []headerOperation
}

type headerOperation struct {
	remove bool
	name   string
	value  string
}

type redirectRule struct {
	pattern     pattern
	destination string
	status      int
}

func parsePattern(text string, absolute bool) (pattern, error) {
	var none pattern
	rest, hasHost := strings.CutPrefix(text, "https://")
	if !hasHost {
		if !strings.HasPrefix(text, "/") {
			return none, errors.New("asset rule paths must begin with '/'")
		}
		path, err := compileComponent(text, '/')
		return pattern{path: path}, err
	}
	if !absolute {
		return none, errors.New("absolute URLs are not supported in _redirects sources")
	}
	host, path, _ := strings.Cut(rest, "/")
	filled := wildcards.ReplaceAllString(host, "x")
	url, err := parseURL("https://" + filled + "/")
	if err != nil {
		return none, fmt.Errorf("invalid absolute asset rule URL: %w", err)
	}
	if strings.ContainsAny(filled, ":@?#") || strings.ContainsAny(path, "?#") {
		return none, errors.New("absolute asset rules require an HTTPS host without a port, query or fragment")
	}
	if filled == host {
		host = url.Host
	}
	compiledHost, err := compileComponent(strings.ToLower(host), '.')
	if err != nil {
		return none, err
	}
	compiledPath, err := compileComponent("/"+path, '/')
	return pattern{host: &compiledHost, path: compiledPath}, err
}

var wildcards = regexp.MustCompile(`\*|:[A-Za-z][A-Za-z0-9_]*`)

func placeholder(rest string) string {
	if rest == "" || !arith.IsASCIIAlnum(rest[0]) || arith.IsASCIIDigit(rest[0]) {
		return ""
	}
	end := 0
	for end < len(rest) && (arith.IsASCIIAlnum(rest[end]) || rest[end] == '_') {
		end++
	}
	return rest[:end]
}

func compileComponent(text string, delimiter byte) (component, error) {
	var none component
	var expression strings.Builder
	var fixed glob
	names := map[string]bool{}
	from := 0
	plain := func(to int) {
		piece := text[from:to]
		if delimiter == '/' {
			piece = canonicalPath(percentDecode(piece))
		}
		fixed = append(fixed, piece)
		expression.WriteString(regexp.QuoteMeta(piece))
	}
	for i := 0; i < len(text); {
		if text[i] == '*' {
			if names["splat"] {
				return none, errors.New("asset rules may contain only one splat")
			}
			names["splat"] = true
			plain(i)
			expression.WriteString("(?P<splat>.*)")
			i++
			from = i
			continue
		}
		if text[i] == ':' {
			if name := placeholder(text[i+1:]); name != "" {
				if names[name] {
					return none, fmt.Errorf("asset rule placeholder %q is duplicated", name)
				}
				names[name] = true
				plain(i)
				fmt.Fprintf(&expression, "(?P<%s>[^%s]+)", name, regexp.QuoteMeta(string(delimiter)))
				i += 1 + len(name)
				from = i
				continue
			}
		}
		i++
	}
	plain(len(text))
	if len(names) == 0 {
		return component{fixed: fixed}, nil
	}
	compiled, err := regexp.Compile("(?s)^" + expression.String() + "$")
	if err != nil {
		return none, fmt.Errorf("compile asset routing rule: %w", err)
	}
	return component{fixed: fixed, expression: compiled}, nil
}

func (p *pattern) match(host, path string) (captures map[string]string, ok bool) {
	ofPath, ok := p.path.match(path)
	if !ok || p.host == nil {
		return ofPath, ok
	}
	ofHost, ok := p.host.match(host)
	if !ok || host == "" || ofHost == nil {
		return ofPath, ok && host != ""
	}
	if ofPath == nil {
		return ofHost, true
	}
	maps.Copy(ofHost, ofPath)
	return ofHost, true
}

func (c *component) match(text string) (captures map[string]string, ok bool) {
	if ok := c.fixed.match(text); !ok || c.expression == nil {
		return nil, ok
	}
	found := c.expression.FindStringSubmatch(text)
	if found == nil {
		return nil, false
	}
	captures = map[string]string{}
	for i, name := range c.expression.SubexpNames() {
		if name != "" {
			captures[name] = found[i]
		}
	}
	return captures, true
}

func substitute(template string, captures map[string]string) string {
	var result strings.Builder
	for i := 0; i < len(template); i++ {
		if template[i] == ':' {
			if name := placeholder(template[i+1:]); name != "" {
				if value, ok := captures[name]; ok {
					result.WriteString(value)
				} else {
					result.WriteString(":" + name)
				}
				i += len(name)
				continue
			}
		}
		result.WriteByte(template[i])
	}
	return result.String()
}

func lines(text string) []string {
	split := strings.Split(text, "\n")
	last := len(split) - 1
	for i := range last {
		split[i] = strings.TrimSuffix(split[i], "\r")
	}
	if split[last] == "" {
		split = split[:last]
	}
	return split
}

func isPattern(line string) bool {
	scheme, _, found := strings.Cut(line, "://")
	return strings.HasPrefix(line, "/") || found && !strings.ContainsAny(scheme, " \t")
}

func parseHeaderRules(text string) ([]headerRule, error) {
	var rules []headerRule
	for i, line := range lines(strings.TrimPrefix(text, "\ufeff")) {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || trimmed[0] == '#' {
			continue
		}
		if len(line) > 2_000 {
			return nil, fmt.Errorf("_headers line %d exceeds 2,000 characters", i+1)
		}
		if first, _ := utf8.DecodeRuneInString(line); unicode.IsSpace(first) || !isPattern(trimmed) {
			if len(rules) == 0 {
				return nil, fmt.Errorf("_headers line %d is an operation before its URL pattern", i+1)
			}
			operation, err := parseHeaderOperation(trimmed)
			if err != nil {
				return nil, fmt.Errorf("invalid _headers operation on line %d: %w", i+1, err)
			}
			rule := &rules[len(rules)-1]
			rule.operations = append(rule.operations, operation)
			continue
		}
		if len(rules) >= 100 {
			return nil, errors.New("_headers exceeds 100 rules")
		}
		compiled, err := parsePattern(trimmed, true)
		if err != nil {
			return nil, fmt.Errorf("invalid _headers rule on line %d: %w", i+1, err)
		}
		rules = append(rules, headerRule{pattern: compiled})
	}
	return rules, nil
}

func parseHeaderOperation(text string) (headerOperation, error) {
	if name, ok := strings.CutPrefix(text, "! "); ok {
		name, err := parseHeaderName(name)
		return headerOperation{remove: true, name: name}, err
	}
	name, value, found := strings.Cut(text, ":")
	if !found {
		return headerOperation{}, errors.New("_headers operation is missing ':'")
	}
	name, err := parseHeaderName(name)
	if err != nil {
		return headerOperation{}, err
	}
	value = strings.TrimSpace(value)
	if !reply.ValidValue(value) {
		return headerOperation{}, errors.New("invalid _headers value")
	}
	return headerOperation{name: name, value: value}, nil
}

func parseHeaderName(text string) (string, error) {
	name := strings.TrimSpace(text)
	if !reply.ValidName(name) {
		return "", errors.New("invalid _headers name")
	}
	switch lower := strings.ToLower(name); lower {
	case "connection", "content-length", "transfer-encoding":
		return "", fmt.Errorf("_headers cannot override %s", lower)
	}
	return http.CanonicalHeaderKey(name), nil
}

var comment = regexp.MustCompile(`\s+#.*$`)

func leadsBack(source *pattern, destination string, status int, htmlHandling string) bool {
	if cut := strings.IndexAny(destination, "?#"); cut >= 0 {
		destination = destination[:cut]
	}
	file := destination
	if strings.HasSuffix(file, "/index") {
		file += ".html"
	}
	if !strings.HasPrefix(file, "/") || strings.HasPrefix(file, "//") || !strings.HasSuffix(file, ".html") {
		return false
	}
	matches := func(path string) bool {
		_, ok := source.path.match(canonicalPath(percentDecode(path)))
		return ok
	}
	return status != http.StatusOK && matches(destination) ||
		htmlHandling != "none" && matches(canonicalHTMLPath(file, htmlHandling))
}

func parseRedirectRules(text, htmlHandling string) ([]redirectRule, error) {
	var rules []redirectRule
	static, dynamic := 0, 0
	for i, line := range lines(strings.TrimPrefix(text, "\ufeff")) {
		line = strings.TrimSpace(line)
		if line == "" || line[0] == '#' {
			continue
		}
		if len(line) > 2_000 {
			return nil, fmt.Errorf("_redirects line %d exceeds 2,000 characters", i+1)
		}
		parts := strings.Fields(comment.ReplaceAllString(line, ""))
		if len(parts) != 2 && len(parts) != 3 {
			return nil, fmt.Errorf("invalid _redirects rule on line %d", i+1)
		}
		status := uint64(http.StatusFound)
		if len(parts) == 3 {
			var ok bool
			if status, ok = arith.ParseRustU64(parts[2]); !ok || status > 0xffff {
				return nil, fmt.Errorf("invalid _redirects status on line %d", i+1)
			}
		}
		source, destination := parts[0], parts[1]
		if !strings.HasPrefix(source, "/") && !strings.Contains(source, "://") {
			source = "/" + source
		}
		local := strings.HasPrefix(destination, "/")
		switch status {
		case 200:
			if !local {
				return nil, errors.New("_redirects proxy destinations must be local paths")
			}
		case 301, 302, 303, 307, 308:
			if !local {
				if url, err := parseURL(wildcards.ReplaceAllString(destination, "x")); err != nil || url.Scheme != "http" && url.Scheme != "https" {
					return nil, errors.New("invalid _redirects destination")
				}
			}
		default:
			return nil, fmt.Errorf("unsupported _redirects status %d", status)
		}
		if wildcards.MatchString(source) {
			dynamic++
		} else {
			static++
		}
		if static > 2_000 || dynamic > 100 || len(rules) >= 2_100 {
			return nil, errors.New("_redirects exceeds Cloudflare's rule limits")
		}
		compiled, err := parsePattern(source, false)
		if err != nil {
			return nil, fmt.Errorf("invalid _redirects source on line %d: %w", i+1, err)
		}
		if leadsBack(&compiled, destination, int(status), htmlHandling) {
			return nil, fmt.Errorf("the _redirects rule on line %d leads back to itself: a page is answered at its address without "+
				".html or /index.html; for a single-page application set `assets.not_found_handling` to \"single-page-application\"", i+1)
		}
		rules = append(rules, redirectRule{pattern: compiled, destination: destination, status: int(status)})
	}
	return rules, nil
}

type workerFirst struct {
	always           bool
	include, exclude []glob
}

func compileWorkerFirst(all bool, routes []string) workerFirst {
	rules := workerFirst{always: all}
	for _, route := range routes {
		if excluded, ok := strings.CutPrefix(route, "!"); ok {
			rules.exclude = append(rules.exclude, compileRoute(excluded))
		} else {
			rules.include = append(rules.include, compileRoute(route))
		}
	}
	return rules
}

func compileRoute(route string) glob {
	parts := glob(strings.Split(route, "*"))
	for i, part := range parts {
		parts[i] = percentDecode(part)
	}
	return parts
}

func (w *workerFirst) match(path string) bool {
	matches := func(rule glob) bool { return rule.match(path) }
	return w.always || !slices.ContainsFunc(w.exclude, matches) && slices.ContainsFunc(w.include, matches)
}
