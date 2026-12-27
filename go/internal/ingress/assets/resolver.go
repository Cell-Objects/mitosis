package assets

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/protocol"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/reply"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

type Resolver struct {
	index       *protocol.AssetIndex
	files       Files
	assetOnly   bool
	headers     []headerRule
	redirects   []redirectRule
	workerFirst workerFirst
}

type Response struct {
	Status int
	Header http.Header
	Body   io.ReadCloser
	Length int64
}

func ReadIndex(ctx context.Context, source Source, prefix string, reference protocol.AssetManifestRef) (*protocol.AssetIndex, error) {
	if reference.Index != "assets.json" {
		return nil, fmt.Errorf("unsupported asset index name: %s", reference.Index)
	}
	key := prefix + "/" + reference.Index
	body, found, err := outcome.Get(source.Get(ctx, key))
	if err != nil {
		return nil, &TemporaryError{Err: fmt.Errorf("read %s: %w", key, err)}
	}
	if !found {
		return nil, fmt.Errorf("read %s: no such key", key)
	}
	if digest(body) != reference.Sha256 {
		return nil, errors.New("asset index checksum mismatch")
	}
	index, err := protocol.DecodeAssetIndex(body)
	if err != nil {
		return nil, fmt.Errorf("decode asset index: %w", err)
	}
	return &index, validateIndex(&index, reference)
}

func New(index *protocol.AssetIndex, files Files, assetOnly bool) (*Resolver, error) {
	r := &Resolver{index: index, files: files, assetOnly: assetOnly}
	var err error
	if r.headers, r.redirects, err = parseRules(&index.Config); err != nil {
		return nil, err
	}
	first := index.Config.RunWorkerFirst
	r.workerFirst = compileWorkerFirst(first.All && !first.ByRoute, first.Routes)
	return r, nil
}

func parseRules(config *protocol.AssetConfig) ([]headerRule, []redirectRule, error) {
	headers, err := parseHeaderRules(config.Headers.Value)
	if err != nil {
		return nil, nil, err
	}
	redirects, err := parseRedirectRules(config.Redirects.Value, config.HTMLHandling.UnwrapOr(autoTrailingSlash))
	return headers, redirects, err
}

func CheckRules(config *protocol.AssetConfig) error {
	_, _, err := parseRules(config)
	return err
}

func CheckIndex(index *protocol.AssetIndex, reference protocol.AssetManifestRef) error {
	if err := validateIndex(index, reference); err != nil {
		return err
	}
	return CheckRules(&index.Config)
}

func (r *Resolver) Index() *protocol.AssetIndex { return r.index }

func (r *Resolver) AssetOnly() bool { return r.assetOnly }

func (r *Resolver) BindingName() (string, bool) { return r.index.Config.Binding.Get() }

func (r *Resolver) WorkerFirst(encodedPath string) bool {
	path, ok := decodePath(encodedPath)
	return ok && r.workerFirst.match(path)
}

func (r *Resolver) Ingress(encodedPath, query string, head bool, header http.Header) outcome.Read[*Response] {
	host, _ := visible(header, "Host")
	return r.respond(encodedPath, query, stripPort(host), head, header,
		r.assetOnly || r.index.Config.RunWorkerFirst.ByRoute || r.navigates(header))
}

func (r *Resolver) Visit(method, encodedPath, query string, header http.Header) outcome.Read[*Response] {
	reads := method == http.MethodGet || method == http.MethodHead
	if !r.assetOnly {
		if !reads || r.WorkerFirst(encodedPath) {
			return outcome.Absent[*Response]{}
		}
		return r.Ingress(encodedPath, query, method == http.MethodHead, header)
	}
	response, err := outcome.Pointer(r.Ingress(encodedPath, query, method != http.MethodGet, header))
	switch {
	case err != nil:
		return outcome.Failed[*Response]{Err: err}
	case response == nil, !reads && response.Status == http.StatusNotFound:
		response = textResponse(http.StatusNotFound, "Not found")
	case !reads && len(response.Header["Location"]) == 0:
		response = textResponse(http.StatusMethodNotAllowed, "Method not allowed")
		response.Header["Allow"] = []string{"GET, HEAD"}
	}
	if method == http.MethodHead && response.Body != nil {
		response.Header["Content-Length"] = []string{strconv.FormatInt(response.Length, 10)}
		response.Body, response.Length = nil, 0
	}
	return outcome.Found[*Response]{Value: response}
}

func (r *Resolver) Page(method, url string, header http.Header) outcome.Read[*Response] {
	parsed, err := parseURL(url)
	if err != nil {
		return outcome.Failed[*Response]{Err: fmt.Errorf("invalid URL of a service binding: %w", err)}
	}
	withHost := http.Header{"Host": {parsed.Host}}
	for name, values := range header {
		if !strings.EqualFold(name, "Host") {
			withHost[name] = values
		}
	}
	return r.Visit(method, parsed.Path, parsed.Query, withHost)
}

func (r *Resolver) Binding(url, method string, header http.Header) (*Response, error) {
	if method != http.MethodGet && method != http.MethodHead {
		return textResponse(http.StatusMethodNotAllowed, "Method not allowed"), nil
	}
	parsed, err := parseURL(url)
	if err != nil {
		return nil, fmt.Errorf("invalid assets binding URL: %w", err)
	}
	response, err := outcome.Pointer(r.respond(parsed.Path, parsed.Query, parsed.Host, method == http.MethodHead, header, true))
	if err == nil && response == nil {
		response = textResponse(http.StatusNotFound, "Not found")
	}
	return response, err
}

func textResponse(status int, text string) *Response {
	return &Response{
		Status: status, Header: http.Header{"Content-Type": {"text/plain; charset=utf-8"}},
		Body: io.NopCloser(strings.NewReader(text)), Length: int64(len(text)),
	}
}

func (r *Resolver) respond(encodedPath, query, host string, head bool, header http.Header, withNotFound bool) outcome.Read[*Response] {
	path, ok := decodePath(encodedPath)
	if !ok {
		return outcome.Absent[*Response]{}
	}
	address := canonicalPath(path)
	found, response, err := r.redirect(host, address, query)
	if err != nil {
		return outcome.Failed[*Response]{Err: err}
	}
	if response == nil {
		if found == nil {
			routed := route(r.index, path)
			if routed.missing() && withNotFound {
				routed = notFound(r.index, path)
			}
			found = &routed
		}
		switch {
		case found.missing():
			return outcome.Absent[*Response]{}
		case found.redirect != "":
			location := withQuery(canonicalPath(found.redirect), query)
			response = &Response{Status: found.status, Header: http.Header{"Location": {location}}}
		default:
			if response, err = r.file(found, head, header); err != nil {
				return outcome.Failed[*Response]{Err: err}
			}
		}
	}
	r.applyHeaders(response.Header, host, address)
	return outcome.Found[*Response]{Value: response}
}

func withQuery(address, query string) string {
	whole := address
	address, fragment, found := strings.Cut(address, "#")
	if query == "" || strings.Contains(address, "?") {
		return whole
	}
	address += "?" + query
	if found {
		address += "#" + fragment
	}
	return address
}

func (r *Resolver) redirect(host, address, query string) (*target, *Response, error) {
	for i := range r.redirects {
		rule := &r.redirects[i]
		captures, ok := rule.pattern.match(host, address)
		if !ok {
			continue
		}
		template, tail := rule.destination, ""
		if cut := strings.IndexAny(template, "?#"); cut >= 0 {
			template, tail = template[:cut], template[cut:]
		}
		destination := substitute(template, captures)
		if strings.HasPrefix(template, "/") && !strings.HasPrefix(template, "//") {
			destination = slashes.ReplaceAllString(destination, "/")
		}
		if rule.status != http.StatusOK {
			location := withQuery(encode(destination+substitute(tail, captures), "/%?#[]"), query)
			return nil, &Response{Status: rule.status, Header: http.Header{"Location": {location}}}, nil
		}
		var routed target
		if path, ok := decodePath(destination); ok {
			if routed = route(r.index, path); routed.missing() {
				routed = notFound(r.index, path)
			}
		}
		return &routed, nil, nil
	}
	return nil, nil, nil
}

var slashes = regexp.MustCompile(`[/\\]+`)

func (r *Resolver) file(found *target, head bool, request http.Header) (*Response, error) {
	entry := found.entry
	etag := `"` + entry.Sha256 + `"`
	header := http.Header{"Etag": {etag}}
	if len(request["Authorization"]) == 0 && len(request["Range"]) == 0 {
		header["Cache-Control"] = []string{"public, max-age=0, must-revalidate"}
	}
	if condition, ok := visible(request, "If-None-Match"); ok && etagMatches(condition, etag) {
		return &Response{Status: http.StatusNotModified, Header: header}, nil
	}
	header["Accept-Ranges"] = []string{"bytes"}
	asked := byteRange{kind: rangeFull}
	if found.status == http.StatusOK && !head {
		asked = requestedRange(request, entry.Bytes, etag)
	}
	size := strconv.FormatUint(entry.Bytes, 10)
	if asked.kind == rangeUnsatisfiable {
		header["Content-Range"] = []string{"bytes */" + size}
		return &Response{Status: http.StatusRequestedRangeNotSatisfiable, Header: header}, nil
	}
	response := &Response{Status: found.status, Header: header}
	start, length := uint64(0), entry.Bytes
	if asked.kind == rangePartial {
		start, length = asked.start, asked.end-asked.start+1
		response.Status = http.StatusPartialContent
		header["Content-Range"] = []string{fmt.Sprintf("bytes %d-%d/%s", asked.start, asked.end, size)}
	}
	header["Content-Length"] = []string{strconv.FormatUint(length, 10)}
	if contentType, ok := entry.ContentType.Get(); ok {
		if !reply.ValidValue(contentType) {
			return nil, errors.New("invalid asset content type")
		}
		header["Content-Type"] = []string{contentType}
	}
	if head {
		return response, nil
	}
	file, err := r.files.Open(entry.Sha256, entry.Bytes)
	if err != nil {
		return nil, err
	}
	response.Length = int64(length)
	response.Body = &section{Reader: io.NewSectionReader(file, int64(start), int64(length)), file: file}
	return response, nil
}

type section struct {
	io.Reader
	file *os.File
}

func (s *section) Close() error { return s.file.Close() }

func (r *Resolver) applyHeaders(header http.Header, host, address string) {
	custom := map[string]bool{}
	for i := range r.headers {
		rule := &r.headers[i]
		captures, ok := rule.pattern.match(host, address)
		if !ok {
			continue
		}
		for _, operation := range rule.operations {
			if operation.remove || !custom[operation.name] {
				delete(header, operation.name)
			}
			custom[operation.name] = true
			if operation.remove {
				continue
			}
			value := substitute(operation.value, captures)
			if previous := header[operation.name]; len(previous) > 0 && operation.name != "Set-Cookie" {
				header[operation.name] = []string{previous[0] + ", " + value}
			} else {
				header[operation.name] = append(previous, value)
			}
		}
	}
}

func (r *Resolver) navigates(header http.Header) bool {
	if mode, _ := visible(header, "Sec-Fetch-Mode"); mode != "navigate" {
		return false
	}
	config := r.index.Config
	if slices.Contains(config.CompatibilityFlags, "assets_navigation_has_no_effect") {
		return false
	}
	return slices.Contains(config.CompatibilityFlags, "assets_navigation_prefers_asset_serving") ||
		config.CompatibilityDate.Value >= "2025-04-01"
}

func stripPort(host string) string {
	host = strings.ToLower(host)
	if rest, ok := strings.CutPrefix(host, "["); ok {
		if address, _, found := strings.Cut(rest, "]"); found {
			return address
		}
		return host
	}
	colon := strings.LastIndexByte(host, ':')
	if colon < 0 || strings.Trim(host[colon+1:], "0123456789") != "" {
		return strings.TrimSuffix(host, ".")
	}
	return strings.TrimSuffix(host[:colon], ".")
}
