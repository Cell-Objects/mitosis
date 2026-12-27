package fetch

import (
	"errors"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"unicode/utf8"

	"golang.org/x/net/http/httpguts"
	"golang.org/x/net/idna"

	"github.com/Cell-Objects/mitosis-go/go/internal/egress/dial"
)

type hop struct {
	url      *url.URL
	method   string
	header   http.Header
	host     string
	body     *Body
	gone     bool
	previous []*url.URL
	left     bool
	why      string
}

var errNotHTTP = errors.New("not an http(s) URL")

func usable(u *url.URL) error {
	if u.Scheme != "http" && u.Scheme != "https" {
		return errNotHTTP
	}
	if u.Hostname() == "" {
		return errors.New("the URL has no host")
	}
	if _, err := port(u); err != nil {
		return err
	}
	if err := respell(u); err != nil {
		return err
	}
	u.RawQuery = strings.ReplaceAll(u.RawQuery, " ", "%20")
	u.Fragment, u.RawFragment = "", ""
	return nil
}

func respell(u *url.URL) error {
	host := u.Hostname()
	if strings.Contains(host, ":") {
		if addr, err := netip.ParseAddr(host); err == nil {
			u.Host = strings.Replace(u.Host, host, addr.String(), 1)
		}
		return nil
	}
	port := u.Host[len(host):]
	if strings.ContainsFunc(host, func(r rune) bool { return r >= utf8.RuneSelf }) {
		ascii, err := idna.Lookup.ToASCII(host)
		if err != nil {
			return err
		}
		host = ascii
	}
	u.Host = strings.ToLower(host) + port
	return nil
}

func port(u *url.URL) (uint16, error) {
	text := u.Port()
	if text == "" {
		if u.Scheme == "https" {
			return 443, nil
		}
		return 80, nil
	}
	n, err := strconv.ParseUint(text, 10, 16)
	if err != nil {
		return 0, errors.New("the URL's port is out of range")
	}
	return uint16(n), nil
}

func target(tenant string, u *url.URL) dial.Target {
	p, _ := port(u)
	return dial.Target{Tenant: tenant, Host: u.Hostname(), Port: p, Channel: dial.Fetch, Scheme: u.Scheme}
}

func newHop(r *Request) (*hop, error) {
	method := r.Method
	if method == "" {
		method = http.MethodGet
	}
	if !httpguts.ValidHeaderFieldName(method) {
		return nil, &Error{Kind: BadRequest, Err: errors.New("invalid method")}
	}
	u, err := dial.ParseURL(r.URL)
	if err != nil {
		return nil, &Error{Kind: BadRequest, Err: err}
	}
	if err := usable(u); err != nil {
		e := &Error{Kind: BadRequest, Err: err}
		if errors.Is(err, errNotHTTP) && u.Scheme != "" {
			e.URL = u
		}
		return nil, e
	}
	header := make(http.Header, len(r.Header)+1)
	for name, values := range r.Header {
		for _, value := range values {
			if !httpguts.ValidHeaderFieldName(name) || !httpguts.ValidHeaderFieldValue(value) {
				return nil, &Error{Kind: BadRequest, Err: errors.New("invalid header")}
			}
			header.Add(name, value)
		}
	}
	if user := u.User; user != nil {
		u.User = nil
		if password, _ := user.Password(); header.Get("Authorization") == "" && user.Username()+password != "" {
			(&http.Request{Header: header}).SetBasicAuth(user.Username(), password)
		}
	}
	if len(header.Values("Accept")) == 0 {
		header.Set("Accept", "*/*")
	}
	h := &hop{url: u, method: method, header: header, host: header.Get("Host"), body: r.Body}
	if strings.EqualFold(h.host, r.VisitorHost) {
		h.host = ""
	}
	header.Del("Host")
	header.Del("Transfer-Encoding")
	for _, name := range dial.VisitorAddress {
		header.Del(name)
	}
	return h, nil
}

func (h *hop) next(status int, response http.Header, mode Redirect, budget *Budget) (bool, error) {
	method, body, gone := h.method, h.body, h.gone
	dropBody := false
	switch status {
	case 301, 302:
		dropBody = method == http.MethodPost
		if dropBody {
			method = http.MethodGet
		}
	case 303:
		dropBody = true
		if method != http.MethodHead {
			method = http.MethodGet
		}
	case 307, 308:
	default:
		h.why = "not a redirect"
		return false, nil
	}
	if dropBody {
		body, gone = nil, false
	}
	if gone {
		h.why = "the streamed body was sent already"
		return false, nil
	}
	locations := response.Values("Location")
	if len(locations) == 0 || !utf8.ValidString(locations[0]) {
		h.why = "no Location, or not UTF-8"
		return false, nil
	}
	to, err := dial.ParseURL(locations[0])
	if err != nil {
		h.why = "the Location does not parse"
		return false, nil
	}
	to = h.url.ResolveReference(to)
	to.User = nil
	if err := usable(to); err != nil && (!errors.Is(err, errNotHTTP) || to.Opaque == "" && to.Host == "") {
		h.why = "the Location has no host"
		return false, nil
	}

	previous := append(h.previous, h.url)
	switch {
	case mode == Manual:
		h.why = "redirect mode manual"
		return false, nil
	case mode == Fail:
		h.why = "redirect mode error"
		return false, &Error{Kind: BadRedirect, URL: h.url, Err: errRedirectMode}
	case budget == nil && len(previous) > 10, budget != nil && len(previous) >= 10:
		h.why = "too many redirects"
		return false, &Error{Kind: BadRedirect, URL: h.url, Err: errTooManyRedirects}
	}
	if budget != nil {
		if budget.Remaining == 0 {
			h.why = "over the subrequest budget"
			return false, overBudget(budget.Limit)
		}
		budget.Remaining--
	}
	if to.Scheme != "http" && to.Scheme != "https" {
		h.why = "a Location of another scheme"
		return false, &Error{Kind: BadRequest, URL: to, Err: errNotHTTP}
	}
	if dropBody {
		for _, name := range []string{"Content-Type", "Content-Length", "Content-Encoding"} {
			h.header.Del(name)
		}
	}
	if originOf(to) != originOf(h.url) {
		h.forget()
	}
	h.url, h.method, h.body, h.gone, h.previous = to, method, body, gone, previous
	h.why = "followed"
	return true, nil
}

var credentials = []string{"Authorization", "Cookie", "Cookie2", "Proxy-Authorization", "Www-Authenticate"}

func (h *hop) forget() {
	for _, name := range credentials {
		h.header.Del(name)
	}
	h.host = ""
	h.left = true
}
