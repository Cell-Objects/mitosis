package fetch

import (
	"net/netip"
	"net/url"
	"os"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/config"
)

type ProxyEnv struct {
	All, HTTP, HTTPS, No string
	CGI                  bool
}

func ProxyFromEnvironment() ProxyEnv { return proxyFrom(os.LookupEnv) }

func proxyFrom(lookup config.Source) ProxyEnv {
	first := func(names ...string) string {
		for _, name := range names {
			if v, ok := config.Raw(lookup, name); ok {
				return v
			}
		}
		return ""
	}
	_, cgi := config.Raw(lookup, "REQUEST_METHOD")
	return ProxyEnv{
		All: first("ALL_PROXY", "all_proxy"), HTTP: first("HTTP_PROXY", "http_proxy"),
		HTTPS: first("HTTPS_PROXY", "https_proxy"), No: first("NO_PROXY", "no_proxy"), CGI: cgi,
	}
}

func (e ProxyEnv) Usable() bool { return e.lookup() != nil }

func (e ProxyEnv) lookup() func(*url.URL) (*url.URL, error) {
	if e.CGI {
		return nil
	}
	all := proxyURL(e.All)
	forHTTP, forHTTPS := proxyURL(e.HTTP), proxyURL(e.HTTPS)
	if forHTTP == nil {
		forHTTP = all
	}
	if forHTTPS == nil {
		forHTTPS = all
	}
	if forHTTP == nil && forHTTPS == nil {
		return nil
	}
	no := noProxy(e.No)
	return func(u *url.URL) (*url.URL, error) {
		if no.contains(u.Hostname()) {
			return nil, nil
		}
		switch u.Scheme {
		case "http":
			return forHTTP, nil
		case "https":
			return forHTTPS, nil
		}
		return nil, nil
	}
}

func proxyURL(value string) *url.URL {
	if value == "" {
		return nil
	}
	if !strings.Contains(value, "://") {
		if strings.ContainsAny(value, "/?#") {
			return nil
		}
		value = "http://" + value
	}
	u, err := url.Parse(value)
	if err != nil || u.Host == "" || u.Opaque != "" {
		return nil
	}
	switch u.Scheme = strings.ToLower(u.Scheme); u.Scheme {
	case "http", "https", "socks4", "socks4a", "socks5", "socks5h":
	default:
		return nil
	}
	return &url.URL{Scheme: u.Scheme, User: u.User, Host: u.Host}
}

type noProxyList struct {
	nets  []netip.Prefix
	names []string
}

func noProxy(value string) noProxyList {
	var list noProxyList
	for _, part := range strings.Split(value, ",") {
		part = strings.TrimSpace(part)
		if prefix, err := netip.ParsePrefix(part); err == nil {
			list.nets = append(list.nets, prefix.Masked())
		} else if addr, err := netip.ParseAddr(part); err == nil && addr.Zone() == "" {
			list.nets = append(list.nets, netip.PrefixFrom(addr, addr.BitLen()))
		} else if part != "" {
			list.names = append(list.names, part)
		}
	}
	return list
}

func (l noProxyList) contains(host string) bool {
	if addr, err := netip.ParseAddr(host); err == nil && addr.Zone() == "" {
		for _, prefix := range l.nets {
			if prefix.Contains(addr) {
				return true
			}
		}
		return false
	}
	for _, name := range l.names {
		bare := strings.TrimPrefix(name, ".")
		switch {
		case name == "*", strings.EqualFold(host, bare):
			return true
		case len(host) > len(bare) && strings.EqualFold(host[len(host)-len(bare):], bare) && host[len(host)-len(bare)-1] == '.':
			return true
		}
	}
	return false
}
