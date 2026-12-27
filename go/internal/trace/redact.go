package trace

import (
	"cmp"
	"net/url"
	"regexp"
	"slices"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/config"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/shown"
)

var secretWords = []string{
	"secret", "token", "password", "passwd", "authorization", "cookie", "signature",
	"credential", "hmac", "apikey", "accesskey", "privatekey", "signingkey", "sessionkey", "keyid",
	"peerkey", "fleetkey", "masterkey", "encryptionkey", "clientkey", "peerauth",
}

var secretMessages = map[string]map[string]bool{
	"R2RemoteBucket": {"endpoint": true, "bucket": true, "region": true},
}

func normal(name string) string {
	var b strings.Builder
	for i := 0; i < len(name); i++ {
		c := name[i]
		switch {
		case c == '_' || c == '-' || c == '.' || c == ' ':
		case c >= 'A' && c <= 'Z':
			b.WriteByte(c + 'a' - 'A')
		default:
			b.WriteByte(c)
		}
	}
	return b.String()
}

var registryNames, registryText = registrySecrets()

func namedValue(words string) *regexp.Regexp {
	return regexp.MustCompile(`(?i)("?[a-z0-9_.\-]*(?:` + words + `)[a-z0-9_.\-]*"?\s*[:=]\s*)` +
		`(?:(")(?:[^"\\]|\\.)*(")|\[redacted\]|[^&\s,;"}\]]+)`)
}

const valueHidden = `$1$2[redacted]$3`

func registrySecrets() ([]string, *regexp.Regexp) {
	var names, quoted []string
	for _, s := range config.Settings {
		if s.Secret && !s.Family {
			names = append(names, normal(s.Name))
			quoted = append(quoted, regexp.QuoteMeta(s.Name))
		}
	}
	slices.SortFunc(quoted, func(a, b string) int { return cmp.Compare(len(b), len(a)) })
	return names, namedValue(strings.Join(quoted, "|"))
}

func secretName(name string) bool {
	if len(name) < 4 {
		return false
	}
	n := normal(name)
	for _, w := range secretWords {
		if strings.Contains(n, w) {
			return true
		}
	}
	for _, r := range registryNames {
		if strings.Contains(n, r) {
			return true
		}
	}
	return false
}

func IsSecretName(name string) bool { return secretName(name) }

var Redacted any = redactedValue{}

type redactedValue struct{}

func (redactedValue) TraceSecret() {}

var secretText = namedValue(`secret|token|password|passwd|authorization|cookie|signature|credential|hmac|api[_\-]?key|` +
	`access[_\-]?key|private[_\-]?key|signing[_\-]?key|session[_\-]?key|key[_\-]?id`)

var bearer = regexp.MustCompile(`(?i)\b(bearer|basic)\s+[a-z0-9._~+/=\-]+`)

func redactText(s string) string {
	s = shown.Addresses(s)
	if strings.Contains(s, "%") {
		if decoded, err := url.QueryUnescape(s); err == nil && decoded != s {
			if redacted := redactNamed(shown.Addresses(decoded)); redacted != decoded {
				return redacted
			}
		}
	}
	return redactNamed(s)
}

func redactNamed(s string) string {
	if !mayHoldSecret(s) {
		return s
	}
	s = bearer.ReplaceAllString(s, `$1 [redacted]`)
	s = registryText.ReplaceAllString(s, valueHidden)
	return secretText.ReplaceAllString(s, valueHidden)
}

func mayHoldSecret(s string) bool {
	if len(s) < 6 {
		return false
	}
	lower := strings.ToLower(s)
	for _, w := range [...]string{"secret", "token", "pass", "auth", "cookie", "signature", "credential", "hmac", "key", "bearer", "basic"} {
		if strings.Contains(lower, w) {
			return true
		}
	}
	return registryText.MatchString(s)
}
