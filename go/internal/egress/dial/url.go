package dial

import (
	"errors"
	"net/url"
	"regexp"
)

var (
	urlParts = regexp.MustCompile(`(?s)^((?:[^:/?#]+:)?(?://[^/?#]*)?)([^?#]*)(\?[^#]*)?(#.*)?$`)
	percent  = regexp.MustCompile(`%([0-9A-Fa-f]{2})?`)
)

func ParseURL(text string) (*url.URL, error) {
	u, err := url.Parse(text)
	var stray url.EscapeError
	if errors.As(err, &stray) {
		parts := urlParts.FindStringSubmatch(text)
		u, err = url.Parse(parts[1] + literalPercent(parts[2]) + parts[3] + literalPercent(parts[4]))
	}
	if whole := (*url.Error)(nil); errors.As(err, &whole) {
		err = whole.Err
	}
	return u, err
}

func literalPercent(s string) string {
	return percent.ReplaceAllStringFunc(s, func(found string) string {
		if found == "%" {
			return "%25"
		}
		return found
	})
}
