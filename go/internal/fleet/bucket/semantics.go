package bucket

import (
	"fmt"
	"sort"
	"strings"
)

func checkConditions(op, key, etag string, opts GetOptions, token string) error {
	current := etag
	if current == "" {
		current = "*"
	}
	if opts.IfMatch != "" && opts.IfMatch != "*" && !etagListed(opts.IfMatch, current) {
		return &Error{Kind: KindPrecondition, Op: op, Key: key,
			Err: fmt.Errorf("%s does not match %s", current, opts.IfMatch)}
	}
	if opts.IfToken != "" && opts.IfToken != token {
		return &Error{Kind: KindPrecondition, Op: op, Key: key,
			Err: fmt.Errorf("token %s does not match %s", token, opts.IfToken)}
	}
	if opts.IfNoneMatch != "" && (opts.IfNoneMatch == "*" || etagListed(opts.IfNoneMatch, current)) {
		return &Error{Kind: KindNotModified, Op: op, Key: key,
			Err: fmt.Errorf("%s matches %s", current, opts.IfNoneMatch)}
	}
	return nil
}

func etagListed(list, etag string) bool {
	for _, candidate := range strings.Split(list, ",") {
		if strings.TrimSpace(candidate) == etag {
			return true
		}
	}
	return false
}

func paginate(opts ListOptions, next func(seek string) (Meta, bool, error)) (ListPage, error) {
	after := opts.Token
	if after == "" {
		after = opts.StartAfter
	}
	seek := opts.Prefix
	if after != "" && after >= seek {
		seek = after + "\x00"
	}
	var page ListPage
	entries := 0
	last := ""
	openGroup := ""
	for {
		meta, ok, err := next(seek)
		if err != nil {
			return ListPage{}, err
		}
		if !ok || !strings.HasPrefix(meta.Key, opts.Prefix) {
			return page, nil
		}
		seek = meta.Key + "\x00"
		group := ""
		if opts.Delimiter != "" {
			if at := strings.Index(meta.Key[len(opts.Prefix):], opts.Delimiter); at >= 0 {
				group = meta.Key[:len(opts.Prefix)+at+len(opts.Delimiter)]
			}
		}
		if group != "" && group == openGroup {
			last = meta.Key
			continue
		}
		if opts.Limit > 0 && entries == opts.Limit {
			page.NextToken = last
			return page, nil
		}
		entries++
		last = meta.Key
		openGroup = group
		if group != "" {
			page.Prefixes = append(page.Prefixes, group)
		} else {
			page.Objects = append(page.Objects, meta)
		}
	}
}

func sortedKeys(m map[string]string) []string {
	names := make([]string, 0, len(m))
	for name := range m {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}
