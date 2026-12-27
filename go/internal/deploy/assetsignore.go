package deploy

import (
	"errors"
	"path"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

const assetsIgnoreFile = ".assetsignore"

const privateByDefault = ".*\n!.well-known\n"

type ignoreRules []ignoreRule

type ignoreRule struct {
	parts  []string
	folder bool
	public bool
}

func readIgnoreRules(directory string) (ignoreRules, error) {
	own, err := outcome.Optional(readAssetDirective(directory, assetsIgnoreFile))
	if err != nil {
		return nil, err
	}
	if strings.Contains(own.Value, "\x00") {
		return nil, errors.New("asset directive " + joinPath(directory, assetsIgnoreFile) + " is not UTF-8 text")
	}
	return parseIgnoreRules(privateByDefault + strings.TrimPrefix(own.Value, "\uFEFF")), nil
}

func parseIgnoreRules(text string) (rules ignoreRules) {
	for line := range strings.Lines(strings.ToLower(text)) {
		line = strings.TrimRight(line, "\r\n")
		line = cutTrailingSpace(line)
		if strings.HasPrefix(line, "#") {
			continue
		}
		var rule ignoreRule
		line, rule.public = strings.CutPrefix(line, "!")
		line, rule.folder = strings.CutSuffix(line, "/")
		line, anchored := strings.CutPrefix(line, "/")
		if line == "" {
			continue
		}
		if !anchored && !strings.Contains(line, "/") {
			line = "**/" + line
		}
		rule.parts = strings.Split(strings.ReplaceAll(line, "[!", "[^"), "/")
		rules = append(rules, rule)
	}
	return rules
}

func cutTrailingSpace(line string) string {
	for {
		short := strings.TrimSuffix(strings.TrimSuffix(line, " "), "\t")
		if short == line || strings.HasSuffix(short, `\`) {
			return line
		}
		line = short
	}
}

func (rules ignoreRules) private(name string, folder bool) bool {
	parts := strings.Split(strings.ToLower(name), "/")
	for i := len(rules) - 1; i >= 0; i-- {
		if rule := rules[i]; (folder || !rule.folder) && fits(rule.parts, parts) {
			return !rule.public
		}
	}
	return false
}

func fits(pattern, name []string) bool {
	if len(pattern) == 0 {
		return len(name) == 0
	}
	if pattern[0] == "**" {
		if len(pattern) == 1 {
			return len(name) > 0
		}
		for skipped := range name {
			if fits(pattern[1:], name[skipped:]) {
				return true
			}
		}
		return false
	}
	if len(name) == 0 {
		return false
	}
	matched, err := path.Match(pattern[0], name[0])
	return err == nil && matched && fits(pattern[1:], name[1:])
}
