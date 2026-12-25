package devcmd

import (
	"fmt"
	"unicode/utf8"
)

type pattern []globToken

type globKind uint8

const (
	globChar globKind = iota
	globAnyChar
	globAnySequence
	globAnyRecursive
	globWithin
	globExcept
)

type globToken struct {
	kind globKind
	char rune
	set  []runeRange
}

type runeRange struct{ first, last rune }

func (t globToken) contains(c rune) bool {
	for _, r := range t.set {
		if r.first <= c && c <= r.last {
			return true
		}
	}
	return false
}

func newPattern(text string) (pattern, error) {
	chars := []rune(text)
	tokens := pattern{}
	refused := func(position int, message string) (pattern, error) {
		return nil, fmt.Errorf("Pattern syntax error near position %d: %s", position, message)
	}
	const recursive = "recursive wildcards must form a single path component"
	for i := 0; i < len(chars); {
		switch chars[i] {
		case '?':
			tokens = append(tokens, globToken{kind: globAnyChar})
			i++
		case '*':
			start := i
			for i < len(chars) && chars[i] == '*' {
				i++
			}
			switch count := i - start; {
			case count > 2:
				return refused(start+2, "wildcards are either regular `*` or recursive `**`")
			case count == 1:
				tokens = append(tokens, globToken{kind: globAnySequence})
			case start > 0 && chars[start-1] != '/':
				return refused(start-1, recursive)
			case i < len(chars) && chars[i] != '/':
				return refused(i, recursive)
			default:
				if i < len(chars) {
					i++
				}
				if n := len(tokens); n < 2 || tokens[n-1].kind != globAnyRecursive {
					tokens = append(tokens, globToken{kind: globAnyRecursive})
				}
			}
		case '[':
			kind, first := globWithin, i+1
			if first < len(chars) && chars[first] == '!' {
				kind, first = globExcept, first+1
			}
			end := first + 1
			for end < len(chars) && chars[end] != ']' {
				end++
			}
			if end >= len(chars) {
				return refused(i, "invalid range pattern")
			}
			tokens = append(tokens, globToken{kind: kind, set: runeRanges(chars[first:end])})
			i = end + 1
		default:
			tokens = append(tokens, globToken{kind: globChar, char: chars[i]})
			i++
		}
	}
	return tokens, nil
}

func runeRanges(chars []rune) []runeRange {
	var set []runeRange
	for i := 0; i < len(chars); {
		if i+3 <= len(chars) && chars[i+1] == '-' {
			set = append(set, runeRange{chars[i], chars[i+2]})
			i += 3
		} else {
			set = append(set, runeRange{chars[i], chars[i]})
			i++
		}
	}
	return set
}

type globResult uint8

const (
	globMatch globResult = iota
	globMismatch
	globExhausted
)

func (p pattern) matches(path string) bool {
	return utf8.ValidString(path) && p.matchFrom(true, path) == globMatch
}

func (p pattern) matchFrom(afterSeparator bool, text string) globResult {
	for i, token := range p {
		if token.kind == globAnySequence || token.kind == globAnyRecursive {
			rest := p[i+1:]
			if result := rest.matchFrom(afterSeparator, text); result != globMismatch {
				return result
			}
			for text != "" {
				c, size := utf8.DecodeRuneInString(text)
				text = text[size:]
				if afterSeparator && c == '.' {
					return globMismatch
				}
				afterSeparator = c == '/'
				if token.kind == globAnyRecursive && !afterSeparator {
					continue
				}
				if token.kind == globAnySequence && afterSeparator {
					return globMismatch
				}
				if result := rest.matchFrom(afterSeparator, text); result != globMismatch {
					return result
				}
			}
			continue
		}
		if text == "" {
			return globExhausted
		}
		c, size := utf8.DecodeRuneInString(text)
		text = text[size:]
		literal := c == '/' || afterSeparator && c == '.'
		var matched bool
		switch token.kind {
		case globChar:
			matched = c == token.char
		case globAnyChar:
			matched = !literal
		case globWithin:
			matched = !literal && token.contains(c)
		case globExcept:
			matched = !literal && !token.contains(c)
		case globAnySequence, globAnyRecursive:
		}
		if !matched {
			return globMismatch
		}
		afterSeparator = c == '/'
	}
	if text == "" {
		return globMatch
	}
	return globMismatch
}
