package cron

import (
	"strconv"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/alarm"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/rustdebug"
	"github.com/Cell-Objects/mitosis-go/go/internal/services/wake"
)

const ReservedClass = ".cron"

func ReservedCell(scriptName string) string {
	return ReservedClass + ":" + scriptName
}

const maxLookaheadDays = 146_097

type cronField struct {
	name     string
	min, max uint32
	names    []string
}

var (
	cronMinute     = cronField{name: "minute", min: 0, max: 59}
	cronHour       = cronField{name: "hour", min: 0, max: 23}
	cronDayOfMonth = cronField{name: "day of month", min: 1, max: 31}
	cronMonth      = cronField{name: "month", min: 1, max: 12, names: []string{
		"jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec",
	}}
	cronDayOfWeek = cronField{name: "day of week", min: 1, max: 7, names: []string{
		"sun", "mon", "tue", "wed", "thu", "fri", "sat",
	}}
)

type Cron struct {
	text       string
	minute     uint64
	hour       uint32
	month      uint16
	dayOfMonth dayOfMonthRule
	dayOfWeek  dayOfWeekRule
}

func (c Cron) Text() string { return c.text }

type dayOfMonthKind uint8

const (
	cronDomAll dayOfMonthKind = iota
	cronDomDays
	cronDomLast
	cronDomLastOffset
	cronDomLastWeekday
	cronDomLastOffsetWeekday
	cronDomClosestWeekday
)

type dayOfMonthRule struct {
	kind dayOfMonthKind
	arg  uint32
}

type dayOfWeekKind uint8

const (
	cronDowAll dayOfWeekKind = iota
	cronDowDays
	cronDowLast
	cronDowNth
)

type dayOfWeekRule struct {
	kind dayOfWeekKind
	day  uint32
	nth  uint32
}

type CronError struct {
	Expression string
	Message    string
}

func (e CronError) Error() string {
	return "cron expression " + rustDebugString(e.Expression) + ": " + e.Message
}

func Parse(expression string) (Cron, error) {
	fail := func(message string) (Cron, error) {
		return Cron{}, CronError{Expression: expression, Message: message}
	}
	fields := strings.Fields(expression)
	if len(fields) != 5 {
		return fail("expected 5 fields (minute hour day-of-month month day-of-week), found " +
			strconv.Itoa(len(fields)))
	}
	minute, msg := parseField(fields[0], &cronMinute)
	if msg != "" {
		return fail(msg)
	}
	hour, msg := parseField(fields[1], &cronHour)
	if msg != "" {
		return fail(msg)
	}
	dayOfMonth, msg := parseDayOfMonth(fields[2])
	if msg != "" {
		return fail(msg)
	}
	month, msg := parseField(fields[3], &cronMonth)
	if msg != "" {
		return fail(msg)
	}
	dayOfWeek, msg := parseDayOfWeek(fields[4])
	if msg != "" {
		return fail(msg)
	}
	return Cron{
		text:       strings.TrimSpace(expression),
		minute:     minute,
		hour:       uint32(hour),
		month:      uint16(month),
		dayOfMonth: dayOfMonth,
		dayOfWeek:  dayOfWeek,
	}, nil
}

func parseDayOfMonth(text string) (dayOfMonthRule, string) {
	if text == "*" {
		return dayOfMonthRule{kind: cronDomAll}, ""
	}
	if rest, ok := strings.CutPrefix(text, "L"); ok {
		switch rest {
		case "":
			return dayOfMonthRule{kind: cronDomLast}, ""
		case "W":
			return dayOfMonthRule{kind: cronDomLastWeekday}, ""
		}
		digits, weekday := strings.CutSuffix(rest, "W")
		offsetText, ok := strings.CutPrefix(digits, "-")
		if !ok {
			return dayOfMonthRule{}, "day of month field has an unreadable `L` form in " + rustDebugString(text)
		}
		offset, ok := parseDigits(offsetText)
		if !ok {
			return dayOfMonthRule{}, "day of month field has a non-numeric `L` offset in " + rustDebugString(text)
		}
		if offset < 1 || offset > 30 {
			return dayOfMonthRule{}, "day of month field has an `L` offset " + utoa(offset) + " outside 1-30"
		}
		if weekday {
			return dayOfMonthRule{kind: cronDomLastOffsetWeekday, arg: offset}, ""
		}
		return dayOfMonthRule{kind: cronDomLastOffset, arg: offset}, ""
	}
	if day, ok := strings.CutSuffix(text, "W"); ok {
		target, msg := parseValue(day, &cronDayOfMonth)
		if msg != "" {
			return dayOfMonthRule{}, msg
		}
		return dayOfMonthRule{kind: cronDomClosestWeekday, arg: target}, ""
	}
	bits, msg := parseField(text, &cronDayOfMonth)
	if msg != "" {
		return dayOfMonthRule{}, msg
	}
	return dayOfMonthRule{kind: cronDomDays, arg: uint32(bits)}, ""
}

func parseDayOfWeek(text string) (dayOfWeekRule, string) {
	if text == "*" {
		return dayOfWeekRule{kind: cronDowAll}, ""
	}
	if text == "L" {
		return dayOfWeekRule{kind: cronDowDays, day: 1 << 6}, ""
	}
	if day, ok := strings.CutSuffix(text, "L"); ok {
		value, msg := parseValue(day, &cronDayOfWeek)
		if msg != "" {
			return dayOfWeekRule{}, msg
		}
		return dayOfWeekRule{kind: cronDowLast, day: value - 1}, ""
	}
	if day, nthText, ok := strings.Cut(text, "#"); ok {
		value, msg := parseValue(day, &cronDayOfWeek)
		if msg != "" {
			return dayOfWeekRule{}, msg
		}
		nth, ok := parseDigits(nthText)
		if !ok {
			return dayOfWeekRule{}, "day of week field has a non-numeric `#` count in " + rustDebugString(text)
		}
		if nth < 1 || nth > 5 {
			return dayOfWeekRule{}, "day of week field has a `#` count " + utoa(nth) + " outside 1-5"
		}
		return dayOfWeekRule{kind: cronDowNth, day: value - 1, nth: nth}, ""
	}
	bits, msg := parseField(text, &cronDayOfWeek)
	if msg != "" {
		return dayOfWeekRule{}, msg
	}
	return dayOfWeekRule{kind: cronDowDays, day: uint32(uint8(bits >> 1))}, ""
}

func parseField(text string, field *cronField) (uint64, string) {
	if text == "" {
		return 0, field.name + " field is empty"
	}
	var bits uint64
	items := strings.Split(text, ",")
	for _, item := range items {
		if len(items) > 1 && strings.TrimSpace(item) == "*" {
			return 0, field.name + " field has a `*` inside a list in " + rustDebugString(text) +
				"; write `*` alone, or list the values"
		}
		itemBits, msg := parseItem(item, field)
		if msg != "" {
			return 0, msg
		}
		bits |= itemBits
	}
	return bits, ""
}

func parseItem(item string, field *cronField) (uint64, string) {
	spec, step := item, uint32(1)
	if before, stepText, ok := strings.Cut(item, "/"); ok {
		parsed, ok := parseDigits(stepText)
		if !ok {
			return 0, field.name + " field has a non-numeric step in " + rustDebugString(item)
		}
		if parsed == 0 || parsed > field.max-field.min {
			return 0, field.name + " field has a step " + utoa(parsed) + " outside 1-" +
				utoa(field.max-field.min) + " in " + rustDebugString(item)
		}
		spec, step = before, parsed
	}
	var first, last uint32
	if spec == "*" {
		first, last = field.min, field.max
	} else if from, to, ok := strings.Cut(spec, "-"); ok {
		var msg string
		if first, msg = parseValue(from, field); msg != "" {
			return 0, msg
		}
		if last, msg = parseValue(to, field); msg != "" {
			return 0, msg
		}
	} else {
		value, msg := parseValue(spec, field)
		if msg != "" {
			return 0, msg
		}
		first, last = value, value
		if step != 1 {
			last = field.max
		}
	}
	if first > last {
		return 0, field.name + " field has a descending range in " + rustDebugString(item) +
			"; cellobjects does not wrap a range around the end of a field"
	}
	var bits uint64
	for value := first; value <= last; value += step {
		bits |= 1 << value
	}
	return bits, ""
}

func parseDigits(text string) (uint32, bool) {
	if text == "" || !arith.AllDigits(text) {
		return 0, false
	}
	value, err := strconv.ParseUint(text, 10, 32)
	return uint32(value), err == nil
}

func parseValue(text string, field *cronField) (uint32, string) {
	text = strings.TrimSpace(text)
	for index, name := range field.names {
		if arith.ASCIIEqualFold(name, text) {
			return field.min + uint32(index), ""
		}
	}
	value, ok := parseDigits(text)
	if !ok {
		if len(field.names) == 0 {
			return 0, field.name + " field has a non-numeric value " + rustDebugString(text)
		}
		return 0, field.name + " field has a value " + rustDebugString(text) +
			" that is neither a number nor a name"
	}
	if value < field.min || value > field.max {
		return 0, field.name + " field has " + utoa(value) + " outside " +
			utoa(field.min) + "-" + utoa(field.max)
	}
	return value, ""
}

func utoa(value uint32) string { return strconv.FormatUint(uint64(value), 10) }

func rustDebugString(text string) string { return rustdebug.String(text) }

func Matches(cron *Cron, atMs int64) bool {
	minutes := arith.DivEuclidI64(atMs, 60_000)
	day := arith.DivEuclidI64(minutes, 1440)
	time := arith.RemEuclidI64(minutes, 1440)
	return dayMatches(cron, day) &&
		cron.hour&(1<<uint(time/60)) != 0 &&
		cron.minute&(1<<uint(time%60)) != 0
}

func dayMatches(cron *Cron, day int64) bool {
	year, month, dayOfMonth := wake.CivilFromDays(day)
	if cron.month&(1<<month) == 0 {
		return false
	}
	dayOfWeek := uint32(arith.RemEuclidI64(day+4, 7))
	last := daysInMonth(year, month)
	domAll := cron.dayOfMonth.kind == cronDomAll
	dowAll := cron.dayOfWeek.kind == cronDowAll
	switch {
	case domAll && dowAll:
		return true
	case dowAll:
		return dayOfMonthMatches(cron.dayOfMonth, dayOfMonth, dayOfWeek, last)
	case domAll:
		return dayOfWeekMatches(cron.dayOfWeek, dayOfMonth, dayOfWeek, last)
	default:
		return dayOfMonthMatches(cron.dayOfMonth, dayOfMonth, dayOfWeek, last) ||
			dayOfWeekMatches(cron.dayOfWeek, dayOfMonth, dayOfWeek, last)
	}
}

func isWeekend(dayOfWeek uint32) bool {
	return dayOfWeek == 0 || dayOfWeek == 6
}

func daysInMonth(year int64, month uint32) uint32 {
	switch month {
	case 1, 3, 5, 7, 8, 10, 12:
		return 31
	case 4, 6, 9, 11:
		return 30
	default:
		if year%4 == 0 && (year%100 != 0 || year%400 == 0) {
			return 29
		}
		return 28
	}
}

func dayOfMonthMatches(field dayOfMonthRule, day, weekday, last uint32) bool {
	switch field.kind {
	case cronDomAll:
		return true
	case cronDomDays:
		return field.arg&(1<<day) != 0
	case cronDomLast:
		return day == last
	case cronDomLastOffset:
		return day+field.arg == last
	case cronDomLastWeekday:
		return (!isWeekend(weekday) && day == last) || (weekday == 5 && last-day < 3)
	case cronDomLastOffsetWeekday:
		target := day + field.arg
		return (!isWeekend(weekday) && target == last) ||
			(weekday == 1 && target > last && target-last < 3) ||
			(weekday == 5 && target+1 == last)
	case cronDomClosestWeekday:
		target := field.arg
		return (!isWeekend(weekday) && day == target) ||
			(weekday == 1 && day > 1 && day-1 == target) ||
			(weekday == 1 && day == 3 && target == 1) ||
			(weekday == 5 && day+1 == target) ||
			(weekday == 5 && day+2 == target && target == last)
	default:
		return false
	}
}

func dayOfWeekMatches(field dayOfWeekRule, day, weekday, last uint32) bool {
	switch field.kind {
	case cronDowAll:
		return true
	case cronDowDays:
		return field.day&(1<<weekday) != 0
	case cronDowLast:
		return weekday == field.day && day+7 > last
	case cronDowNth:
		return weekday == field.day && (day-1)/7+1 == field.nth
	default:
		return false
	}
}

func NextAfter(cron *Cron, afterMs int64) (nextMs int64, ok bool) {
	start := arith.DivEuclidI64(afterMs, 60_000) + 1
	time := arith.RemEuclidI64(start, 1440)
	day := arith.DivEuclidI64(start, 1440)
	for range maxLookaheadDays {
		if dayMatches(cron, day) {
			if found, ok := nextTimeOfDay(cron, time); ok {
				return (day*1440 + found) * 60_000, true
			}
		}
		time = 0
		day++
	}
	return 0, false
}

func nextTimeOfDay(cron *Cron, from int64) (int64, bool) {
	hour, minute := from/60, from%60
	for hour < 24 {
		if cron.hour&(1<<uint(hour)) != 0 {
			for minute < 60 {
				if cron.minute&(1<<uint(minute)) != 0 {
					return hour*60 + minute, true
				}
				minute++
			}
		}
		hour++
		minute = 0
	}
	return 0, false
}

func NextAcross(crons []Cron, afterMs int64) (nextMs int64, ok bool) {
	for i := range crons {
		next, found := NextAfter(&crons[i], afterMs)
		if found && (!ok || next < nextMs) {
			nextMs, ok = next, true
		}
	}
	return nextMs, ok
}

func Matching(crons []Cron, atMs int64) []int {
	matching := []int{}
	for i := range crons {
		if Matches(&crons[i], atMs) {
			matching = append(matching, i)
		}
	}
	return matching
}

func CronRearm(nextMs, retryMs *int64) (atMs int64, ok bool) {
	switch {
	case nextMs != nil && retryMs != nil:
		return min(*nextMs, *retryMs), true
	case nextMs != nil:
		return *nextMs, true
	case retryMs != nil:
		return *retryMs, true
	default:
		return 0, false
	}
}

type Plan struct {
	Matching   []int
	ArmAt      *int64
	ArmIsRetry bool
}

func PlanFor(crons []Cron, firedMs *int64, nowMs, retry int64, failed bool) Plan {
	matching := []int{}
	if firedMs != nil {
		matching = Matching(crons, *firedMs)
	}
	var next *int64
	if at, ok := NextAcross(crons, nowMs); ok {
		next = &at
	}
	var retryAt *int64
	if failed {
		if at, ok := alarm.AlarmRetry(nowMs, retry, retry, true); ok {
			retryAt = &at
		}
	}
	var armAt *int64
	if at, ok := CronRearm(next, retryAt); ok {
		armAt = &at
	}
	armIsRetry := armAt != nil && (next == nil || *armAt < *next)
	return Plan{Matching: matching, ArmAt: armAt, ArmIsRetry: armIsRetry}
}
