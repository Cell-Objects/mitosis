package fleetclock

import (
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"
)

type Answer struct {
	Ahead time.Duration
	Trip  time.Duration
}

func Measure(watchAtSend, watchAtArrival, held time.Duration, theirTime, myTime time.Time) (Answer, error) {
	whole := watchAtArrival - watchAtSend

	bSanityCheck := held >= 0 && held <= whole
	if !bSanityCheck {
		return Answer{}, errors.New("B says it held the question for longer than the whole trip took, or for less than nothing")
	}

	trip := whole - held

	theirTimeNow := theirTime.Add(trip / 2)

	ahead := theirTimeNow.Sub(myTime)

	return Answer{Ahead: ahead, Trip: trip}, nil
}

func Fastest(answers []Answer) (Answer, bool) {
	if len(answers) == 0 {
		return Answer{}, false
	}

	best := answers[0]

	for _, answer := range answers[1:] {
		if answer.Trip <= best.Trip {
			best = answer
		}
	}
	return best, true
}

const Keep = 5

const ClockMayBeOff = 50 * time.Millisecond

const (
	StrictRounds  = 60
	RoughMayBeOff = 800 * time.Millisecond
)

type Range struct {
	From, To time.Duration
}

func RangeOf(answer Answer, clockMayBeOff time.Duration) Range {
	mayBeOff := answer.Trip/2 + clockMayBeOff
	return Range{From: answer.Ahead - mayBeOff, To: answer.Ahead + mayBeOff}
}

func Agreement(ranges []Range, need int) (Range, bool) {
	var best Range
	most := 0

	for _, candidate := range ranges {
		common := candidate
		count := 0
		for _, other := range ranges {
			if other.From <= candidate.From && candidate.From <= other.To {
				count++
				common.To = min(common.To, other.To)
			}
		}
		narrower := common.To-common.From < best.To-best.From
		if count > most || (count == most && narrower) {
			best, most = common, count
		}
	}
	return best, most >= need
}

func Vote(answers []Answer, need int, mayBeOff time.Duration) (Range, bool) {
	best, ok := Agreement(rangesOf(answers, mayBeOff), need)
	if !ok {
		return Range{}, false
	}
	for mayBeOff > 0 {
		mayBeOff /= 2
		narrower, ok := Agreement(rangesOf(answers, mayBeOff), need)
		if !ok {
			break
		}
		best = narrower
	}
	return best, true
}

func rangesOf(answers []Answer, mayBeOff time.Duration) []Range {
	ranges := []Range{RangeOf(Answer{}, mayBeOff)}
	for _, answer := range answers {
		ranges = append(ranges, RangeOf(answer, mayBeOff))
	}
	return ranges
}

func Correction(agreed Range) time.Duration {
	return max(agreed.From, min(0, agreed.To))
}

const WarnAfter = time.Minute

type Clock struct {
	voted     bool
	rightTime time.Time
	watch     time.Duration
	lastSeen  time.Time
	disagreed int
}

func (c *Clock) Voted(watch time.Duration, myTime time.Time, agreed Range) {
	c.voted = true
	c.rightTime = myTime.Add(Correction(agreed))
	c.watch = watch
}

func (c *Clock) FirstMayBeOff() time.Duration {
	more := max(0, c.disagreed-StrictRounds)
	return min(ClockMayBeOff*time.Duration(1+more), RoughMayBeOff)
}

func (c *Clock) votedNow(watch time.Duration) (time.Time, bool) {
	if !c.voted {
		return time.Time{}, false
	}
	return c.rightTime.Add(watch - c.watch), true
}

const StandStillAtMost = time.Second

func (c *Clock) Now(watch time.Duration, myTime time.Time) time.Time {
	now, ok := c.votedNow(watch)
	if !ok {
		now = myTime
	}

	ahead := c.lastSeen.Sub(now)
	if ahead > 0 && ahead <= StandStillAtMost {
		now = c.lastSeen
	}
	c.lastSeen = now
	return now
}

func (c *Clock) CountsAlone(watch time.Duration) bool {
	return c.voted && watch-c.watch > WarnAfter
}

const DefaultClockVoters = 3

const mostClockVoters = 7

func ClockVoters(setting string) (int, error) {
	if setting == "" {
		return DefaultClockVoters, nil
	}
	voters, err := strconv.Atoi(setting)
	if err != nil || voters < 1 || voters > mostClockVoters {
		return 0, fmt.Errorf("CELLOBJECTS_CLOCK_VOTERS must be a number from 1 to %d, not %q", mostClockVoters, setting)
	}
	return voters, nil
}

func NeedToAgree(voters int) int {
	return voters/2 + 1
}

func (c *Clock) AlarmDue(at time.Time, watch time.Duration) bool {
	now, ok := c.votedNow(watch)
	return ok && !now.Before(at)
}

func (c *Clock) LogIfNoTime(log *slog.Logger, voters, answered int) {
	if c.voted {
		return
	}
	log.Error("THERE IS NO TIME, alarms are paused",
		"machines", voters, "must_agree", NeedToAgree(voters), "others_answered", answered,
		"help", "start the other machines, or set CELLOBJECTS_CLOCK_VOTERS to how many there are")
}
