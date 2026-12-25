package actor

import (
	"fmt"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
)

func (a *Actor) MissingDeadlines(most int) (first []core.Timer, count int) {
	for deadline := range a.state.Deadlines() {
		if deadline.Kind == core.DeadlineCellAlarm && a.preserving || a.timers.holds(deadline) {
			continue
		}
		if count++; len(first) < most {
			first = append(first, deadline.Timer())
		}
	}
	return first, count
}

const shownDeadlines = 10

type MissingReport struct {
	Count int      `json:"count"`
	First []string `json:"first"`
}

func (a *Actor) missingReport() *MissingReport {
	first, count := a.MissingDeadlines(shownDeadlines)
	if count == 0 {
		return nil
	}
	report := &MissingReport{Count: count}
	for _, timer := range first {
		report.First = append(report.First, fmt.Sprintf("%T%+v", timer, timer))
	}
	return report
}
