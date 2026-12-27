package node

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/cellcall"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/services/cron"
)

const (
	cronArmURL    = "https://cron.cellobjects.internal/arm"
	cronDisarmURL = "https://cron.cellobjects.internal/disarm"
)

const cronAttempts = 5

var cronBackoff = 500 * time.Millisecond

var cronArmWait = cronDisarmBudget

const (
	cronDisarmAttempts = 2
	cronDisarmBudget   = 5 * time.Second
)

func cronVars(crons []string) []*wire.Binding {
	vars := make([]*wire.Binding, 0, len(crons))
	for _, expression := range crons {
		vars = append(vars, &wire.Binding{Name: cron.ReservedClass, Value: expression})
	}
	return vars
}

func cronsOf(worker *wire.Worker) []string {
	var crons []string
	for _, v := range worker.GetVars() {
		if v.GetName() == cron.ReservedClass {
			crons = append(crons, v.GetValue())
		}
	}
	return crons
}

func (n *Node) armCrons(ctx context.Context) {
	app := n.first
	var armed, trying *generation
	attempt, next := 0, time.Time{}
	for {
		if n.cronRearm.Swap(false) {
			armed, trying = nil, nil
		}
		g := app.current.Load()
		if g != trying {
			trying, attempt, next = g, 0, time.Time{}
		}
		switch {
		case g == armed:
		case g == nil || len(cronsOf(g.primary.worker)) == 0:
			armed = g
		case time.Now().Before(next):
		default:
			app.loading.Lock()
			if app.current.Load() != g {
				app.loading.Unlock()
				continue
			}
			cell := cron.ReservedCell(g.primary.id())
			armDone := n.startArm(cell)
			app.loading.Unlock()
			began := time.Now()
			err := n.cronCall(ctx, cell, cronArmURL)
			if err == nil {
				n.cronArmed(cell)
			}
			n.endArm(armDone)
			traceCronCall(ctx, cell, cronArmURL, attempt, began, err)
			switch {
			case err == nil:
				app.log.Info("cron schedule armed", "event", "cron_armed", "cell", cell, "generation", g.id, "crons", cronsOf(g.primary.worker))
				armed = g
			case ctx.Err() != nil:
				return
			case attempt+1 >= cronAttempts:
				app.log.Error("cron schedule not armed", "event", "cron_arm_failed", "cell", cell, "generation", g.id,
					logline.Error(err), "retry_in", n.config.PollInterval.String())
				attempt, next = 0, time.Now().Add(n.config.PollInterval)
			default:
				app.log.Warn("cron arm failed, retrying", "event", "cron_arm_retry", "cell", cell, "attempt", attempt, logline.Error(err))
				next = time.Now().Add(cronBackoff << attempt)
				attempt++
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func (n *Node) startArm(cell string) chan struct{} {
	n.cronMu.Lock()
	defer n.cronMu.Unlock()
	done := make(chan struct{})
	n.cronArming, n.cronArmDone = cell, done
	return done
}

func (n *Node) endArm(done chan struct{}) {
	n.cronMu.Lock()
	defer n.cronMu.Unlock()
	if n.cronArmDone == done {
		n.cronArming, n.cronArmDone = "", nil
	}
	close(done)
}

func (n *Node) cronArmed(cell string) {
	n.cronMu.Lock()
	defer n.cronMu.Unlock()
	n.cronCell = cell
}

func (n *Node) disarmRemovedCrons(ctx context.Context, next *deployment) (disarmed bool) {
	keeps := func(cell string) bool {
		return len(cronsOf(next.primary.worker)) > 0 && cron.ReservedCell(next.primary.id()) == cell
	}
	n.cronMu.Lock()
	arming, armDone := n.cronArming, n.cronArmDone
	n.cronMu.Unlock()
	slow := ""
	if arming != "" && !keeps(arming) {
		wait := time.NewTimer(cronArmWait)
		select {
		case <-armDone:
		case <-wait.C:
			slow = arming
		case <-ctx.Done():
			wait.Stop()
			return false
		}
		wait.Stop()
	}
	n.cronMu.Lock()
	cell := n.cronCell
	n.cronMu.Unlock()
	if slow != "" {
		cell = slow
	}
	if cell == "" || keeps(cell) {
		return false
	}
	var err error
	for attempt := range cronDisarmAttempts {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return
			case <-time.After(500 * time.Millisecond):
			}
		}
		asking, cancel := context.WithTimeout(ctx, cronDisarmBudget)
		began := time.Now()
		err = n.cronCall(asking, cell, cronDisarmURL)
		cancel()
		traceCronCall(ctx, cell, cronDisarmURL, attempt, began, err)
		if err == nil {
			n.first.log.Info("cron schedule disarmed", "event", "cron_disarmed", "cell", cell)
			n.cronMu.Lock()
			if n.cronCell == cell {
				n.cronCell = ""
			}
			n.cronMu.Unlock()
			return true
		}
	}
	n.first.log.Error("cron schedule not disarmed", "event", "cron_disarm_failed", "cell", cell, logline.Error(err))
	return false
}

func (n *Node) rearmCrons() { n.cronRearm.Store(true) }

func (n *Node) callCron(ctx context.Context, cell, url string) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	response, err := n.cells.calls.Fetch(ctx, &cellcall.Call{Scope: cell, Method: http.MethodPost, URL: url, Header: http.Header{}})
	if err != nil {
		return err
	}
	response.Close()
	if response.Status < 200 || response.Status > 299 {
		return fmt.Errorf("the cron cell answered %s with status %d", url, response.Status)
	}
	return nil
}
