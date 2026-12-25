package actor

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

const DefaultMailbox = 4096

var ErrStopped = errors.New("the cell actor has stopped")

type mailbox struct {
	queue            chan Message
	slots            chan struct{}
	stopped          chan struct{}
	guarded, started atomic.Bool
}

var ErrNotStarted = errors.New("the cell actor has not started: nothing may wait for it before the node's boot recovery ends")

func (m *mailbox) unstarted() error {
	if m.guarded.Load() && !m.started.Load() {
		return ErrNotStarted
	}
	return nil
}

func newMailbox(size int) *mailbox {
	return &mailbox{queue: make(chan Message, size), slots: make(chan struct{}, size), stopped: make(chan struct{})}
}

func (m *mailbox) reserve() error {
	select {
	case <-m.stopped:
		return ErrStopped
	case m.slots <- struct{}{}:
	}
	select {
	case <-m.stopped:
		<-m.slots
		return ErrStopped
	default:
		return nil
	}
}

func (m *mailbox) put(message Message) { m.queue <- message }

func (m *mailbox) tryPost(message Message) bool {
	select {
	case <-m.stopped:
		return false
	case m.slots <- struct{}{}:
	default:
		return false
	}
	select {
	case <-m.stopped:
		<-m.slots
		return false
	default:
	}
	m.put(message)
	return true
}

func (m *mailbox) post(message Message) error {
	if err := m.reserve(); err != nil {
		return err
	}
	m.put(message)
	return nil
}

type Runner struct {
	actor *Actor
	mail  *mailbox
}

func NewRunner(actor *Actor, mailboxSize int) (*Runner, *Handle) {
	if mailboxSize <= 0 {
		mailboxSize = DefaultMailbox
	}
	mail := newMailbox(mailboxSize)
	return &Runner{actor: actor, mail: mail}, newHandle(actor, mail)
}

func (r *Runner) Run(ctx context.Context) {
	r.mail.started.Store(true)
	env := r.actor.opts.Env
	jobs, stopJobs := context.WithCancel(ctx)
	defer stopJobs()
	var running sync.WaitGroup
	completions := make(chan Completed)
	var queue TimerQueue
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()

	carryOut := func(out Output) {
		for _, arm := range out.Timers {
			queue.Add(arm)
		}
		for _, job := range out.Jobs {
			running.Go(func() {
				done := job.Run(jobs)
				select {
				case completions <- done:
				case <-jobs.Done():
				}
			})
		}
		if at, armed := queue.Next(); armed {
			now := env.MonoMs()
			timer.Reset(timerFor(max(at, now) - now))
		} else {
			timer.Stop()
		}
	}

	carryOut(r.actor.Start())
	for ctx.Err() == nil {
		var input Input
		select {
		case <-ctx.Done():
			continue
		case message := <-r.mail.queue:
			<-r.mail.slots
			input = InputMessage{Message: message}
		case done := <-completions:
			input = InputCompleted{Completed: done}
		case <-timer.C:
			now := env.MonoMs()
			arm, due := queue.PopDue(now)
			if !due {
				next, _ := queue.Next()
				timer.Reset(timerFor(max(max(next, now)-now, 1)))
				continue
			}
			input = InputTimer{Arm: arm}
		}
		carryOut(r.actor.Step(input))
	}
	close(r.mail.stopped)
	stopJobs()
	running.Wait()
	r.actor.Close()
}
