package devcmd

import (
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

type process struct {
	command *exec.Cmd
	exited  chan struct{}
	err     error
}

func spawn(command *exec.Cmd) (*process, error) {
	command.SysProcAttr = childAttributes()
	child := &process{command: command, exited: make(chan struct{})}
	started := make(chan error)
	go func() {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		err := command.Start()
		started <- err
		if err != nil {
			return
		}
		awaitExit(command)
		child.err = command.Wait()
		close(child.exited)
	}()
	if err := <-started; err != nil {
		return nil, err
	}
	return child, nil
}

func (p *process) hasExited() bool {
	select {
	case <-p.exited:
		return true
	default:
		return false
	}
}

func (p *process) waitFor(limit time.Duration) bool {
	select {
	case <-p.exited:
		return true
	case <-time.After(limit):
		return false
	}
}

func (p *process) terminate() { _ = p.command.Process.Signal(syscall.SIGTERM) }

func (p *process) kill() {
	_ = p.command.Process.Kill()
	<-p.exited
}

func describeExit(state *os.ProcessState) string {
	status, ok := state.Sys().(syscall.WaitStatus)
	if !ok || !status.Signaled() {
		return fmt.Sprintf("exit status: %d", state.ExitCode())
	}
	text := fmt.Sprintf("signal: %d", int(status.Signal()))
	if name := unix.SignalName(status.Signal()); name != "" {
		text += " (" + name + ")"
	}
	if status.CoreDump() {
		text += " (core dumped)"
	}
	return text
}
