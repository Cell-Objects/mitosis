package devcmd

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/exec"
	"slices"
	"strings"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/egress/dial"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/config"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

const devBucketName = "cellobjects-dev"

var supervisedVariables = []string{
	"AWS_DEFAULT_REGION",
	"AWS_REGION",
	"CELLOBJECTS_ADDR",
	"CELLOBJECTS_ADVERTISE",
	"CELLOBJECTS_BUCKET",
	"CELLOBJECTS_CLOUD",
	"CELLOBJECTS_INTERNAL_ADDR",
	"CELLOBJECTS_TRUST_FORWARDED_HEADERS",
	"CELLOBJECTS_UNSAFE_PUBLIC_ADVERTISE",
	"S3_ENDPOINT",
}

type nodePlan struct {
	listener netip.AddrPort
	logs     bool
	database string
	runtime  string
	name     string
}

func (p nodePlan) arguments() []string {
	return []string{
		"--no-control-plane",
		"--bucket", devBucketName,
		"--listen", p.listener.String(),
		"--internal-listen", "127.0.0.1:0",
		"--trust-forwarded-headers",
	}
}

func (p nodePlan) environment(inherited []string, file config.File) []string {
	set := []string{
		"CELLOBJECTS_INTERNAL_DEV_STORE=" + p.database,
		"CELLOBJECTS_WATCH=" + p.runtime,
		"CELLOBJECTS_NODE=" + p.name,
	}
	if !p.logs {
		set = append(set, "RUST_LOG=error")
	}
	kept := slices.DeleteFunc(slices.Clone(inherited), func(entry string) bool {
		name, _, _ := strings.Cut(entry, "=")
		return slices.Contains(supervisedVariables, name)
	})
	var open []string
	if _, named := file[dial.ModeVar]; !named {
		open = []string{dial.ModeVar + "=open"}
	}
	return slices.Concat(open, kept, set)
}

type runningNode struct {
	*process
	internal string
	output   <-chan struct{}
}

func (s *supervisor) startNode(plan nodePlan) (*runningNode, error) {
	program, err := s.nodes.ResolveNode()
	if err != nil {
		return nil, err
	}
	settings := *s.env
	if err := settings.LoadFile(nil); err != nil {
		return nil, err
	}
	file := settings.File
	stdout, childStdout, err := os.Pipe()
	if err != nil {
		return nil, fmt.Errorf("start the local cellobjects node: %w", err)
	}
	command := exec.Command(program, plan.arguments()...)
	command.Env = plan.environment(s.environ(), file)
	command.Stdout = childStdout
	command.Stderr = s.env.Stderr
	child, err := spawn(command)
	_ = childStdout.Close()
	if err != nil {
		_ = stdout.Close()
		return nil, fmt.Errorf("start the local cellobjects node: %w", err)
	}
	origins := make(chan string, 1)
	output := make(chan struct{})
	go func() {
		defer close(output)
		defer close(origins)
		defer func() { _ = stdout.Close() }()
		s.readOutput(stdout, plan.logs, origins)
	}()
	node := &runningNode{process: child, output: output}

	select {
	case origin, announced := <-origins:
		if !announced {
			s.stopNode(node)
			return nil, errors.New("the local node exited before it announced its operator listener")
		}
		node.internal = origin
	case <-time.After(s.limits.announce):
		s.stopNode(node)
		return nil, errors.New("the local node did not announce its operator listener")
	}
	err = s.waitUntilReady(child, plan.listener)
	if trace.CLI.On() {
		trace.CLI.Event(context.Background(), "dev.node.start", slog.String("program", program),
			slog.Any("args", plan.arguments()), slog.String("name", plan.name), slog.String("internal", node.internal),
			slog.String("listener", plan.listener.String()), trace.Err(err))
	}
	if err != nil {
		s.stopNode(node)
		return nil, err
	}
	s.console.ready("http://" + plan.listener.String())
	return node, nil
}

func (s *supervisor) readOutput(stdout io.Reader, logs bool, origins chan<- string) {
	lines := bufio.NewReader(stdout)
	announced := false
	for {
		line, err := lines.ReadString('\n')
		if line == "" && err != nil {
			return
		}
		if text, ended := strings.CutSuffix(line, "\n"); ended {
			line = strings.TrimSuffix(text, "\r")
		}
		if origin, found := internalOrigin(line); found && !announced {
			announced = true
			origins <- origin
		}
		if logs || isErrorRecord(line) {
			s.console.log(line)
		}
		if err != nil {
			return
		}
	}
}

func internalOrigin(line string) (string, bool) {
	rest, found := strings.CutPrefix(line, "cellobjects internal listening on ")
	if !found {
		return "", false
	}
	address, _, found := strings.Cut(rest, " ")
	return "http://" + address, found
}

func loopbackClient(connect, whole time.Duration) *http.Client {
	return &http.Client{
		Timeout: whole,
		Transport: &http.Transport{
			DialContext:       (&net.Dialer{Timeout: connect}).DialContext,
			DisableKeepAlives: true,
		},
	}
}

func (s *supervisor) waitUntilReady(child *process, listener netip.AddrPort) error {
	client := loopbackClient(200*time.Millisecond, time.Second)
	host := listener.Addr()
	if host == netip.IPv4Unspecified() {
		host = netip.AddrFrom4([4]byte{127, 0, 0, 1})
	} else if host == netip.IPv6Unspecified() {
		host = netip.IPv6Loopback()
	}
	url := "http://" + netip.AddrPortFrom(host, listener.Port()).String() + "/.well-known/cellobjects/health"
	last := "the node did not answer"
	for range s.limits.readyAttempts {
		if child.hasExited() {
			return fmt.Errorf("the local cellobjects node exited during startup with %s", describeExit(child.command.ProcessState))
		}
		response, err := client.Get(url)
		if err != nil {
			last = "error sending request for url (" + url + ")"
		} else {
			_ = response.Body.Close()
			if isSuccess(response) {
				return nil
			}
			last = fmt.Sprintf("the readiness endpoint returned %d %s", response.StatusCode, http.StatusText(response.StatusCode))
		}
		child.waitFor(100 * time.Millisecond)
	}
	return fmt.Errorf("the local cellobjects node did not become ready: %s", last)
}

func isSuccess(response *http.Response) bool {
	return response.StatusCode >= 200 && response.StatusCode < 300
}

func (s *supervisor) stopNode(node *runningNode) {
	began := time.Now()
	preserved := node.internal != "" && s.requestShutdown(node.internal)
	if !preserved {
		node.terminate()
	}
	killed := !node.waitFor(s.limits.stop)
	if killed {
		node.kill()
	}
	<-node.output
	if trace.CLI.On() {
		trace.CLI.Event(context.Background(), "dev.node.stop", slog.Bool("preserve_accepted", preserved),
			slog.Bool("sigterm", !preserved), slog.Bool("killed", killed), trace.Dur(time.Since(began)))
	}
}

func (s *supervisor) requestShutdown(internal string) bool {
	request, err := http.NewRequestWithContext(context.Background(), http.MethodPost, internal+"/shutdown?handoff=preserve", nil)
	if err != nil {
		return false
	}
	if err := s.env.Authenticate(request); err != nil {
		return false
	}
	response, err := loopbackClient(0, 2*time.Second).Do(request)
	if err != nil {
		return false
	}
	_ = response.Body.Close()
	return isSuccess(response)
}
