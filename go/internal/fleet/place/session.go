package place

import (
	"errors"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/peer"
)

type Session struct {
	node string
	run  Run
}

var errNotASession = errors.New("a session is a node's name and a run")

func NewSession(node string, run Run) (Session, error) {
	if !peer.ValidIdentity(node) || run.IsZero() {
		return Session{}, errNotASession
	}
	return Session{node: node, run: run}, nil
}

func ParseSession(text string) (session Session, ok bool) {
	node, run, found := strings.Cut(text, "/")
	if !found {
		return Session{}, false
	}
	parsed, err := ParseRun(run)
	if err != nil {
		return Session{}, false
	}
	session, err = NewSession(node, parsed)
	return session, err == nil
}

func (s Session) Node() string { return s.node }

func (s Session) Run() Run { return s.run }

func (s Session) IsZero() bool { return s.node == "" && s.run.IsZero() }

func (s Session) String() string {
	if s.IsZero() {
		return ""
	}
	return s.node + "/" + s.run.String()
}
