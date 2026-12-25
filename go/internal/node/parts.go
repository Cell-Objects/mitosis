package node

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"reflect"
	"slices"
	"sync"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/parts"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

type connections struct {
	parts.List
	without string

	mu      sync.Mutex
	sealed  bool
	renewed map[reflect.Type]bool
}

func eachEngine[T any](to *connections) {
	to.mu.Lock()
	defer to.mu.Unlock()
	if to.renewed == nil {
		to.renewed = map[reflect.Type]bool{}
	}
	to.renewed[reflect.TypeFor[T]()] = true
}

func (c *connections) open(set reflect.Type) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.sealed && !c.renewed[set] {
		panic(fmt.Sprintf("node: %v is connected after the start's report, so a part it lacks never stops the start (D56)", set))
	}
}

func newConnections(getenv func(string) (string, bool)) *connections {
	return &connections{without: testWithoutPart(getenv)}
}

func connect[T any](to *connections, set T) T {
	to.open(reflect.TypeFor[T]())
	if to.without != "" {
		set = takeOut(set, to.without)
	}
	to.Add(set)
	parts.Must(set)
	return set
}

func (c *connections) report(log *slog.Logger) {
	c.mu.Lock()
	c.sealed = true
	c.mu.Unlock()
	all := c.All()
	absent := []string{}
	for _, part := range all {
		if !part.Connected {
			absent = append(absent, part.ID())
		}
		if trace.Node.On() {
			trace.Node.Event(context.Background(), "node.part", slog.String("part", part.ID()), slog.Bool("required", part.Required),
				slog.Bool("connected", part.Connected), slog.String("why", part.Why))
		}
	}
	log.Info("the node's parts are connected", "event", "parts_connected", "connected", len(all)-len(absent), "absent", absent)
}

type connectedParts struct {
	Connected map[string][]string `json:"connected"`
	Absent    map[string]string   `json:"absent"`
}

func (c *connections) view() connectedParts {
	view := connectedParts{Connected: map[string][]string{}, Absent: map[string]string{}}
	for _, part := range c.All() {
		if part.Connected {
			view.Connected[part.Set] = append(view.Connected[part.Set], part.Name)
		} else {
			view.Absent[part.ID()] = part.Why
		}
	}
	for _, set := range slices.Collect(maps.Keys(view.Connected)) {
		slices.Sort(view.Connected[set])
	}
	return view
}
