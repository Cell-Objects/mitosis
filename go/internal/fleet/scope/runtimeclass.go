package scope

import (
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/services/cron"
	"github.com/Cell-Objects/mitosis-go/go/internal/services/kv"
	"github.com/Cell-Objects/mitosis-go/go/internal/services/queue"
)

type RuntimeClass int

const (
	NoRuntimeClass RuntimeClass = iota
	D1
	KV
	Queue
	Workflow
	Cron
)

var runtimeClasses = [...]struct {
	namespace string
	runs      bool
	operator  string
}{
	D1:       {namespace: d1NamespaceKey, operator: "use `cellobjects d1`"},
	KV:       {namespace: kvNamespaceKey, operator: "use `cellobjects kv`"},
	Queue:    {namespace: queueNamespaceKey, operator: "use `cellobjects queue`"},
	Workflow: {runs: true, operator: "use the workflow binding"},
	Cron:     {runs: true},
}

func RuntimeClassOf(class string) RuntimeClass {
	switch class {
	case D1Class:
		return D1
	case kv.ReservedClass:
		return KV
	case queue.ReservedClass:
		return Queue
	case WorkflowClass:
		return Workflow
	case cron.ReservedClass:
		return Cron
	}
	if strings.HasPrefix(class, WorkflowClass+".") {
		return Workflow
	}
	return NoRuntimeClass
}

func RuntimeClassOfCell(cell string) RuntimeClass {
	class, _, found := strings.Cut(cell, ":")
	if !found {
		return NoRuntimeClass
	}
	return RuntimeClassOf(class)
}

func (c RuntimeClass) Shared() bool { return runtimeClasses[c].namespace != "" }

func (c RuntimeClass) Runs() bool { return runtimeClasses[c].runs }

func (c RuntimeClass) Operator() string { return runtimeClasses[c].operator }
