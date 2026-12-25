package deploy

import (
	"slices"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/scope"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/cellscope"
	"github.com/Cell-Objects/mitosis-go/go/internal/services/kv"
	"github.com/Cell-Objects/mitosis-go/go/internal/services/queue"
)

const (
	D1Class       = scope.D1Class
	WorkflowClass = scope.WorkflowClass
	KVClass       = kv.ReservedClass
	QueueClass    = queue.ReservedClass
)

const maxScriptNameBytes = 63

const _ = uint(cellscope.MaxCellScope - (len(WorkflowClass) + 1 + maxScriptNameBytes))

func ReservedClasses() []string { return []string{D1Class, WorkflowClass, KVClass, QueueClass} }

func WorkflowClassFor(scriptName string) string { return WorkflowClass + "." + scriptName }

func IsSharedReservedClass(class string) bool {
	return class == D1Class || class == KVClass || class == QueueClass
}

func IsWorkflowClass(class string) bool {
	rest, found := strings.CutPrefix(class, WorkflowClass)
	return found && strings.HasPrefix(rest, ".")
}

func IsReservedClass(class string) bool {
	return slices.Contains(ReservedClasses(), class) || IsWorkflowClass(class)
}

func ReservedClassOf(scope string) (class string, ok bool) {
	class, _, found := strings.Cut(scope, ":")
	if !found || !IsReservedClass(class) {
		return "", false
	}
	return class, true
}

func IsReservedScope(scope string) bool {
	_, reserved := ReservedClassOf(scope)
	return reserved
}

func OperatorHint(class string) string {
	switch {
	case class == D1Class:
		return "use `cellobjects d1`"
	case class == KVClass:
		return "use `cellobjects kv`"
	case class == QueueClass:
		return "use `cellobjects queue`"
	case IsWorkflowClass(class):
		return "use the workflow binding"
	}
	return "reach it through its binding"
}
