package deploy

import (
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

const _ = uint(cellscope.MaxClass - (len(WorkflowClass) + 1 + maxScriptNameBytes))

func IsReservedClass(class string) bool {
	return scope.RuntimeClassOf(class) != scope.NoRuntimeClass
}

func ReservedClassOf(cell string) (class string, ok bool) {
	if scope.RuntimeClassOfCell(cell) == scope.NoRuntimeClass {
		return "", false
	}
	class, _, _ = strings.Cut(cell, ":")
	return class, true
}

func OperatorHint(class string) string {
	if hint := scope.RuntimeClassOf(class).Operator(); hint != "" {
		return hint
	}
	return "reach it through its binding"
}
