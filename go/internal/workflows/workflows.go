package workflows

import (
	"errors"
	"fmt"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/scope"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/rustdebug"
)

func ClassOf(script string) string { return scope.WorkflowClass + "." + script }

func IsClass(class string) bool {
	return class != scope.WorkflowClass && scope.RuntimeClassOf(class) == scope.Workflow
}

type Binding struct {
	Name     string
	Workflow string
	Class    string
}

func Check(entries []Binding) error {
	workflowOf := map[string]string{}
	seen := map[string]bool{}
	for _, entry := range entries {
		if seen[entry.Workflow] {
			return errors.New("duplicate workflow name: " + rustdebug.String(entry.Workflow))
		}
		seen[entry.Workflow] = true
		if entry.Class == "" {
			return fmt.Errorf("workflow binding %s has no `class_name`", entry.Name)
		}
		if other, taken := workflowOf[entry.Class]; taken {
			return fmt.Errorf("workflows %s and %s both name the class %s; a class is one workflow, "+
				"so export a class for each (one can extend the other)",
				rustdebug.String(other), rustdebug.String(entry.Workflow), rustdebug.String(entry.Class))
		}
		workflowOf[entry.Class] = entry.Workflow
	}
	return nil
}

var ErrNoWorker = errors.New("config declares `workflows` without `main`; a workflow needs a Worker module to export its class")
