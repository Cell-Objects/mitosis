package dynamicworkers

import (
	"errors"
	"fmt"
)

func Check(name string, options []string) error {
	if len(options) == 0 {
		return nil
	}
	hint := ", which is not a supported worker_loaders option"
	switch options[0] {
	case "limits":
		hint = "; set limits in WorkerCode or getEntrypoint()"
	case "tails":
		hint = "; set tails in WorkerCode"
	case "allowExperimental":
		hint = ", which cellobjects does not support"
	}
	return fmt.Errorf("worker loader %s sets `%s`%s", name, options[0], hint)
}

const WhoseCode = "warning: `worker_loaders` runs loaded code in the process of this application. " +
	"Load code that you trust, such as your own model's. " +
	"Do not load code from strangers who may want to harm you: a fault in V8 would give it every secret and every object of the application."

var ErrPool = errors.New("binds Worker Loaders, which the engine pool does not run")
