package servicebindings

import (
	"context"

	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/ingress/cellcall"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

type Script interface {
	Name() string
	Services() []*wire.ServiceBinding
	Sibling(name string) Script
	Page(request *Request) outcome.Read[*cellcall.Response]
	Fetch(ctx context.Context, entrypoint *wire.Entrypoint, request *Request) (*cellcall.Response, error)
	Call(ctx context.Context, entrypoint *wire.Entrypoint, operation *wire.RpcOperation) ([]byte, error)
	Asset(ctx context.Context, request *Request) (*cellcall.Response, error)
}

const defaultExport = "default"

func target(caller Script, call *wire.ServiceTarget) (Script, *wire.Entrypoint, error) {
	switch to := call.GetTarget().(type) {
	case *wire.ServiceTarget_Binding:
		return behindBinding(caller, to.Binding)
	case *wire.ServiceTarget_OwnExport:
		export := to.OwnExport
		if export.GetName() == "" {
			return nil, nil, &Error{Kind: wire.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, Message: "the call names no export"}
		}
		return caller, &wire.Entrypoint{Name: export.GetName(), Props: export.GetProps()}, nil
	default:
		return nil, nil, &Error{Kind: wire.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, Message: "the call names neither a binding nor an export"}
	}
}

func behindBinding(caller Script, name string) (Script, *wire.Entrypoint, error) {
	for _, binding := range caller.Services() {
		if binding.GetName() != name {
			continue
		}
		script := caller.Sibling(binding.GetScript())
		if script == nil {
			return nil, nil, notFound("no service Worker for script " + binding.GetScript())
		}
		return script, entrypointOf(binding), nil
	}
	return nil, nil, notFound("script " + caller.Name() + " has no service binding " + name)
}

func entrypointOf(binding *wire.ServiceBinding) *wire.Entrypoint {
	name := defaultExport
	if binding.Entrypoint != nil {
		name = *binding.Entrypoint
	}
	return &wire.Entrypoint{Name: name, PropsJson: binding.GetPropsJson()}
}

func notFound(message string) error {
	return &Error{Kind: wire.ErrorKind_ERROR_KIND_NOT_FOUND, Message: message}
}
