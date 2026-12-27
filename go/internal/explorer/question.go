package explorer

import (
	"context"
	"errors"
	"fmt"

	"github.com/Cell-Objects/mitosis-go/go/internal/deploy"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/scope"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/cellscope"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

type Question struct {
	Class        string
	Object       string
	App          scope.App
	Script       string
	Table, After string
}

func (q Question) Check() error {
	switch {
	case !cellscope.ValidClass(q.Class):
		return &QuestionError{BadQuestion, fmt.Sprintf("a cell class must use ASCII letters, digits, and `_ - . $`, not %q", q.Class)}
	case deploy.IsReservedClass(q.Class):
		return &QuestionError{ReservedClass, q.Class + " is a class of the runtime and not of an app; " + deploy.OperatorHint(q.Class)}
	case q.Object == "":
		return &QuestionError{BadQuestion, "an object has a name or an id"}
	case q.App != scope.App{} && q.Script != "":
		return &QuestionError{BadQuestion, "give an app or a script, not both"}
	case q.After != "" && q.Table == "":
		return &QuestionError{BadQuestion, "a next page needs its table"}
	}
	return nil
}

func (e *Explorer) find(ctx context.Context, q Question) (View, error) {
	id, isID := scope.ParseObjectID(q.Object)
	if isID && (q.App == scope.App{} || id.InNamespace(q.App.Namespace("", q.Class))) {
		if view, err := e.lookAt(ctx, id, q); err != nil || view.State != None {
			return view, err
		}
	}
	noSuchID := View{Object: Object{Class: q.Class, ID: id.String()}, State: None, Complete: true}
	namespace, err := e.namespace(ctx, q)
	switch {
	case isID && errors.Is(err, ErrNothingDeployed), isID && err == nil && id.InNamespace(namespace):
		return noSuchID, nil
	case err != nil:
		return View{}, err
	}
	view, err := e.lookAt(ctx, scope.ObjectIDForName(namespace, q.Object), q)
	switch {
	case err != nil:
		return View{}, err
	case isID && view.State == None:
		return noSuchID, nil
	case view.Object.Name == "":
		view.Object.Name = q.Object
	}
	return view, nil
}

func (e *Explorer) namespace(ctx context.Context, q Question) (string, error) {
	switch {
	case q.App != scope.App{}:
		return q.App.Namespace("", q.Class), nil
	case q.Script != "":
		pointer, _, err := outcome.Get(e.pointer(ctx, scope.App{}))
		if err != nil {
			return "", err
		}
		return scope.NamespaceKey(pointer.ID(q.Script), q.Class), nil
	}
	live, found, err := outcome.Get(e.Live(ctx, scope.App{}))
	if err != nil {
		return "", err
	}
	if !found {
		return "", ErrNothingDeployed
	}
	script, there := live.ScriptOf[q.Class]
	switch {
	case there:
	case len(live.Broken) > 0:
		return "", fmt.Errorf("which script has the class %s cannot be read, so name the script: %w", q.Class, errors.Join(live.Broken...))
	default:
		script = live.Script
	}
	return scope.NamespaceKey(live.id(script), q.Class), nil
}
