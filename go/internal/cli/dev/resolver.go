package devcmd

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"

	"github.com/Cell-Objects/mitosis-go/go/internal/cli/common"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/config"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

const (
	nodeProgramVar  = "CELLOBJECTS_NODE_BIN"
	nodeProgramName = "cellobjects-node"
)

func NodeProgram(env *common.Env) (string, error) {
	return programResolver{getenv: env.Raw, self: os.Executable}.ResolveNode()
}

type NodeResolver interface {
	ResolveNode() (string, error)
}

type programResolver struct {
	getenv config.Source
	self   func() (string, error)
}

func (r programResolver) ResolveNode() (string, error) {
	if named := config.String(r.getenv, nodeProgramVar); named != "" {
		path, err := exec.LookPath(named)
		if err != nil {
			return "", fmt.Errorf("%s does not name a program: %w", nodeProgramVar, err)
		}
		return path, nil
	}
	self, err := r.self()
	if err != nil {
		return "", fmt.Errorf("locate the cellobjects executable: %w", err)
	}
	beside := filepath.Join(filepath.Dir(self), nodeProgramName)
	path, found, err := outcome.Get(outcome.File(exec.LookPath(beside)))
	if err != nil {
		return "", fmt.Errorf("the node program beside cellobjects cannot run: %w", err)
	}
	if found {
		return path, nil
	}
	if path, err = exec.LookPath(nodeProgramName); err != nil {
		return "", fmt.Errorf("no %s beside %s or on PATH; set %s to the node program: %w",
			nodeProgramName, self, nodeProgramVar, err)
	}
	return path, nil
}
