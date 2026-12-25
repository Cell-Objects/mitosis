package main

import (
	"fmt"
	"log/slog"
	"os"
	"path/filepath"

	"github.com/Cell-Objects/mitosis-go/go/internal/cli/common"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

func startTrace(env *common.Env, log *slog.Logger, data, name string) (stop func()) {
	cfg := trace.FromEnv(env.Raw)
	path, stop := trace.Start(cfg, filepath.Join(data, "trace", "node.trace"), "node:"+name)
	if path != "" {
		log.Info("execution trace written to "+path, "event", "trace_started", "path", path,
			"max_mb", cfg.MaxBytes>>20)
	}
	return stop
}

func dataDir(env *common.Env) (data string, temporary bool, err error) {
	data = env.Setting("CELLOBJECTS_WATCH")
	if data == "" {
		data, temporary = filepath.Join(os.TempDir(), fmt.Sprintf("cellobjects-%d", os.Getpid())), true
	}
	data, err = filepath.Abs(data)
	return data, temporary, err
}
