package common

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/operator"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/config"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/shown"
)

type Env struct {
	Stdin            io.Reader
	Stdout, Stderr   io.Writer
	Getenv           func(string) string
	LookupEnv        func(string) (string, bool)
	Environ          func() []string
	Setenv           func(name, value string) error
	Unsetenv         func(name string) error
	Now              func() time.Time
	StdoutIsTerminal bool
	StderrIsTerminal bool
	OpenBucket       func(ctx context.Context, s Storage) (*bucket.Store, error)
	OpenOperator     func(ctx context.Context, s Storage, subject operator.Subject, scope string, name *string) (*operator.Reachable, error)
	File             config.File
	FilePath         string
}

func System() *Env {
	env := &Env{
		Stdin:            os.Stdin,
		Stdout:           os.Stdout,
		Stderr:           os.Stderr,
		Getenv:           os.Getenv,
		LookupEnv:        os.LookupEnv,
		Environ:          os.Environ,
		Setenv:           os.Setenv,
		Unsetenv:         os.Unsetenv,
		Now:              time.Now,
		StdoutIsTerminal: isTerminal(os.Stdout),
		StderrIsTerminal: isTerminal(os.Stderr),
		OpenBucket:       OpenBucket,
	}
	env.OpenOperator = env.openOperator
	return env
}

func isTerminal(file *os.File) bool {
	info, err := file.Stat()
	if err != nil || info.Mode()&os.ModeCharDevice == 0 {
		return false
	}
	null, err := os.Stat(os.DevNull)
	return err != nil || !os.SameFile(info, null)
}

func (e *Env) Note(format string, args ...any) {
	for i, arg := range args {
		switch arg.(type) {
		case Clean, int, uint64, float64:
		default:
			args[i] = shown.Line(fmt.Sprint(arg))
		}
	}
	_, _ = fmt.Fprintf(e.Stderr, format+"\n", args...)
}

func (e *Env) lookup(name string) (string, bool) {
	if value, set := e.environment(name); set {
		return value, true
	}
	value, set := e.File[name]
	return value, set
}

func (e *Env) Lookup(name string) (string, bool) { return e.lookup(name) }

func (e *Env) environment(name string) (string, bool) {
	if e.LookupEnv != nil {
		return e.LookupEnv(name)
	}
	value := e.Getenv(name)
	return value, value != ""
}

const ConfigVar = "CELLOBJECTS_CONFIG"

func (e *Env) LoadFile(args []string) error {
	path, set := e.environment(ConfigVar)
	for i, argument := range args {
		if argument != "--config" {
			continue
		}
		if i+1 == len(args) {
			return errors.New("--config requires a value")
		}
		path, set = args[i+1], true
	}
	if !set {
		return nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read the settings file: %w", err)
	}
	file, err := config.ParseFile(data)
	if err != nil {
		return fmt.Errorf("settings file %s: %w", path, err)
	}
	e.File, e.FilePath = file, path
	return nil
}

func (e *Env) Sets() []config.Set { return config.Sets(e.environment, e.File) }
