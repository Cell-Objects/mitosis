package deploy

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/oserror"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

const pyodideVersion = "0.28.3"

const pythonDirectoryVariable = "CELLOBJECTS_PYTHON_RUNTIME_DIR"

type runtimeFile struct {
	name   string
	size   uint64
	sha256 string
}

func (f runtimeFile) verify(body []byte) bool {
	return uint64(len(body)) == f.size && hexDigest(body) == f.sha256
}

type pythonRuntime struct {
	baseURL        string
	files          []runtimeFile
	sentinelSHA256 string
	connect, stall time.Duration
}

var pinnedPyodide = pythonRuntime{
	baseURL: "https://cdn.jsdelivr.net/pyodide/v" + pyodideVersion + "/full/",
	files: []runtimeFile{
		{"pyodide.asm.js", 1_073_033, "b22e5831eade9ff10e6fe2c811c68688cd91f10154377b4f80debcf5bafa1e56"},
		{"pyodide.asm.wasm", 8_645_967, "5effb6a1a6cc4a1a85bec4622701aa797c031e1de923cbbaf2ad47abdc4ab325"},
		{"pyodide.mjs", 16_347, "635a6da3218fe4e5668da595acfe8b5ce77453d597d602f19a423dd250653441"},
		{"python_stdlib.zip", 2_416_866, "71fee17f88a6260ec8c9c7c063533ee59c021fdc88a1ce76247378d3c4a35f4c"},
		{"pyodide-lock.json", 109_732, "f6e6f42f451f42affbbcddb00e8c9a3278dcbf399f57aab9f3f568839a7ff4a6"},
	},
	sentinelSHA256: "d22ea2a6a2cb1afea8157d6e4570887a06e5af9e388c5f0fa5a984a8e9bb1021",
	connect:        30 * time.Second,
	stall:          60 * time.Second,
}

func (d Deployer) pythonRuntime() *pythonRuntime {
	if d.python != nil {
		return d.python
	}
	return &pinnedPyodide
}

func (r *pythonRuntime) sentinel(loader []byte) ([]byte, error) {
	_, rest, found := strings.Cut(string(loader), `"AGFzbQ`)
	if !found {
		return nil, errors.New("pyodide.mjs has no embedded sentinel")
	}
	text, _, found := strings.Cut(rest, `"`)
	if !found {
		return nil, errors.New("unterminated sentinel in pyodide.mjs")
	}
	program, err := base64.StdEncoding.Strict().DecodeString("AGFzbQ" + text)
	if err != nil {
		return nil, err
	}
	if hexDigest(program) != r.sentinelSHA256 {
		return nil, errors.New("pyodide.mjs carries an unexpected sentinel program")
	}
	return program, nil
}

func (d Deployer) pythonDirectory() (string, error) {
	if directory, set := d.env(pythonDirectoryVariable); set {
		return directory, nil
	}
	cache, set := d.env("XDG_CACHE_HOME")
	if !set {
		home, set := d.env("HOME")
		if !set {
			return "", errors.New("set CELLOBJECTS_PYTHON_RUNTIME_DIR to cache the Python runtime")
		}
		cache = joinPath(home, ".cache")
	}
	return joinPath(cache, "cellobjects/pyodide-"+pyodideVersion), nil
}

func (d Deployer) pythonRuntimeFiles(ctx context.Context) (map[string][]byte, error) {
	directory, err := d.pythonDirectory()
	if err != nil {
		return nil, err
	}
	runtime := d.pythonRuntime()
	files := map[string][]byte{}
	var missing []runtimeFile
	for _, file := range runtime.files {
		body, found, err := outcome.Get(outcome.File(os.ReadFile(joinPath(directory, file.name))))
		if err != nil {
			return nil, fmt.Errorf("read cached runtime %s: %w", file.name, err)
		}
		if found && file.verify(body) {
			files[file.name] = body
		} else {
			missing = append(missing, file)
		}
	}
	if len(missing) == 0 {
		return files, nil
	}
	if err := os.MkdirAll(directory, 0o777); err != nil {
		return nil, fmt.Errorf("create %s: %w", directory, oserror.Rust(err))
	}
	downloaded, err := runtime.download(ctx, missing)
	if err != nil {
		return nil, err
	}
	for i, file := range missing {
		if !file.verify(downloaded[i]) {
			return nil, fmt.Errorf("downloaded %s does not match Pyodide %s", file.name, pyodideVersion)
		}
		if err := storeFile(directory, file.name, downloaded[i]); err != nil {
			return nil, fmt.Errorf("store %s: %w", file.name, oserror.Rust(err))
		}
		files[file.name] = downloaded[i]
	}
	return files, nil
}

func storeFile(directory, name string, body []byte) error {
	staged, err := os.CreateTemp(directory, ".tmp")
	if err != nil {
		return err
	}
	_, err = staged.Write(body)
	if closed := staged.Close(); err == nil {
		err = closed
	}
	if err == nil {
		err = os.Rename(staged.Name(), filepath.Join(directory, name))
	}
	if err != nil {
		_ = os.Remove(staged.Name())
	}
	return err
}

func (r *pythonRuntime) download(ctx context.Context, files []runtimeFile) ([][]byte, error) {
	transport := &http.Transport{
		Proxy:               http.ProxyFromEnvironment,
		DialContext:         (&net.Dialer{Timeout: r.connect}).DialContext,
		TLSHandshakeTimeout: r.connect,
		ForceAttemptHTTP2:   true,
		DisableCompression:  true,
	}
	defer transport.CloseIdleConnections()
	bodies := make([][]byte, len(files))
	for i, file := range files {
		body, err := r.fetch(ctx, &http.Client{Transport: transport}, file)
		if err != nil {
			return nil, err
		}
		bodies[i] = body
	}
	return bodies, nil
}

func (r *pythonRuntime) fetch(ctx context.Context, client *http.Client, file runtimeFile) ([]byte, error) {
	url := r.baseURL + file.name
	failed := func(err error) error {
		return fmt.Errorf("download %s; to build offline, place the Pyodide %s files in %s: %w",
			url, pyodideVersion, pythonDirectoryVariable, err)
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	stalled := time.AfterFunc(r.stall, func() {
		cancel(fmt.Errorf("no data for %s", r.stall))
	})
	defer stalled.Stop()
	cause := func(err error) error {
		if reason := context.Cause(ctx); reason != nil {
			return reason
		}
		return err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, failed(err)
	}
	response, err := client.Do(request)
	if err != nil {
		return nil, failed(cause(err))
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode >= 400 {
		return nil, failed(errors.New("HTTP status " + response.Status))
	}
	body := make([]byte, 0, file.size)
	chunk := make([]byte, 64<<10)
	for {
		stalled.Reset(r.stall)
		n, err := response.Body.Read(chunk)
		if uint64(len(body)+n) > file.size {
			return nil, fmt.Errorf("%s is larger than the %d bytes of Pyodide %s", url, file.size, pyodideVersion)
		}
		body = append(body, chunk[:n]...)
		if outcome.Ended(err) {
			return body, nil
		}
		if err != nil {
			return nil, failed(cause(err))
		}
	}
}
