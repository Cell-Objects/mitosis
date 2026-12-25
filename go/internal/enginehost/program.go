package enginehost

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"strings"
	"sync"
)

type Program struct {
	path   string
	file   *os.File
	sha256 string

	mu    sync.Mutex
	named os.FileInfo
}

type MismatchError struct{ Path, Got, Want string }

func (e *MismatchError) Error() string {
	return fmt.Sprintf("the engine program %s has SHA-256 %s, not %s", e.Path, e.Got, e.Want)
}

type ChangedError struct{ Path string }

func (e *ChangedError) Error() string {
	return fmt.Sprintf("the engine program %s changed while it was checked", e.Path)
}

func OpenProgram(path, want string) (*Program, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	p := &Program{path: path, file: file, sha256: strings.ToLower(want)}
	got, err := p.sum()
	if err == nil {
		p.named, err = file.Stat()
	}
	if err != nil {
		return nil, errors.Join(fmt.Errorf("read the engine program: %w", err), file.Close())
	}
	if p.sha256 == "" {
		p.sha256 = got
	}
	if got != p.sha256 {
		return nil, errors.Join(&MismatchError{Path: path, Got: got, Want: p.sha256}, file.Close())
	}
	return p, nil
}

func (p *Program) Path() string { return p.path }

func (p *Program) SHA256() string { return p.sha256 }

func (p *Program) Close() error { return p.file.Close() }

func (p *Program) sum() (string, error) {
	h := sha256.New()
	if _, err := io.Copy(h, io.NewSectionReader(p.file, 0, math.MaxInt64)); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

type look struct{ size, modified, changed int64 }

func (p *Program) look() (look, error) {
	info, err := p.file.Stat()
	if err != nil {
		return look{}, err
	}
	return look{size: info.Size(), modified: info.ModTime().UnixNano(), changed: changeTime(info)}, nil
}

func (p *Program) verify() (look, error) {
	before, err := p.look()
	if err != nil {
		return look{}, fmt.Errorf("look at the engine program to verify it: %w", err)
	}
	got, err := p.sum()
	if err != nil {
		return look{}, fmt.Errorf("read the engine program to verify it: %w", err)
	}
	if got != p.sha256 {
		return look{}, &MismatchError{Path: p.path, Got: got, Want: p.sha256}
	}
	return before, nil
}

func (p *Program) unchanged(since look) error {
	now, err := p.look()
	if err != nil {
		return fmt.Errorf("look at the engine program after its start: %w", err)
	}
	if now != since {
		return &ChangedError{Path: p.path}
	}
	return nil
}

func (p *Program) renamed() string {
	now, err := os.Stat(p.path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return ""
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	before := p.named
	p.named = now
	switch {
	case now == nil && before != nil:
		return "nothing: the file was removed"
	case now == nil || before != nil && os.SameFile(before, now):
		return ""
	}
	if own, err := p.file.Stat(); err != nil || os.SameFile(own, now) {
		return ""
	}
	return "another file"
}

func (p *Program) command() *exec.Cmd {
	path, files := p.executable()
	command := exec.Command(path)
	command.Args = []string{p.path}
	command.ExtraFiles = files
	return command
}
