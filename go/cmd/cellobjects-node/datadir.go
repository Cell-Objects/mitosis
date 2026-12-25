package main

import (
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"github.com/Cell-Objects/mitosis-go/go/internal/actor"
	"github.com/Cell-Objects/mitosis-go/go/internal/cli/common"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/node"
	policyoutcome "github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/peer"
)

const (
	lockFile   = "lock"
	nodeIDFile = "node-id"
)

var errUnstableNode = errors.New("fleet durability needs a stable node: set CELLOBJECTS_WATCH to a persistent " +
	"directory or CELLOBJECTS_NODE to a fixed name")

func refuseUnstableNode(env *common.Env) error {
	fleet, err := node.Durability(env.Lookup)
	if err != nil || !fleet {
		return err
	}
	if env.Setting("CELLOBJECTS_WATCH") == "" && env.Setting("CELLOBJECTS_NODE") == "" {
		return errUnstableNode
	}
	return nil
}

func lockDataDir(data string, private bool, hint string) (release func(), err error) {
	if private {
		if err := privateDir(data); err != nil {
			return nil, err
		}
	} else if err := os.MkdirAll(data, 0o700); err != nil {
		return nil, fmt.Errorf("the data directory %s cannot be made: %w", data, err)
	}
	path := filepath.Join(data, lockFile)
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return nil, fmt.Errorf("the data directory %s cannot be locked: %w", data, err)
	}
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = file.Close()
		if !errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, fmt.Errorf("the data directory %s cannot be locked: %w", data, err)
		}
		holder := "unknown"
		if pid, err := readSmall(path); err == nil && strings.TrimSpace(string(pid)) != "" {
			holder = strings.TrimSpace(string(pid))
			if _, err := strconv.ParseUint(holder, 10, 32); err != nil {
				holder = quoted(holder)
			}
		}
		return nil, fmt.Errorf("the data directory %s is in use by another cellobjects node (pid %s); %s", data, holder, hint)
	}
	if err := file.Truncate(0); err == nil {
		_, _ = file.WriteAt([]byte(strconv.Itoa(os.Getpid())+"\n"), 0)
	}
	return func() { _ = file.Close() }, nil
}

func privateDir(data string) error {
	if err := os.Mkdir(data, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
		return fmt.Errorf("the data directory %s cannot be made: %w", data, err)
	}
	info, err := os.Lstat(data)
	if err != nil {
		return fmt.Errorf("the data directory %s cannot be read: %w", data, err)
	}
	owner, ok := info.Sys().(*syscall.Stat_t)
	if !info.IsDir() || !ok || int(owner.Uid) != os.Geteuid() || info.Mode().Perm()&0o077 != 0 {
		return fmt.Errorf("the temporary data directory %s is not this user's own (a directory of mode 0700 "+
			"owned by uid %d); remove it, or set CELLOBJECTS_WATCH to the node's directory", data, os.Geteuid())
	}
	return nil
}

const pinLimit = 256

func readSmall(path string) ([]byte, error) {
	file, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return nil, err
	}
	defer func() { _ = file.Close() }()
	return io.ReadAll(io.LimitReader(file, pinLimit+1))
}

func quoted(text string) string {
	if len(text) > 128 {
		return strconv.Quote(text[:128]) + "..."
	}
	return strconv.Quote(text)
}

func nodeName(env *common.Env, data string, log *slog.Logger) (string, error) {
	path := filepath.Join(data, nodeIDFile)
	pin := policyoutcome.File(readSmall(path))
	if name := env.Setting("CELLOBJECTS_NODE"); name != "" {
		switch pin := pin.(type) {
		case policyoutcome.Found[[]byte]:
			held := strings.TrimSpace(string(pin.Value))
			if held == name {
				return name, nil
			}
			log.Warn("CELLOBJECTS_NODE differs from the name pinned in the data directory; the pin now records "+
				"CELLOBJECTS_NODE", "event", "node_id_pin_differs", "path", path, "pinned", quoted(held), "node", name)
		case policyoutcome.Absent[[]byte]:
		case policyoutcome.Failed[[]byte]:
			log.Warn("the name pinned in the data directory cannot be read; the pin now records CELLOBJECTS_NODE",
				"event", "node_id_pin_unreadable", "path", path, "node", name, logline.Error(pin.Err))
		}
		if err := pinNodeName(data, name); err != nil {
			log.Warn("CELLOBJECTS_NODE could not be pinned in the data directory; a start without it does not "+
				"run under this name", "event", "node_id_pin_unwritten", "path", path, "node", name, logline.Error(err))
		}
		return name, nil
	}
	switch pin := pin.(type) {
	case policyoutcome.Found[[]byte]:
		if held := strings.TrimSpace(string(pin.Value)); peer.ValidIdentity(held) {
			return held, nil
		}
		return "", fmt.Errorf("the pinned node name %s does not hold a node name (%s); set CELLOBJECTS_NODE to the "+
			"node's name, or remove the file to draw a new one", path, quoted(string(pin.Value)))
	case policyoutcome.Absent[[]byte]:
	case policyoutcome.Failed[[]byte]:
		return "", fmt.Errorf("the pinned node name %s cannot be read: %w; repair it, set CELLOBJECTS_NODE to the "+
			"node's name, or remove it to draw a new one", path, pin.Err)
	}
	name, err := actor.NewNodeSessionID(rand.Reader)
	if err != nil {
		return "", err
	}
	if err := pinNodeName(data, name); err != nil {
		return "", fmt.Errorf("the node name cannot be pinned in %s: %w", path, err)
	}
	return name, nil
}

func pinNodeName(data, name string) error {
	temporary := filepath.Join(data, nodeIDFile+".tmp")
	file, err := os.OpenFile(temporary, os.O_WRONLY|os.O_CREATE|os.O_TRUNC|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return err
	}
	_, err = file.WriteString(name + "\n")
	if err == nil {
		err = file.Sync()
	}
	if closed := file.Close(); err == nil {
		err = closed
	}
	if err == nil {
		err = os.Rename(temporary, filepath.Join(data, nodeIDFile))
	}
	if err != nil {
		_ = os.Remove(temporary)
		return err
	}
	directory, err := os.Open(data)
	if err != nil {
		return err
	}
	defer func() { _ = directory.Close() }()
	return directory.Sync()
}
