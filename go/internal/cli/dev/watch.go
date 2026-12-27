package devcmd

import (
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"

	"github.com/fsnotify/fsnotify"

	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

var ignoredDirectories = []string{
	".cache",
	".cellobjects",
	".git",
	".hg",
	".next",
	".nuxt",
	".parcel-cache",
	".pnpm-store",
	".svn",
	".turbo",
	".wrangler",
	".yarn",
	"bower_components",
	"coverage",
	"node_modules",
	"target",
}

func ignoredProjectPath(project, path string, ignored []pattern) bool {
	relative := path
	if path == project {
		relative = ""
	} else if rest, found := strings.CutPrefix(path, strings.TrimSuffix(project, "/")+"/"); found {
		relative = rest
	}
	for name := range strings.SplitSeq(relative, "/") {
		if slices.Contains(ignoredDirectories, name) {
			return true
		}
	}
	for candidate := relative; candidate != ""; {
		for _, p := range ignored {
			if p.matches(candidate) || p.matches(candidate+"/__cellobjects_watch_descendant__") {
				return true
			}
		}
		slash := strings.LastIndexByte(candidate, '/')
		candidate = candidate[:max(slash, 0)]
	}
	return false
}

func relevantProjectEvent(project string, event fsnotify.Event, ignored []pattern) bool {
	return event.Op&^fsnotify.Chmod != 0 && !ignoredProjectPath(project, event.Name, ignored)
}

type projectWatchers struct {
	all     []*projectWatcher
	changes chan struct{}
	failed  chan error
}

func watchProjects(projects []string, ignored []pattern) (*projectWatchers, error) {
	w := &projectWatchers{changes: make(chan struct{}, 1), failed: make(chan error, len(projects))}
	for _, project := range projects {
		one, err := watchProject(project, ignored, w.changes, w.failed)
		if err != nil {
			w.Close()
			return nil, err
		}
		w.all = append(w.all, one)
	}
	return w, nil
}

func (w *projectWatchers) Close() {
	for _, one := range w.all {
		_ = one.notify.Close()
	}
}

type projectWatcher struct {
	project string
	ignored []pattern
	notify  *fsnotify.Watcher
	changes chan<- struct{}
	failed  chan<- error
}

func watchProject(project string, ignored []pattern, changes chan<- struct{}, failed chan<- error) (*projectWatcher, error) {
	notify, err := fsnotify.NewWatcher()
	if err != nil {
		return nil, fmt.Errorf("create the project watcher: %w", err)
	}
	w := &projectWatcher{
		project: project,
		ignored: ignored,
		notify:  notify,
		changes: changes,
		failed:  failed,
	}
	if err := w.add(project, nil); err != nil {
		_ = notify.Close()
		return nil, fmt.Errorf("watch the project directory %s: %w", project, err)
	}
	go w.run()
	return w, nil
}

func (w *projectWatcher) run() {
	for {
		select {
		case event, open := <-w.notify.Events:
			if !open {
				w.failed <- errors.New("the project watcher stopped")
				return
			}
			if err := w.follow(event); err != nil {
				w.failed <- fmt.Errorf("watch the project directory: %w", err)
				return
			}
			if relevantProjectEvent(w.project, event, w.ignored) {
				select {
				case w.changes <- struct{}{}:
				default:
				}
			}
		case err, open := <-w.notify.Errors:
			if open && !errors.Is(err, fsnotify.ErrEventOverflow) {
				w.failed <- fmt.Errorf("watch the project directory: %w", err)
				return
			}
			if !open {
				w.failed <- errors.New("the project watcher stopped")
				return
			}
		}
	}
}

func (w *projectWatcher) follow(event fsnotify.Event) error {
	if event.Has(fsnotify.Rename) && event.Name != w.project {
		for _, watched := range w.notify.WatchList() {
			if watched == event.Name || strings.HasPrefix(watched, event.Name+"/") {
				_ = w.notify.Remove(watched)
			}
		}
	}
	if !event.Has(fsnotify.Create) {
		return nil
	}
	if err := w.add(event.Name, nil); errors.Is(err, syscall.ENOSPC) {
		return err
	}
	return nil
}

func (w *projectWatcher) add(path string, parents []fs.FileInfo) error {
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	if !info.IsDir() || ignoredProjectPath(w.project, path, w.ignored) ||
		slices.ContainsFunc(parents, func(parent fs.FileInfo) bool { return os.SameFile(parent, info) }) {
		return nil
	}
	if err := w.notify.Add(path); err != nil {
		if errors.Is(err, syscall.ENOSPC) {
			return fmt.Errorf("OS file watch limit reached. about [%s]: %w", path, err)
		}
		return fmt.Errorf("%s: %w", path, err)
	}
	entries, found, err := outcome.Get(outcome.File(os.ReadDir(path)))
	if err != nil {
		slog.Warn("project subtree could not be listed", "path", path, logline.Error(err))
		return nil
	}
	if !found {
		return nil
	}
	parents = append(parents[:len(parents):len(parents)], info)
	for _, entry := range entries {
		if !entry.IsDir() && entry.Type()&fs.ModeSymlink == 0 {
			continue
		}
		child := filepath.Join(path, entry.Name())
		if err := outcome.Removed(w.add(child, parents)); err != nil {
			return err
		}
	}
	return nil
}
