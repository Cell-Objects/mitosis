package common

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/scope"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

func Apps(ctx context.Context, store *bucket.Store) ([]scope.App, error) {
	folders, err := store.CommonPrefixes(ctx, scope.AppsFolder)
	if bucket.KindOf(err) == bucket.KindPermissionDenied {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var apps []scope.App
	for _, folder := range folders {
		if app, err := scope.AppOf(strings.TrimPrefix(folder, scope.AppsFolder)); err == nil {
			apps = append(apps, app)
		}
	}
	slices.SortFunc(apps, func(a, b scope.App) int { return strings.Compare(a.String(), b.String()) })
	return apps, nil
}

func CheckApp(ctx context.Context, store *bucket.Store, app scope.App) error {
	fleet := Place(store, scope.App{})
	if above, inside, ok := scope.AppOfFolder(store.Prefix()); ok && inside == app {
		return &AppError{Text: fmt.Sprintf("%s is the folder of %s already: --bucket %s://%s/%s --app %[2]s", fleet, app, store.Scheme(), store.Name(), above)}
	}
	if there, err := isDeployed(ctx, store, app); there || bucket.KindOf(err) == bucket.KindPermissionDenied {
		return nil
	} else if err != nil {
		return err
	}
	apps, err := deployedApps(ctx, store, 20)
	if err != nil {
		return err
	}
	switch {
	case app != scope.App{}:
		return &AppError{Text: fmt.Sprintf("%s has no application %s; it has: %s", fleet, app, cmp.Or(apps, "none")), New: true, Apps: apps}
	case apps != "":
		return &AppError{Text: fleet + " has only applications of a shared node, and each has data of its own. Say with --app which one is meant: " + apps, Missing: true, Apps: apps}
	}
	return nil
}

type AppError struct {
	Text         string
	Missing, New bool
	Apps         string
}

func (e *AppError) Error() string { return e.Text }

func (e *Env) NoteOwn(ctx context.Context, store *bucket.Store, app scope.App) {
	if own := ownApplication(ctx, store, app); own != "" {
		e.Note("%s", own)
	}
}

func ownApplication(ctx context.Context, store *bucket.Store, app scope.App) string {
	if app != (scope.App{}) {
		return ""
	}
	apps, err := deployedApps(ctx, store, 3)
	if err != nil || apps == "" {
		return ""
	}
	return "this is the fleet's own application; for one of a shared node: --app " + apps
}

func isDeployed(ctx context.Context, store *bucket.Store, app scope.App) (bool, error) {
	_, found, err := outcome.Get(store.Lookup(ctx, app.Folder()+"deploy/current.json"))
	return found, err
}

func deployedApps(ctx context.Context, store *bucket.Store, most int) (string, error) {
	apps, err := Apps(ctx, store)
	var names []string
	for i, app := range apps {
		if len(names) == most || i == 5*most {
			if len(names) > 0 {
				names = append(names, "and more")
			}
			break
		}
		there, err := isDeployed(ctx, store, app)
		if err != nil && bucket.KindOf(err) != bucket.KindPermissionDenied {
			return "", err
		}
		if there {
			names = append(names, app.String())
		}
	}
	return strings.Join(names, ", "), err
}

func Place(store *bucket.Store, app scope.App) string {
	return store.Scheme() + "://" + store.Name() + "/" + store.Prefix() + app.Folder()
}
