package scope

import (
	"crypto/hmac"
	"crypto/sha256"
	"fmt"
	"hash"
	"strconv"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/tenancy"
	"github.com/Cell-Objects/mitosis-go/go/internal/services/kv"
	"github.com/Cell-Objects/mitosis-go/go/internal/services/queue"
)

type App struct{ key string }

const AppsFolder = "tenants/"

func AppOf(key string) (App, error) {
	if !tenancy.ValidKey(key) {
		return App{}, fmt.Errorf("%q is not the id of an app, such as chat-2, or of a customer's app, such as anna.chat-2", key)
	}
	return App{key}, nil
}

func (a App) String() string { return a.key }

func (a App) Folder() string {
	if a.key == "" {
		return ""
	}
	return AppsFolder + a.key + "/"
}

func AppOfFolder(prefix string) (fleet string, app App, ok bool) {
	at := strings.LastIndex(prefix, AppsFolder)
	if at < 0 || at > 0 && prefix[at-1] != '/' {
		return "", App{}, false
	}
	app, err := AppOf(strings.TrimSuffix(prefix[at+len(AppsFolder):], "/"))
	return prefix[:at], app, err == nil
}

func ValidResourceName(name string) bool {
	return name != "" && len(name) <= 64 && name[0] != '-' && !strings.ContainsFunc(name, func(c rune) bool {
		return c != '_' && c != '-' && (c < '0' || c > '9') && (c < 'a' || c > 'z') && (c < 'A' || c > 'Z')
	})
}

func AppClass(class string) bool {
	runtime := RuntimeClassOf(class)
	return class != "" && (runtime == NoRuntimeClass || runtime.Shared())
}

func (a App) Namespace(script, class string) string {
	if a.key == "" {
		return NamespaceKey(script, class)
	}
	return "cells:v1:" + strconv.Itoa(len(a.key)) + ":" + a.key + ":" + class
}

func (a App) Owns(cell string) bool {
	class, text, _ := strings.Cut(cell, ":")
	id, ok := ParseObjectID(text)
	return ok && a.key != "" && id.InNamespace(a.Namespace("", class))
}

type Owners struct {
	apps []App
	macs map[string][]hash.Hash
}

func OwnersOf(apps []App) *Owners { return &Owners{apps, map[string][]hash.Hash{}} }

func (o *Owners) Of(cell string) App {
	class, text, _ := strings.Cut(cell, ":")
	id, ok := ParseObjectID(text)
	if !ok {
		return App{}
	}
	macs, made := o.macs[class]
	if !made {
		for _, app := range o.apps {
			key := sha256.Sum256([]byte(app.Namespace("", class)))
			macs = append(macs, hmac.New(sha256.New, key[:]))
		}
		o.macs[class] = macs
	}
	var sum [sha256.Size]byte
	for i, mac := range macs {
		mac.Reset()
		mac.Write(id[:16])
		if hmac.Equal(id[16:], mac.Sum(sum[:0])[:16]) {
			return o.apps[i]
		}
	}
	return App{}
}

func (a App) D1Cell(databaseIdentity string) string { return a.shared(D1Class, databaseIdentity) }

func (a App) KVCell(namespaceID string, shard uint32) string {
	return a.shared(kv.ReservedClass, kv.CellName(namespaceID, shard))
}

func (a App) QueueCell(queueName string) string {
	return a.shared(queue.ReservedClass, queue.CellName(queueName))
}

func (a App) shared(class, name string) string {
	return class + ":" + ObjectIDForName(a.Namespace("", class), name).String()
}
