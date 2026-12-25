package scope

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"strconv"

	"github.com/Cell-Objects/mitosis-go/go/internal/services/kv"
	"github.com/Cell-Objects/mitosis-go/go/internal/services/queue"
)

const (
	D1Class       = "__D1Database"
	WorkflowClass = "__Workflow"

	d1NamespaceKey    = "cells:v1:d1:__D1Database"
	kvNamespaceKey    = "cells:v1:kv:__KvNamespace"
	queueNamespaceKey = "cells:v1:queue:__Queue"
)

type ObjectID [32]byte

func (id ObjectID) String() string { return hex.EncodeToString(id[:]) }

func ParseObjectID(text string) (id ObjectID, ok bool) {
	if len(text) != 2*len(id) {
		return ObjectID{}, false
	}
	if _, err := hex.Decode(id[:], []byte(text)); err != nil {
		return ObjectID{}, false
	}
	return id, true
}

func ObjectIDForName(namespaceKey, name string) ObjectID {
	key := sha256.Sum256([]byte(namespaceKey))
	var id ObjectID
	copy(id[:16], sign(key[:], []byte(name)))
	copy(id[16:], sign(key[:], id[:16]))
	return id
}

func (id ObjectID) InNamespace(namespaceKey string) bool {
	key := sha256.Sum256([]byte(namespaceKey))
	return hmac.Equal(id[16:], sign(key[:], id[:16]))
}

func sign(key, input []byte) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write(input)
	return mac.Sum(nil)[:16]
}

func NamespaceKey(script, class string) string {
	switch class {
	case D1Class:
		return d1NamespaceKey
	case kv.ReservedClass:
		return kvNamespaceKey
	case queue.ReservedClass:
		return queueNamespaceKey
	}
	return "cells:v1:" + strconv.Itoa(len(script)) + ":" + script + ":" + class
}

func AppNamespaceKey(app, class string) string {
	return "cells:v1:" + strconv.Itoa(len(app)) + ":" + app + ":" + class
}

func D1Cell(databaseIdentity string) string {
	return D1Class + ":" + ObjectIDForName(d1NamespaceKey, databaseIdentity).String()
}

func KVCell(namespaceID string, shard uint32) string {
	return kv.ReservedClass + ":" + ObjectIDForName(kvNamespaceKey, kv.CellName(namespaceID, shard)).String()
}

func QueueCell(queueName string) string {
	return queue.ReservedClass + ":" + ObjectIDForName(queueNamespaceKey, queue.CellName(queueName)).String()
}

func WorkflowCell(script, workflow, instance string) string {
	class := WorkflowClass + "." + script
	return class + ":" + ObjectIDForName(NamespaceKey(script, class), workflow+"/"+instance).String()
}
