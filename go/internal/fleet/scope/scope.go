package scope

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"strconv"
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
	if key := runtimeClasses[RuntimeClassOf(class)].namespace; key != "" {
		return key
	}
	return "cells:v1:" + strconv.Itoa(len(script)) + ":" + script + ":" + class
}

func WorkflowCell(script, workflow, instance string) string {
	class := WorkflowClass + "." + script
	return class + ":" + ObjectIDForName(NamespaceKey(script, class), workflow+"/"+instance).String()
}
