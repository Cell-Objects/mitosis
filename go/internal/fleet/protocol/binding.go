package protocol

import (
	"encoding/json"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

type BindingType string

const (
	BindingAI             BindingType = "ai"
	BindingAssets         BindingType = "assets"
	BindingD1             BindingType = "d1"
	BindingD1Opener       BindingType = "d1_opener"
	BindingDurableObject  BindingType = "durable_object_namespace"
	BindingKV             BindingType = "kv"
	BindingPlainText      BindingType = "plain_text"
	BindingQueue          BindingType = "queue"
	BindingR2Bucket       BindingType = "r2_bucket"
	BindingR2RemoteBucket BindingType = "r2_remote_bucket"
	BindingR2RemoteOpener BindingType = "r2_remote_opener"
	BindingService        BindingType = "service"
	BindingWorkerLoader   BindingType = "worker_loader"
	BindingWorkflow       BindingType = "workflow"
)

type Binding struct {
	Raw     json.RawMessage
	Members map[string]json.RawMessage
}

func Bindings(rawMetadata json.RawMessage) []Binding {
	metadata, _ := member[map[string]json.RawMessage](rawMetadata)
	entries, _ := member[[]json.RawMessage](metadata["bindings"])
	var bindings []Binding
	for _, entry := range entries {
		if members, ok := member[map[string]json.RawMessage](entry); ok {
			bindings = append(bindings, Binding{Raw: entry, Members: members})
		}
	}
	return bindings
}

func (b Binding) Type() BindingType {
	word, _ := b.Text("type")
	return BindingType(word)
}

func (b Binding) Text(name string) (string, bool) { return member[string](b.Members[name]) }

func D1Identity(name string, id option.Opt[string]) string { return id.UnwrapOr(name) }

func (b Binding) D1Identity() (identity string, byName, ok bool) {
	var id option.Opt[string]
	name, named := b.Text("database_name")
	if _, there := b.Members["database_id"]; there {
		text, isText := b.Text("database_id")
		id, named = option.Some(text), isText
	}
	if b.Type() != BindingD1 || !named {
		return "", false, false
	}
	return D1Identity(name, id), id.IsNone(), true
}
