package deadnode

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/place"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/records"
	policy "github.com/Cell-Objects/mitosis-go/go/internal/policy/deadnode"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/decode"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

type Bucket interface {
	Lookup(ctx context.Context, key string) outcome.Read[[]byte]
	PutCAS(ctx context.Context, key string, body []byte, condition bucket.Precondition) outcome.Write
	Delete(ctx context.Context, key string) error
	List(ctx context.Context, prefix string) ([]bucket.Meta, error)
}

type nodeRecord struct {
	node                string
	expiresMs, judgedMs uint64
	generation          string
	logState            string
	folded              bool
	fields              map[string]json.RawMessage
	token               string
	lease               records.NodeLease
}

func (r nodeRecord) isDead(node string, observedMs uint64) bool {
	return policy.NodeRecordIsDead(node, r.node, r.expiresMs, min(r.judgedMs, observedMs))
}

type undecodable struct{ error }

func (u undecodable) Unwrap() error { return u.error }

func (g *GC) readNode(ctx context.Context, key string) outcome.Read[nodeRecord] {
	read := readNode(ctx, g.o.Bucket, key)
	switch found := read.(type) {
	case outcome.Found[nodeRecord]:
		record := found.Value
		record.judgedMs = g.o.Clock.WallMs()
		record.expiresMs = g.o.Watch.Judge(record.lease, record.judgedMs)
		return outcome.Found[nodeRecord]{Value: record, Token: found.Token}
	case outcome.Absent[nodeRecord], outcome.Failed[nodeRecord]:
	}
	return read
}

func readNode(ctx context.Context, b Bucket, key string) outcome.Read[nodeRecord] {
	var record nodeRecord
	var err error

	switch read := b.Lookup(ctx, key).(type) {
	case outcome.Found[[]byte]:
		if record, err = decodeNode(read.Value); err != nil {
			return outcome.FromLookup[nodeRecord](nodeRecord{}, false, undecodable{fmt.Errorf("decode %s: %w", key, err)})
		}
		record.token = read.Token
		return outcome.Found[nodeRecord]{Value: record}
	case outcome.Absent[[]byte]:
		return outcome.Absent[nodeRecord]{}
	case outcome.Failed[[]byte]:
		return outcome.Failed[nodeRecord]{Err: read.Err}
	}
	return outcome.FromLookup[nodeRecord](nodeRecord{}, false, outcome.ErrNoOutcome)
}

func decodeNode(body []byte) (nodeRecord, error) {
	var known struct {
		Node           string          `json:"node"`
		ExpiresMs      uint64          `json:"expires_ms"`
		Generation     string          `json:"ownership_index_generation" decode:"default"`
		ProbePublicKey string          `json:"probe_public_key" decode:"default"`
		Log            json.RawMessage `json:"log" decode:"optional"`
		Released       bool            `json:"released" decode:"default"`
		Held           place.Writer    `json:"held,omitzero"`
	}
	err := decode.Into(body, &known, decode.Open)
	if err != nil {
		return nodeRecord{}, err
	}
	record := nodeRecord{node: known.Node, expiresMs: known.ExpiresMs, generation: known.Generation}
	if record.generation == "" {
		record.generation = known.ProbePublicKey
	}
	record.lease = records.NodeLease{Node: known.Node, ExpiresMs: known.ExpiresMs, Generation: record.generation,
		Released: known.Released, Held: known.Held}
	if record.folded = len(known.Log) > 0 && string(known.Log) != "null"; record.folded {
		var log struct {
			State any `json:"state"`
		}
		if json.Unmarshal(known.Log, &log) == nil {
			record.logState, _ = log.State.(string)
		}
	}
	return record, json.Unmarshal(body, &record.fields)
}

func (r nodeRecord) tombstone(writer place.Writer) []byte {
	fields := make(map[string]json.RawMessage, len(r.fields)+3)
	for _, name := range []string{"ownership_index_generation", "probe_public_key"} {
		fields[name] = json.RawMessage(`""`)
	}
	for name, value := range r.fields {
		fields[name] = value
	}
	fields["expires_ms"] = json.RawMessage("0")
	if stamp, err := json.Marshal(writer); err == nil {
		fields["writer"] = stamp
	}
	if !r.folded {
		delete(fields, "log")
	}
	return records.Encode(fields)
}
