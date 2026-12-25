package protocol

import "github.com/Cell-Objects/mitosis-go/go/internal/policy/decode"

type Writer int

const (
	ThisBuild Writer = iota + 1
	OtherGoVersions
	Engine
	Operator
)

type Encoding int

const (
	JSON Encoding = iota + 1
	Protobuf
	Binary
	Headers
)

type Contract struct {
	Name     string
	Packages []string
	Schema   string
	Version  string
	Golden   []string
	Writers  []Writer
	Encoding Encoding
	Mode     decode.Mode
	Decoding string
}

var Contracts = []Contract{
	{
		Name:     "engine protocol: every message between the node and an engine",
		Packages: []string{"proto/engine/v1", "go/internal/engine/wire", "go/internal/engine/conn"},
		Schema:   "proto/engine/v1/engine.proto; docs/engine-protocol.md",
		Version:  "wire.ProtocolVersion=22",
		Golden:   []string{"proto/engine/v1/testdata/golden.txt", "proto/engine/v1/testdata/version.txt"},
		Writers:  []Writer{ThisBuild, Engine},
		Encoding: Protobuf,
		Decoding: "protobuf (an unknown field is ignored, an unknown oneof member reads as unset); conn bounds each frame (conn.MaxFrame)",
	},
	{
		Name:     "peer calls: a request for a cell another node owns (/peer/call/, /peer/abort/)",
		Packages: []string{"go/internal/peertunnel", "go/internal/fleet/peerauth"},
		Schema:   "go/internal/peertunnel/doc.go: HTTP/2, x-cells-* headers, HMAC proof per connection",
		Version:  "peerauth.ProtocolVersion=5",
		Writers:  []Writer{ThisBuild, OtherGoVersions},
		Encoding: Headers,
		Decoding: "headers checked by peertunnel; the body is the application's",
	},
	{
		Name:     "peer handoff and probe answers (/peer/handoff, /peer/probe)",
		Packages: []string{"go/internal/policy/protocol", "go/internal/ingress", "go/internal/fleet/actorport", "go/internal/cli/diagnose"},
		Schema:   "go/internal/policy/protocol/peer.go: the types both sides use",
		Golden:   []string{"go/internal/policy/protocol/peer_test.go"},
		Version:  "peerauth.ProtocolVersion=5",
		Writers:  []Writer{ThisBuild, OtherGoVersions},
		Encoding: JSON,
		Mode:     decode.Open,
		Decoding: "policy/decode Open; an answer that names no owner is refused (ledger 34.E5)",
	},
	{
		Name:     "node log: the append stream, tails, seals and the follower's batch files",
		Packages: []string{"go/internal/nodelog/wire", "go/internal/nodelog/transport"},
		Schema:   "go/internal/nodelog/wire/doc.go; docs/native-go-decisions.md note on 5",
		Version:  "magics CLE1 CLA1 CLT2 CLB1",
		Golden:   []string{"testdata/golden/nodelog/wire.json", "testdata/golden/nodelog/transport.json"},
		Writers:  []Writer{ThisBuild, OtherGoVersions},
		Encoding: Binary,
		Decoding: "binary codec, length-prefixed frames; control bodies JSON with every field required (nodelog/wire decodeAll)",
	},
	{
		Name:     "ownership records: cells/<cell>/own.json, nodes/<node>.json, fleet/capacity-v1.json",
		Packages: []string{"go/internal/fleet/records"},
		Schema:   "go/internal/fleet/records/doc.go",
		Golden:   []string{"testdata/golden/fleet-protocol.json", "go/internal/fleet/records/testdata/decode-golden.txt"},
		Writers:  []Writer{ThisBuild, OtherGoVersions},
		Encoding: JSON,
		Mode:     decode.Open,
		Decoding: "policy/decode Open, the rules in each record's tags",
	},
	{
		Name:     "alarm notes: the empty objects wake/<run>/<time>/<object>/<n> (D84); no layout marker (D86)",
		Packages: []string{"go/internal/alarm"},
		Schema:   "go/internal/alarm/DESIGN.md; the package doc of go/internal/alarm/alarm.go",
		Writers:  []Writer{ThisBuild, OtherGoVersions},
		Encoding: JSON,
		Mode:     decode.Open,
		Decoding: "a note is an empty object, read by its name only (alarm.ParseNote; one it cannot read is left alone)",
	},
	{
		Name:     "deployment records: manifest, asset index, deploy pointer, Queue consumer attachment",
		Packages: []string{"go/internal/fleet/protocol", "go/internal/deploy"},
		Schema:   "go/internal/fleet/protocol/doc.go",
		Version:  "manifest schema_version=1",
		Golden:   []string{"testdata/golden/deploy/publish.json", "go/internal/fleet/protocol/testdata/decode-golden.txt"},
		Writers:  []Writer{ThisBuild, OtherGoVersions, Operator},
		Encoding: JSON,
		Mode:     decode.Open,
		Decoding: "policy/decode Open, the rules in each record's tags; required_features lists what a reader must understand",
	},
	{
		Name: "fleet bookkeeping records: the waker role, drain token, dead-node records, log records, fleet secret",
		Packages: []string{"go/internal/fleet/leases/draintoken", "go/internal/fleet/deadnode",
			"go/internal/nodelog/leader/record", "go/internal/fleet/peerauth"},
		Schema: "each package's doc",
		Golden: []string{"go/internal/fleet/deadnode/testdata/decode-golden.txt",
			"go/internal/fleet/peerauth/testdata/decode-golden.txt"},
		Writers:  []Writer{ThisBuild, OtherGoVersions},
		Encoding: JSON,
		Mode:     decode.Open,
		Decoding: "policy/decode Open; the fleet secret Closed: an unknown field must be understood",
	},
	{
		Name:     "LTX files, the wake record in a cell's database, engine-logic's outputs (object ids, KV sharding)",
		Packages: []string{"go/internal/replica/ltxfmt", "crates/ltx", "crates/engine-logic"},
		Schema:   "crates/ltx; crates/engine-logic",
		Version:  "the LTX header",
		Golden:   []string{"testdata/golden/ltx/files.json", "testdata/golden/engine-logic.json"},
		Writers:  []Writer{ThisBuild, Engine},
		Encoding: Binary,
		Decoding: "ltxfmt checks headers, checksums and trailers",
	},
	{
		Name:     "the node's own files: the follower's state.json, the node-id pin, the data directory's lock",
		Packages: []string{"go/internal/nodelog/store", "go/cmd/cellobjects-node"},
		Schema:   "go/internal/nodelog/store; go/cmd/cellobjects-node/datadir.go",
		Writers:  []Writer{ThisBuild},
		Encoding: JSON,
		Mode:     decode.Closed,
		Decoding: "state.json: policy/decode Closed, and a file that does not decode is an error (ledger 13.1)",
	},
}
