package node

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/Cell-Objects/mitosis-go/go/internal/engine/conn"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/enginehost"
)

const (
	inlineSource = 256 << 10
	inlineTotal  = 14 << 20
	codeStreams  = 1024
)

var adoptionLimit = 2 * time.Minute

func install(ctx context.Context, instance *enginehost.Instance, id uint64, d *deployment) error {
	node := instance.Node
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	load := &wire.LoadGeneration{Generation: id, App: d.primary.worker.GetTenant(), PrimaryScript: d.primary.id()}
	for _, s := range d.scripts {
		load.Workers = append(load.Workers, proto.CloneOf(s.worker))
	}
	beside, uploads, err := sendBeside(load)
	if err != nil {
		return err
	}
	err = conn.ErrOf(node.AskWith(ctx, &wire.ToEngine{ReqId: id, Msg: &wire.ToEngine_LoadGeneration{LoadGeneration: load}}, conn.Options[*wire.FromEngine]{
		Uploads: uploads,
		Sent: func(uint64) {
			for i, upload := range uploads {
				go sendCode(ctx, upload.Stream(), beside[i])
			}
		},
	}))
	if refused := (*conn.PeerError)(nil); errors.As(err, &refused) && refused.Kind == wire.ErrorKind_ERROR_KIND_BUILD_FAILED {
		return &buildFailure{text: d.withNames(strings.TrimPrefix(refused.Words(), fmt.Sprintf("generation %d: ", id))), refused: refused}
	}
	if err != nil {
		return fmt.Errorf("load deployment %s: %w", d.primary.version, err)
	}
	adopting, done := context.WithTimeout(context.WithoutCancel(ctx), adoptionLimit)
	defer done()
	err = conn.ErrOf(node.Ask(adopting, &wire.ToEngine{Msg: &wire.ToEngine_AdoptGeneration{
		AdoptGeneration: &wire.AdoptGeneration{Generation: id},
	}}))
	if err != nil {
		return fmt.Errorf("adopt deployment %s: %w", d.primary.version, err)
	}
	return nil
}

func sendBeside(load *wire.LoadGeneration) (code [][]byte, uploads []*conn.Upload, err error) {
	pieces, err := piecesOf(load)
	if err != nil {
		return nil, nil, err
	}
	slices.SortStableFunc(pieces, func(a, b piece) int { return cmp.Compare(b.size(), a.size()) })
	left, beside := proto.Size(load), 0
	for beside < len(pieces) && (pieces[beside].size() > inlineSource || left > inlineTotal) {
		left -= pieces[beside].size()
		beside++
	}
	if beside > codeStreams {
		return nil, nil, fmt.Errorf("this deployment has too many modules: beyond %d MiB of code each travels by itself, and those are %d, with room for %d",
			inlineTotal>>20, beside, codeStreams)
	}
	for _, p := range pieces[:beside] {
		data, name := p.takeOut()
		code, uploads = append(code, data), append(uploads, &conn.Upload{Length: int64(len(data)), Name: name})
	}
	return code, uploads, nil
}

type piece struct {
	worker *wire.Worker
	module *wire.Module
}

func (p piece) size() int {
	if p.module == nil {
		return len(p.worker.Src)
	}
	return len(p.module.GetText()) + len(p.module.GetWasm())
}

func (p piece) takeOut() (data []byte, name func(handle uint64)) {
	if p.module == nil {
		data, p.worker.Src = []byte(p.worker.Src), ""
		return data, func(handle uint64) { p.worker.SrcStream = handle }
	}
	stream := &wire.ModuleStream{Kind: wire.ModuleKind_MODULE_KIND_TEXT}
	if data = p.module.GetWasm(); data != nil {
		stream.Kind = wire.ModuleKind_MODULE_KIND_WASM
	} else {
		data = []byte(p.module.GetText())
	}
	p.module.Source = &wire.Module_Stream{Stream: stream}
	return data, func(handle uint64) { stream.Stream = handle }
}

func piecesOf(load *wire.LoadGeneration) ([]piece, error) {
	var pieces []piece
	for _, worker := range load.Workers {
		pieces = append(pieces, piece{worker: worker})
		for _, module := range worker.Modules {
			switch module.Source.(type) {
			case *wire.Module_Text, *wire.Module_Wasm:
				pieces = append(pieces, piece{worker, module})
			case *wire.Module_EsModule, *wire.Module_WasmSlab, *wire.Module_Stream:
			default:
				return nil, fmt.Errorf("the module %s has no source this node knows", module.GetName())
			}
		}
	}
	return pieces, nil
}

func sendCode(ctx context.Context, out *conn.SendStream, data []byte) {
	if _, err := out.Write(ctx, data); err != nil {
		out.Reset(wire.StreamCode_STREAM_CODE_CANCELLED, "the load was given up")
		return
	}
	_ = out.End()
}

type buildFailure struct {
	text    string
	refused *conn.PeerError
}

func (b *buildFailure) Error() string { return b.text }

func (b *buildFailure) As(target any) bool {
	if refused, ok := target.(**conn.PeerError); ok {
		*refused = b.refused
		return true
	}
	return false
}
