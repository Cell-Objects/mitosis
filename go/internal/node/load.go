package node

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"google.golang.org/protobuf/proto"

	"github.com/Cell-Objects/mitosis-go/go/internal/engine/conn"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
	"github.com/Cell-Objects/mitosis-go/go/internal/enginehost"
)

const inlineSource = 256 << 10

func install(ctx context.Context, instance *enginehost.Instance, id uint64, d *deployment) error {
	node := instance.Node
	owner := conn.Owner{ReqID: id}
	worker := proto.CloneOf(d.worker)
	var sources [][]byte
	stream := func(data []byte) (uint64, error) {
		out, err := node.OpenStream(owner, int64(len(data)))
		if err != nil {
			return 0, err
		}
		sources = append(sources, data)
		go func() {
			if _, err := out.Write(ctx, data); err != nil {
				out.Reset(wire.StreamCode_STREAM_CODE_CANCELLED, "the load was given up")
				return
			}
			_ = out.End()
		}()
		return out.Handle(), nil
	}
	var err error
	if len(worker.Src) > inlineSource {
		if worker.SrcStream, err = stream([]byte(worker.Src)); err != nil {
			return err
		}
		worker.Src = ""
	}
	for _, module := range worker.Modules {
		var data []byte
		kind := wire.ModuleKind_MODULE_KIND_TEXT
		switch source := module.Source.(type) {
		case *wire.Module_Text:
			data = []byte(source.Text)
		case *wire.Module_Wasm:
			data, kind = source.Wasm, wire.ModuleKind_MODULE_KIND_WASM
		case *wire.Module_EsModule, *wire.Module_WasmSlab, *wire.Module_Stream:
		default:
			return fmt.Errorf("the module %s has no source this node knows", module.GetName())
		}
		if len(data) <= inlineSource {
			continue
		}
		handle, err := stream(data)
		if err != nil {
			return err
		}
		module.Source = &wire.Module_Stream{Stream: &wire.ModuleStream{Stream: handle, Kind: kind}}
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	err = conn.ErrOf(node.Ask(ctx, &wire.ToEngine{ReqId: id, Msg: &wire.ToEngine_LoadGeneration{
		LoadGeneration: &wire.LoadGeneration{Generation: id, App: worker.Tenant, Workers: []*wire.Worker{worker}, PrimaryScript: worker.ScriptName},
	}}))
	if refused := (*conn.PeerError)(nil); errors.As(err, &refused) && refused.Kind == wire.ErrorKind_ERROR_KIND_BUILD_FAILED {
		return &buildFailure{text: strings.TrimPrefix(refused.Words(), fmt.Sprintf("generation %d: ", id)), refused: refused}
	}
	if err != nil {
		return fmt.Errorf("load deployment %s: %w", d.version, err)
	}
	err = conn.ErrOf(node.Ask(ctx, &wire.ToEngine{Msg: &wire.ToEngine_AdoptGeneration{
		AdoptGeneration: &wire.AdoptGeneration{Generation: id},
	}}))
	if err != nil {
		return fmt.Errorf("adopt deployment %s: %w", d.version, err)
	}
	return nil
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
