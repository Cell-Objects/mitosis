package protocol

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/fleetjson"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/decode"
)

type Manifest struct {
	SchemaVersion    uint32                       `json:"schema_version" decode:"default"`
	Version          string                       `json:"version"`
	ScriptName       string                       `json:"script_name"`
	MainModule       option.Opt[string]           `json:"-"`
	DoClasses        []string                     `json:"do_classes" decode:"required"`
	SqliteClasses    []string                     `json:"sqlite_classes" decode:"required"`
	Modules          []ModuleRef                  `json:"modules" decode:"required"`
	Assets           option.Opt[AssetManifestRef] `json:"-"`
	Crons            []string                     `json:"crons,omitempty" decode:"default"`
	QueueConsumers   []QueueConsumerConfig        `json:"queue_consumers,omitempty" decode:"default"`
	Containers       []ContainerSpec              `json:"containers,omitempty" decode:"default"`
	FenceImage       *string                      `json:"-"`
	RequiredFeatures []string                     `json:"required_features,omitempty" decode:"default"`
	RawMetadata      json.RawMessage              `json:"raw_metadata"`
}

type manifestFields Manifest

type manifestWire struct {
	manifestFields
	MainModule *string           `json:"main_module"`
	Assets     *AssetManifestRef `json:"assets,omitempty"`
	FenceImage *string           `json:"fence_image,omitempty"`
}

func (m Manifest) MarshalJSON() ([]byte, error) {
	m.DoClasses = fleetjson.List(m.DoClasses)
	m.SqliteClasses = fleetjson.List(m.SqliteClasses)
	m.Modules = fleetjson.List(m.Modules)
	return fleetjson.Marshal(manifestWire{
		manifestFields: manifestFields(m),
		MainModule:     fleetjson.Ptr(m.MainModule),
		Assets:         fleetjson.Ptr(m.Assets),
		FenceImage:     m.FenceImage,
	})
}

func (m *Manifest) UnmarshalJSON(data []byte) error {
	var wire manifestWire
	wire.SchemaVersion = 1
	if err := decode.Into(data, &wire, decode.Open); err != nil {
		return err
	}
	*m = Manifest(wire.manifestFields)
	m.MainModule = fleetjson.Opt(wire.MainModule)
	m.Assets = fleetjson.Opt(wire.Assets)
	m.FenceImage = wire.FenceImage
	return nil
}

func DecodeManifest(data []byte) (Manifest, error) { return decode.JSON[Manifest](data, decode.Open) }

type ModuleKind uint8

const (
	ModuleKindWasm ModuleKind = iota
)

func (k ModuleKind) MarshalText() ([]byte, error) {
	if k != ModuleKindWasm {
		return nil, fmt.Errorf("unknown module kind %d", k)
	}
	return []byte("wasm"), nil
}

func (k *ModuleKind) UnmarshalText(text []byte) error {
	if string(text) != "wasm" {
		return fmt.Errorf("unknown module kind %q", text)
	}
	*k = ModuleKindWasm
	return nil
}

type ModuleRef struct {
	Name   string                 `json:"name"`
	Bytes  uint64                 `json:"bytes"`
	Sha256 string                 `json:"sha256"`
	Kind   option.Opt[ModuleKind] `json:"-"`
}

type moduleRefFields ModuleRef

type moduleRefWire struct {
	moduleRefFields
	Kind *ModuleKind `json:"kind,omitempty"`
}

func (m ModuleRef) MarshalJSON() ([]byte, error) {
	return fleetjson.Marshal(moduleRefWire{
		moduleRefFields: moduleRefFields(m),
		Kind:            fleetjson.Ptr(m.Kind),
	})
}

func (m *ModuleRef) UnmarshalJSON(data []byte) error {
	var wire moduleRefWire
	if err := decode.Into(data, &wire, decode.Open); err != nil {
		return err
	}
	*m = ModuleRef(wire.moduleRefFields)
	m.Kind = fleetjson.Opt(wire.Kind)
	return nil
}

type ContainerSpec struct {
	ClassName    string  `json:"class_name"`
	Image        string  `json:"image"`
	InstanceType *string `json:"-"`
	MaxInstances *uint64 `json:"-"`
	Runtime      *string `json:"-"`
}

type containerSpecFields ContainerSpec

type containerSpecWire struct {
	containerSpecFields
	InstanceType *string `json:"instance_type,omitempty"`
	MaxInstances *uint64 `json:"max_instances,omitempty"`
	Runtime      *string `json:"runtime,omitempty"`
}

func (c ContainerSpec) MarshalJSON() ([]byte, error) {
	return fleetjson.Marshal(containerSpecWire{
		containerSpecFields: containerSpecFields(c),
		InstanceType:        c.InstanceType,
		MaxInstances:        c.MaxInstances,
		Runtime:             c.Runtime,
	})
}

func (c *ContainerSpec) UnmarshalJSON(data []byte) error {
	var wire containerSpecWire
	if err := decode.Into(data, &wire, decode.Open); err != nil {
		return err
	}
	*c = ContainerSpec(wire.containerSpecFields)
	c.InstanceType = wire.InstanceType
	c.MaxInstances = wire.MaxInstances
	c.Runtime = wire.Runtime
	return nil
}

type DeployPointer struct {
	ScriptName   option.Opt[string]        `json:"-"`
	Version      string                    `json:"version"`
	Prefix       string                    `json:"prefix"`
	Rollout      Rollout                   `json:"rollout"`
	OtherScripts map[string]DeployedScript `json:"other_scripts,omitempty"`
	IDs          map[string]string         `json:"-"`
}

func (p DeployPointer) ID(name string) string {
	if id, other := p.IDs[name]; other {
		return id
	}
	return name
}

type DeployedScript struct {
	Version string `json:"version"`
	Prefix  string `json:"prefix"`
}

func (p DeployPointer) Scripts() map[string]DeployedScript {
	all := make(map[string]DeployedScript, len(p.OtherScripts)+1)
	maps.Copy(all, p.OtherScripts)
	if primary, named := p.ScriptName.Get(); named {
		all[primary] = DeployedScript{Version: p.Version, Prefix: p.Prefix}
	}
	return all
}

type Rollout struct {
	Percent uint8 `json:"percent"`
}

type deployPointerFields DeployPointer

type deployPointerWire struct {
	deployPointerFields
	ScriptName *string           `json:"script_name,omitempty"`
	Names      map[string]string `json:"script_names,omitempty"`
}

func (p DeployPointer) MarshalJSON() ([]byte, error) {
	wire := deployPointerWire{deployPointerFields: deployPointerFields(p), Names: map[string]string{}}
	if primary, named := p.ScriptName.Get(); named {
		wire.ScriptName = new(p.ID(primary))
	}
	wire.OtherScripts = map[string]DeployedScript{}
	for name, script := range p.OtherScripts {
		wire.OtherScripts[p.ID(name)] = script
	}
	for name, id := range p.IDs {
		wire.Names[id] = name
	}
	return fleetjson.Marshal(wire)
}

func (p *DeployPointer) UnmarshalJSON(data []byte) error {
	var wire deployPointerWire
	if err := decode.Into(data, &wire, decode.Open); err != nil {
		return err
	}
	*p = DeployPointer(wire.deployPointerFields)
	p.ScriptName = fleetjson.Opt(wire.ScriptName)
	if len(wire.Names) == 0 {
		return nil
	}
	p.IDs, p.OtherScripts = map[string]string{}, map[string]DeployedScript{}
	for id, name := range wire.Names {
		if _, twice := p.IDs[name]; twice {
			return twoOfAName(name)
		}
		p.IDs[name] = id
	}
	nameOf := func(id string) (string, error) {
		name, listed := wire.Names[id]
		if !listed {
			name = id
		}
		if p.ID(name) != id {
			return "", twoOfAName(name)
		}
		return name, nil
	}
	if primary, named := p.ScriptName.Get(); named {
		name, err := nameOf(primary)
		if err != nil {
			return err
		}
		p.ScriptName = option.Some(name)
	}
	for id, script := range wire.OtherScripts {
		name, err := nameOf(id)
		if err != nil {
			return err
		}
		p.OtherScripts[name] = script
	}
	return nil
}

func twoOfAName(name string) error { return fmt.Errorf("two scripts have the name %s", debug(name)) }

func (r *Rollout) UnmarshalJSON(data []byte) error {
	type plain Rollout
	return decode.Into(data, (*plain)(r), decode.Open)
}

func DecodeDeployPointer(data []byte) (DeployPointer, error) {
	pointer, err := decode.JSON[DeployPointer](data, decode.Open)
	if err != nil || len(pointer.OtherScripts) == 0 {
		return pointer, err
	}
	primary, named := pointer.ScriptName.Get()
	if !named {
		return DeployPointer{}, errors.New("it has `other_scripts` and no `script_name`")
	}
	if _, twice := pointer.OtherScripts[primary]; twice {
		return DeployPointer{}, fmt.Errorf("its primary script %s is also in `other_scripts`", debug(primary))
	}
	return pointer, nil
}
