package protocol

import (
	"encoding/json"
	"fmt"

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
	ScriptName option.Opt[string] `json:"-"`
	Version    string             `json:"version"`
	Prefix     string             `json:"prefix"`
	Rollout    Rollout            `json:"rollout"`
}

type Rollout struct {
	Percent uint8 `json:"percent"`
}

type deployPointerFields DeployPointer

type deployPointerWire struct {
	deployPointerFields
	ScriptName *string `json:"script_name,omitempty"`
}

func (p DeployPointer) MarshalJSON() ([]byte, error) {
	return fleetjson.Marshal(deployPointerWire{
		deployPointerFields: deployPointerFields(p),
		ScriptName:          fleetjson.Ptr(p.ScriptName),
	})
}

func (p *DeployPointer) UnmarshalJSON(data []byte) error {
	var wire deployPointerWire
	if err := decode.Into(data, &wire, decode.Open); err != nil {
		return err
	}
	*p = DeployPointer(wire.deployPointerFields)
	p.ScriptName = fleetjson.Opt(wire.ScriptName)
	return nil
}

func (r *Rollout) UnmarshalJSON(data []byte) error {
	type plain Rollout
	return decode.Into(data, (*plain)(r), decode.Open)
}

func DecodeDeployPointer(data []byte) (DeployPointer, error) {
	return decode.JSON[DeployPointer](data, decode.Open)
}
