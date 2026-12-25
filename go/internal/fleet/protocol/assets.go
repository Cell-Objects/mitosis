package protocol

import (
	"encoding/json"
	"errors"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/fleetjson"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/decode"
)

type AssetManifestRef struct {
	Index      string `json:"index"`
	Sha256     string `json:"sha256"`
	FileCount  uint32 `json:"file_count"`
	TotalBytes uint64 `json:"total_bytes"`
}

func (a *AssetManifestRef) UnmarshalJSON(data []byte) error {
	type plain AssetManifestRef
	return decode.Into(data, (*plain)(a), decode.Open)
}

type AssetIndex struct {
	SchemaVersion uint32                `json:"schema_version"`
	Entries       map[string]AssetEntry `json:"entries" decode:"required"`
	Config        AssetConfig           `json:"config"`
}

func (a AssetIndex) MarshalJSON() ([]byte, error) {
	type plain AssetIndex
	if a.Entries == nil {
		a.Entries = map[string]AssetEntry{}
	}
	return fleetjson.Marshal(plain(a))
}

func (a *AssetIndex) UnmarshalJSON(data []byte) error {
	type plain AssetIndex
	return decode.Into(data, (*plain)(a), decode.Open)
}

func DecodeAssetIndex(data []byte) (AssetIndex, error) {
	return decode.JSON[AssetIndex](data, decode.Open)
}

type AssetEntry struct {
	Sha256      string             `json:"sha256"`
	Bytes       uint64             `json:"bytes"`
	ContentType option.Opt[string] `json:"-"`
}

type assetEntryFields AssetEntry

type assetEntryWire struct {
	assetEntryFields
	ContentType *string `json:"content_type,omitempty"`
}

func (a AssetEntry) MarshalJSON() ([]byte, error) {
	return fleetjson.Marshal(assetEntryWire{
		assetEntryFields: assetEntryFields(a),
		ContentType:      fleetjson.Ptr(a.ContentType),
	})
}

func (a *AssetEntry) UnmarshalJSON(data []byte) error {
	var wire assetEntryWire
	if err := decode.Into(data, &wire, decode.Open); err != nil {
		return err
	}
	*a = AssetEntry(wire.assetEntryFields)
	a.ContentType = fleetjson.Opt(wire.ContentType)
	return nil
}

type AssetConfig struct {
	Binding            option.Opt[string] `json:"-"`
	HTMLHandling       option.Opt[string] `json:"-"`
	NotFoundHandling   option.Opt[string] `json:"-"`
	RunWorkerFirst     RunWorkerFirst     `json:"run_worker_first" decode:"default"`
	Headers            option.Opt[string] `json:"-"`
	Redirects          option.Opt[string] `json:"-"`
	CompatibilityDate  option.Opt[string] `json:"-"`
	CompatibilityFlags []string           `json:"compatibility_flags,omitempty" decode:"default"`
}

type assetConfigFields AssetConfig

type assetConfigWire struct {
	assetConfigFields
	Binding           *string `json:"binding,omitempty"`
	HTMLHandling      *string `json:"html_handling,omitempty"`
	NotFoundHandling  *string `json:"not_found_handling,omitempty"`
	Headers           *string `json:"headers,omitempty"`
	Redirects         *string `json:"redirects,omitempty"`
	CompatibilityDate *string `json:"compatibility_date,omitempty"`
}

func (a AssetConfig) MarshalJSON() ([]byte, error) {
	return fleetjson.Marshal(assetConfigWire{
		assetConfigFields: assetConfigFields(a),
		Binding:           fleetjson.Ptr(a.Binding),
		HTMLHandling:      fleetjson.Ptr(a.HTMLHandling),
		NotFoundHandling:  fleetjson.Ptr(a.NotFoundHandling),
		Headers:           fleetjson.Ptr(a.Headers),
		Redirects:         fleetjson.Ptr(a.Redirects),
		CompatibilityDate: fleetjson.Ptr(a.CompatibilityDate),
	})
}

func (a *AssetConfig) UnmarshalJSON(data []byte) error {
	var wire assetConfigWire
	if err := decode.Into(data, &wire, decode.Open); err != nil {
		return err
	}
	*a = AssetConfig(wire.assetConfigFields)
	a.Binding = fleetjson.Opt(wire.Binding)
	a.HTMLHandling = fleetjson.Opt(wire.HTMLHandling)
	a.NotFoundHandling = fleetjson.Opt(wire.NotFoundHandling)
	a.Headers = fleetjson.Opt(wire.Headers)
	a.Redirects = fleetjson.Opt(wire.Redirects)
	a.CompatibilityDate = fleetjson.Opt(wire.CompatibilityDate)
	return nil
}

type RunWorkerFirst struct {
	ByRoute bool
	All     bool
	Routes  []string
}

func (r RunWorkerFirst) MarshalJSON() ([]byte, error) {
	if r.ByRoute {
		return fleetjson.Marshal(fleetjson.List(r.Routes))
	}
	return json.Marshal(r.All)
}

func (r *RunWorkerFirst) UnmarshalJSON(data []byte) error {
	var all *bool
	if json.Unmarshal(data, &all) == nil && all != nil {
		*r = RunWorkerFirst{ByRoute: false, All: *all, Routes: nil}
		return nil
	}
	var routes []string
	if err := json.Unmarshal(data, &routes); err != nil || routes == nil {
		return errors.New("run_worker_first is neither a boolean nor a list of routes")
	}
	*r = RunWorkerFirst{ByRoute: true, All: false, Routes: routes}
	return nil
}

func AssetBlobKey(sha256 string) (key string, ok bool) {
	if len(sha256) != 64 || !lowerHex(sha256) {
		return "", false
	}
	return "deploy-blobs/assets/sha256/" + sha256[:2] + "/" + sha256, true
}

func lowerHex(text string) bool {
	for i := 0; i < len(text); i++ {
		if b := text[i]; (b < '0' || b > '9') && (b < 'a' || b > 'f') {
			return false
		}
	}
	return true
}
