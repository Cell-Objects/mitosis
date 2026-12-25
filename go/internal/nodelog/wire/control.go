package wire

import (
	"encoding/json"
	"fmt"
	"reflect"
)

func decodeAll(data []byte, out any) error {
	var present map[string]json.RawMessage
	if err := json.Unmarshal(data, &present); err != nil {
		return err
	}
	kind := reflect.TypeOf(out).Elem()
	for at := range kind.NumField() {
		name := kind.Field(at).Tag.Get("json")
		if value, ok := present[name]; !ok || string(value) == "null" {
			return fmt.Errorf("%s: missing field %q", kind.Name(), name)
		}
	}
	fresh := reflect.New(kind)
	if err := json.Unmarshal(data, fresh.Interface()); err != nil {
		return err
	}
	reflect.ValueOf(out).Elem().Set(fresh.Elem())
	return nil
}

type AppendResp struct {
	OK    bool   `json:"ok"`
	End   uint64 `json:"end"`
	Epoch uint64 `json:"epoch"`
}

const UndecodableState = "decode follower state for "

type SealReq struct {
	Leader string `json:"leader"`
	Epoch  uint64 `json:"epoch"`
}

type SealResp struct {
	End               uint64 `json:"end"`
	Base              uint64 `json:"base"`
	FragmentEpoch     uint64 `json:"fragment_epoch"`
	HeldFragmentEpoch uint64 `json:"held_fragment_epoch"`
}

type TailReq struct {
	Leader string `json:"leader"`
}

type FollowerState struct {
	FragmentEpoch uint64 `json:"fragment_epoch"`
	Base          uint64 `json:"base"`
	End           uint64 `json:"end"`
	SealedTo      uint64 `json:"sealed_to"`
}

func (r *AppendResp) UnmarshalJSON(data []byte) error {
	type appendResp AppendResp
	return decodeAll(data, (*appendResp)(r))
}

func (r *SealReq) UnmarshalJSON(data []byte) error {
	type sealReq SealReq
	return decodeAll(data, (*sealReq)(r))
}

func (r *SealResp) UnmarshalJSON(data []byte) error {
	type sealResp SealResp
	return decodeAll(data, (*sealResp)(r))
}

func (r *TailReq) UnmarshalJSON(data []byte) error {
	type tailReq TailReq
	return decodeAll(data, (*tailReq)(r))
}

func (s *FollowerState) UnmarshalJSON(data []byte) error {
	type followerState FollowerState
	return decodeAll(data, (*followerState)(s))
}
