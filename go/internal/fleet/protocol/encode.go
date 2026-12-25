package protocol

import (
	"encoding/json"
	"fmt"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/fleetjson"
)

type Encoder = json.Marshaler

func Encode(value any) []byte { return must(fleetjson.Marshal(value)) }

func EncodePretty(value any) []byte { return must(fleetjson.MarshalIndent(value)) }

func must(data []byte, err error) []byte {
	if err != nil {
		panic(fmt.Sprintf("protocol: encode: %v", err))
	}
	return data
}
