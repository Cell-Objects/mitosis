package restore

import "github.com/Cell-Objects/mitosis-go/go/internal/core/coretypes"

func PreviousEpochReusable(epoch coretypes.Epoch, tookOver bool) bool {
	return epoch > 1 && !tookOver
}
