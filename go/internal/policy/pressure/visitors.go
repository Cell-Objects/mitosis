package pressure

import (
	"math"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

type Visitors struct {
	Connections     int
	UnfinishedBytes int64
	UnreadBytes     int64
	Uploads         int
}

const (
	unknownCeiling         uint64 = 4 << 30 / 5 * 4
	visitorBytes                  = 32 << 10
	connectionsMemoryShare        = 4
	connectionsFilesShare         = 2
	minConnections                = 64
	unfinishedMemoryShare         = 8
	minUnfinished          uint64 = 128 << 20
	uploadsShare                  = 4
)

func VisitorConnections(ceiling option.Opt[uint64], openFiles uint64) int {
	byMemory := ceiling.UnwrapOr(unknownCeiling) / connectionsMemoryShare / visitorBytes
	return int(max(min(byMemory, openFiles/connectionsFilesShare), minConnections))
}

func UnreadBytes(ceiling option.Opt[uint64]) int64 { return UnfinishedBytes(ceiling) }

func UnfinishedBytes(ceiling option.Opt[uint64]) int64 {
	return int64(min(max(ceiling.UnwrapOr(unknownCeiling)/unfinishedMemoryShare, minUnfinished), math.MaxInt64))
}

func UploadPlaces(line int, limit uint64) int {
	places := uint64(line)
	if limit > 0 {
		places = min(places, limit)
	}
	return int(max(places/uploadsShare, 1))
}
