package core

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

type PhaseCount struct {
	Name  string
	Cells uint
}

type DrainPin struct {
	Cell                   CellId
	Request                option.Opt[RequestId]
	ActiveRequestCount     uint
	OutputGateCount        uint
	RegularWebsocketCount  uint
	OutboundWebsocketCount uint
}

type AlarmView struct {
	Firing                      bool
	Op                          OpId
	AtMs                        int64
	Generation                  uint64
	Covered                     bool
	SourceEpoch, SourceSequence uint64
	Draining                    bool
}
