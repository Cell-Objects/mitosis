package core

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/ordered"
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

type StepSafetyObserverSnapshot struct {
	OccupiedCounter     uint
	CapacityHolderIds   ordered.OrderedSet[CellId]
	ActivationPermitIds ordered.OrderedSet[CellId]
	ActivationHolderIds ordered.OrderedSet[CellId]
}
