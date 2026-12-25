package authority

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

type Step interface{ isStep() }

type (
	Read struct {
		Op          core.OpId
		HeldUntilMs option.Opt[uint64]
	}

	Write struct {
		Op          core.OpId
		Guard       core.CasGuard
		Record      core.NodeLeaseRecord
		HeldUntilMs option.Opt[uint64]
	}

	SetRenewTimer struct{ Timer, AtMonoMs uint64 }

	SetFenceTimer struct{ Timer, AtMonoMs uint64 }

	BecameOwner struct{}

	ResumedRooms struct{}

	Lost struct{}

	Halt struct{ Reason core.HaltReason }
)

func (Read) isStep()          {}
func (Write) isStep()         {}
func (SetRenewTimer) isStep() {}
func (SetFenceTimer) isStep() {}
func (BecameOwner) isStep()   {}
func (ResumedRooms) isStep()  {}
func (Lost) isStep()          {}
func (Halt) isStep()          {}
