package durability

import "github.com/Cell-Objects/mitosis-go/go/internal/core/arith"

type ProofWait struct {
	StartedMs uint64
	Ticket    uint64
	BudgetMs  uint64
}

type ProofProgress struct {
	NodeProofMs      uint64
	CaptureSeq       uint64
	CaptureStartedMs uint64
}

const QueuedBudgets uint64 = 6

func ProofDeadline(wait ProofWait, progress ProofProgress) uint64 {
	if progress.CaptureSeq >= wait.Ticket {
		return arith.SatAddU64(max(progress.CaptureStartedMs, wait.StartedMs), wait.BudgetMs)
	}
	anchor := max(progress.NodeProofMs, wait.StartedMs)
	limit := arith.SatAddU64(wait.StartedMs, arith.SatMulU64(wait.BudgetMs, QueuedBudgets))
	return min(arith.SatAddU64(anchor, wait.BudgetMs), limit)
}
