package logtier

import (
	"iter"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/coretypes"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/ordered"
)

type Offset = uint64

type LogState uint8

const (
	LogStateOpen LogState = iota
	LogStateRecovering
	LogStateSealed
)

func (s LogState) String() string {
	switch s {
	case LogStateOpen:
		return "Open"
	case LogStateRecovering:
		return "Recovering"
	case LogStateSealed:
		return "Sealed"
	}
	return coretypes.UnknownVariant("LogState", uint8(s))
}

type LogRecord struct {
	Epoch     coretypes.Epoch
	Ensemble  ordered.OrderedSet[coretypes.NodeId]
	Tiered    Offset
	State     LogState
	Claimant  *coretypes.NodeId
	ClaimedMs *uint64
}

func (r LogRecord) Clone() LogRecord {
	r.Ensemble = r.Ensemble.Clone()
	return r
}

func (r LogRecord) Equal(other LogRecord) bool {
	return r.Epoch == other.Epoch &&
		r.Ensemble.Equal(&other.Ensemble) &&
		r.Tiered == other.Tiered &&
		r.State == other.State &&
		equalPtr(r.Claimant, other.Claimant) &&
		equalPtr(r.ClaimedMs, other.ClaimedMs)
}

func equalPtr[T comparable](a, b *T) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func CreateRecord(ensemble ordered.OrderedSet[coretypes.NodeId], bucketEnd Offset) (LogRecord, bool) {
	if ensemble.Len() == 0 {
		return LogRecord{}, false
	}
	return LogRecord{
		Epoch:     1,
		Ensemble:  ensemble,
		Tiered:    bucketEnd,
		State:     LogStateOpen,
		Claimant:  nil,
		ClaimedMs: nil,
	}, true
}

type FollowerLog struct {
	FragmentEpoch coretypes.Epoch
	Base          Offset
	End           Offset
	SealedTo      coretypes.Epoch
}

func JoinFollowerLog(fragmentEpoch coretypes.Epoch, base Offset) FollowerLog {
	return FollowerLog{
		FragmentEpoch: fragmentEpoch,
		Base:          base,
		End:           base,
		SealedTo:      0,
	}
}

func (f *FollowerLog) AcceptAppend(epoch coretypes.Epoch, offset Offset) bool {
	if epoch != f.FragmentEpoch || epoch <= f.SealedTo || offset != f.End+1 {
		return false
	}
	f.End = offset
	return true
}

func (f *FollowerLog) Seal(epoch coretypes.Epoch) Offset {
	if epoch > f.SealedTo {
		f.SealedTo = epoch
	}
	return f.End
}

func (f *FollowerLog) Truncate(tiered Offset) {
	if tiered > f.Base {
		f.Base = tiered
	}
}

type LeaderView struct {
	Epoch    coretypes.Epoch
	Ensemble ordered.OrderedSet[coretypes.NodeId]
}

func (v LeaderView) Clone() LeaderView {
	v.Ensemble = v.Ensemble.Clone()
	return v
}

func (v LeaderView) Equal(other LeaderView) bool {
	return v.Epoch == other.Epoch && v.Ensemble.Equal(&other.Ensemble)
}

func AckFleetAllowed(view *LeaderView, ends *ordered.OrderedMap[coretypes.NodeId, Offset], next Offset) bool {
	if view.Ensemble.Len() == 0 {
		return false
	}
	for member := range view.Ensemble.Range() {
		end, ok := ends.Get(member)
		if !ok || end < next {
			return false
		}
	}
	return true
}

type ReconfigPlan struct {
	TierThrough Offset
	Record      LogRecord
}

func (p ReconfigPlan) Clone() ReconfigPlan {
	p.Record = p.Record.Clone()
	return p
}

func (p ReconfigPlan) Equal(other ReconfigPlan) bool {
	return p.TierThrough == other.TierThrough && p.Record.Equal(other.Record)
}

func PlanReconfigure(current *LogRecord, logEnd Offset, ensemble ordered.OrderedSet[coretypes.NodeId]) (ReconfigPlan, bool) {
	if current.State != LogStateOpen || ensemble.Len() == 0 || ensemble.Equal(&current.Ensemble) {
		return ReconfigPlan{}, false
	}
	return ReconfigPlan{
		TierThrough: logEnd,
		Record: LogRecord{
			Epoch:     current.Epoch + 1,
			Ensemble:  ensemble,
			Tiered:    logEnd,
			State:     LogStateOpen,
			Claimant:  nil,
			ClaimedMs: nil,
		},
	}, true
}

func StartRecovery(record *LogRecord, claimant string, nowMs uint64) (LogRecord, bool) {
	if record.State != LogStateOpen {
		return LogRecord{}, false
	}
	next := record.Clone()
	next.State = LogStateRecovering
	next.Claimant = new(claimant)
	next.ClaimedMs = new(nowMs)
	return next, true
}

func RecoveryClaimedBy(record *LogRecord, claimant string) bool {
	return record.State == LogStateRecovering && record.Claimant != nil && *record.Claimant == claimant
}

func RecoveryClaimLive(record *LogRecord, nowMs, staleAfterMs uint64) bool {
	if record.State != LogStateRecovering || record.Claimant == nil {
		return false
	}
	return record.ClaimedMs != nil && arith.SatSubU64(nowMs, *record.ClaimedMs) < staleAfterMs
}

func RefreshRecovery(record *LogRecord, claimant string, nowMs uint64) (LogRecord, bool) {
	if !RecoveryClaimedBy(record, claimant) {
		return LogRecord{}, false
	}
	next := record.Clone()
	next.ClaimedMs = new(nowMs)
	return next, true
}

func TakeOverRecovery(record *LogRecord, claimant string, nowMs, staleAfterMs uint64) (LogRecord, bool) {
	if record.State != LogStateRecovering || RecoveryClaimLive(record, nowMs, staleAfterMs) {
		return LogRecord{}, false
	}
	next := record.Clone()
	next.Claimant = new(claimant)
	next.ClaimedMs = new(nowMs)
	return next, true
}

func Certify(tiered, sealedEnd Offset) Offset {
	return max(tiered, sealedEnd)
}

func FinishRecovery(record *LogRecord, cert Offset) (LogRecord, bool) {
	if record.State != LogStateRecovering {
		return LogRecord{}, false
	}
	next := record.Clone()
	next.Tiered = cert
	next.State = LogStateSealed
	next.Claimant = nil
	next.ClaimedMs = nil
	return next, true
}

type TakeoverGate uint8

const (
	TakeoverGateBucketComplete TakeoverGate = iota
	TakeoverGateRecoverFirst
)

func (g TakeoverGate) String() string {
	switch g {
	case TakeoverGateBucketComplete:
		return "BucketComplete"
	case TakeoverGateRecoverFirst:
		return "RecoverFirst"
	}
	return coretypes.UnknownVariant("TakeoverGate", uint8(g))
}

func LogTierTakeoverGate(record *LogRecord) TakeoverGate {
	switch {
	case record == nil:
		return TakeoverGateBucketComplete
	case record.State == LogStateSealed:
		return TakeoverGateBucketComplete
	default:
		return TakeoverGateRecoverFirst
	}
}

type MaintainStepKind uint8

const (
	MaintainStepCreateFresh MaintainStepKind = iota
	MaintainStepReopen
	MaintainStepWait
)

func (k MaintainStepKind) String() string {
	switch k {
	case MaintainStepCreateFresh:
		return "CreateFresh"
	case MaintainStepReopen:
		return "Reopen"
	case MaintainStepWait:
		return "Wait"
	}
	return coretypes.UnknownVariant("MaintainStepKind", uint8(k))
}

type MaintainStep struct {
	Kind  MaintainStepKind
	Epoch coretypes.Epoch
}

func LogTierMaintainStep(record *LogRecord) MaintainStep {
	switch {
	case record == nil:
		return MaintainStep{Kind: MaintainStepCreateFresh, Epoch: 0}
	case record.State == LogStateRecovering:
		return MaintainStep{Kind: MaintainStepWait, Epoch: 0}
	default:
		return MaintainStep{Kind: MaintainStepReopen, Epoch: record.Epoch + 1}
	}
}

func GracefulSealAllowed(record *LogRecord, epoch coretypes.Epoch, batchInFlight, perCellComplete bool) bool {
	return record.State == LogStateOpen && record.Epoch == epoch && !batchInFlight && perCellComplete
}

func BundleCreditAllowed(record *LogRecord, epoch coretypes.Epoch) bool {
	return record != nil && record.Epoch == epoch && record.State == LogStateOpen
}

func BundleDeletable(rows iter.Seq2[uint64, uint64]) bool {
	for txid, covered := range rows {
		if txid > covered {
			return false
		}
	}
	return true
}

func FragmentClosed(record *LogRecord, fragmentEpoch coretypes.Epoch) bool {
	return record.Epoch > fragmentEpoch ||
		(record.Epoch == fragmentEpoch && record.State == LogStateSealed)
}

func MayReconfigure(batchInFlight, allShippedCovered bool) bool {
	return !batchInFlight && allShippedCovered
}

type shipLedgerEntry[Batch any] struct {
	lastSeq Offset
	batch   Batch
}

type ShipLedger[Batch any] struct {
	epoch       coretypes.Epoch
	coveredSeq  Offset
	outstanding []shipLedgerEntry[Batch]
}

func (l *ShipLedger[Batch]) ObserveEpoch(epoch coretypes.Epoch) {
	if epoch != l.epoch {
		l.epoch = epoch
		l.outstanding = nil
		l.coveredSeq = 0
	}
}

func (l *ShipLedger[Batch]) Shipped(lastSeq Offset, batch Batch) {
	l.outstanding = append(l.outstanding, shipLedgerEntry[Batch]{lastSeq: lastSeq, batch: batch})
}

func (l *ShipLedger[Batch]) Advance(covered func(batch *Batch) bool) {
	for len(l.outstanding) > 0 {
		front := &l.outstanding[0]
		if !covered(&front.batch) {
			break
		}
		l.coveredSeq = front.lastSeq
		*front = shipLedgerEntry[Batch]{}
		l.outstanding = l.outstanding[1:]
	}
	if len(l.outstanding) == 0 {
		l.outstanding = nil
	}
}

func (l *ShipLedger[Batch]) CoveredSeq() Offset {
	return l.coveredSeq
}

type Shortfall uint8

const (
	ShortfallNoPeer Shortfall = iota
	ShortfallNoEligiblePeer
)

func (s Shortfall) String() string {
	switch s {
	case ShortfallNoPeer:
		return "NoPeer"
	case ShortfallNoEligiblePeer:
		return "NoEligiblePeer"
	}
	return coretypes.UnknownVariant("Shortfall", uint8(s))
}

func FleetShortfall(livePeers uint, nowMs uint64, lastMs *uint64, intervalMs uint64) (Shortfall, bool) {
	if lastMs != nil && arith.SatSubU64(nowMs, *lastMs) < intervalMs {
		return 0, false
	}
	if livePeers == 0 {
		return ShortfallNoPeer, true
	}
	return ShortfallNoEligiblePeer, true
}

func SealedAbsent() LogRecord {
	return LogRecord{State: LogStateSealed}
}
