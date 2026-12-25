package core

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

type RemoteLeaseDeadline struct {
	expiresMs     uint64
	expiresMonoMs uint64
}

func ObservedRemoteLeaseDeadline(expiresMs, issuedMonoMs, receivedMs uint64) RemoteLeaseDeadline {
	return RemoteLeaseDeadline{
		expiresMs:     expiresMs,
		expiresMonoMs: arith.SatAddU64(issuedMonoMs, arith.SatSubU64(expiresMs, receivedMs)),
	}
}

func (d RemoteLeaseDeadline) Live(nowMs, nowMonoMs uint64) bool {
	return nowMs < d.expiresMs && nowMonoMs < d.expiresMonoMs
}

func (d RemoteLeaseDeadline) Ends() (wallMs, monoMs uint64) { return d.expiresMs, d.expiresMonoMs }

func ForeignLiveLease(record NodeLeaseRecord, spec NodeLeaseSpec, nowMs uint64) bool {
	return record.Generation != spec.Generation && record.ExpiresMs > nowMs &&
		!arith.MaybeEqual(spec.ResumeGeneration, option.Some(record.Generation))
}
