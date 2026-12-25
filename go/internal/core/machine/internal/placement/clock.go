package placement

import "github.com/Cell-Objects/mitosis-go/go/internal/core"

type Now struct {
	Ms     uint64
	MonoMs uint64
}

func older(a, b core.RemoteLeaseDeadline) bool {
	aMs, aMono := a.Ends()
	bMs, bMono := b.Ends()
	return aMs < bMs && aMono < bMono
}

func ends(expiresMs, askedMonoMs, answeredMs uint64) core.RemoteLeaseDeadline {
	return core.ObservedRemoteLeaseDeadline(expiresMs, askedMonoMs, answeredMs)
}

func (n Now) before(end core.RemoteLeaseDeadline) bool { return end.Live(n.Ms, n.MonoMs) }

func heldAt(expiresMs, momentMs uint64) bool { return expiresMs > momentMs }
