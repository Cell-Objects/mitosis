package authority

import (
	"fmt"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
)

func (l *Lease) CheckDerived() error {
	var records []core.NodeLeaseRecord
	var spec core.NodeLeaseSpec
	switch stage := l.stage.(type) {
	case reading:
		records, spec = append(records, stage.try.record), stage.try.spec()
	case writing:
		records, spec = append(records, stage.try.record), stage.try.spec()
	case held:
		spec = stage.grant.spec
	case notStarted, waiting, fenced:
	}
	if current, ok := l.grant(); ok {
		if len(current.strays) > maxStrays {
			return fmt.Errorf("%d strays, more than %d", len(current.strays), maxStrays)
		}
		records = append(append(records, current.record), current.strays...)
	}
	for _, record := range records {
		want := core.NodeLeaseRecord{
			Node: l.node, Addr: spec.Addr, PeerProtocol: spec.PeerProtocol, Generation: spec.Generation,
			ExpiresMs: record.ExpiresMs, LogState: record.LogState, Etag: record.Etag,
		}
		if record != want {
			return fmt.Errorf("the record %+v is not this node's, which is %+v", record, want)
		}
	}
	return nil
}

func (a attempt) spec() core.NodeLeaseSpec {
	switch basis := a.basis.(type) {
	case first:
		return basis.spec
	case renewal:
		return basis.of.spec
	}
	return core.NodeLeaseSpec{}
}
