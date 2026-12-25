package authority

import (
	"fmt"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
)

func Load(facts core.Facts) (*Lease, []string) {
	from := loader{facts: facts}
	lease := &Lease{node: facts.Node, stage: from.stage()}
	from.say(facts.Fenced != lease.Fenced(), "fenced is %t, but the lease is %s", facts.Fenced, facts.Authority.Stage)
	if _, ok := lease.grant(); !ok {
		from.say(from.rooms() != NoLocalRead, "a node without a lease reads the rooms on its disk")
	}
	from.say(facts.Resuming && facts.Confirming, "the rooms on the disk are both resumed and confirmed")
	return lease, from.left
}

type loader struct {
	facts core.Facts
	left  []string
}

func (f *loader) say(wrong bool, format string, args ...any) {
	if wrong {
		f.left = append(f.left, fmt.Sprintf(format, args...))
	}
}

func (f *loader) stage() stage {
	own := f.facts.Authority
	switch own.Stage {
	case core.AuthorityReading:
		pending, _ := own.Pending.Get()
		return reading{op: own.Op, try: f.attempt(pending), unsure: pending.ReadbackOnly}
	case core.AuthorityWriting:
		pending, _ := own.Pending.Get()
		f.say(pending.ReadbackOnly, "a write that is a read-back")
		return writing{op: own.Op, try: f.attempt(pending)}
	case core.AuthorityHeld:
		lease, _ := own.Held.Get()
		f.say(own.NudgePending, "a nudge waits on a lease that is held")
		f.say(lease.LastAttemptMonoMs != lease.LastOkMonoMs, "the last try to renew began at %d", lease.LastAttemptMonoMs)
		return held{f.grant(lease)}
	case core.AuthorityRetrying:
		spec, _ := own.RetrySpec.Get()
		return waiting{spec: spec, timer: own.RetryTimer, nudged: own.NudgePending}
	case core.AuthorityFenced:
		f.say(own.NudgePending, "a nudge waits on a fenced node")
		return fenced{}
	case core.AuthorityFailed:
		f.say(true, "a lease that failed and is not tried again")
	case core.AuthorityUnstarted:
	}
	f.say(own.NudgePending, "a nudge waits for a lease that nobody asked for")
	return notStarted{}
}

func (f *loader) attempt(pending core.PendingLease) attempt {
	try := attempt{record: pending.Desired, beganMonoMs: pending.AnchorMonoMs, nudged: f.facts.Authority.NudgePending}
	prior, ok := pending.Prior.Get()
	if !ok {
		try.basis = first{spec: pending.Spec, resume: pending.ResumeLocal}
		return try
	}
	f.say(pending.Spec != prior.Spec, "a renewal on other terms than its lease")
	f.say(pending.ResumeLocal, "a renewal that resumes rooms")
	f.say(prior.LastAttemptMonoMs != pending.AnchorMonoMs, "the last try to renew began at %d", prior.LastAttemptMonoMs)
	try.basis = renewal{of: f.grant(prior)}
	return try
}

func (f *loader) grant(lease core.HeldLease) grant {
	return grant{
		spec: lease.Spec, record: lease.Record, beganMonoMs: lease.LastOkMonoMs, timer: lease.TimerGeneration,
		strays: lease.Unresolved, rooms: f.rooms(),
	}
}

func (f *loader) rooms() LocalRead {
	switch {
	case f.facts.Resuming && len(f.facts.Lists.Resuming) == 0:
		return ReadToResume
	case f.facts.Confirming && len(f.facts.Lists.Confirming) == 0:
		return ReadToConfirm
	}
	return NoLocalRead
}

func (l *Lease) Same(facts core.Facts) []string {
	today, _ := Load(facts)
	ours, theirs := l.fields(), today.fields()
	if ours[0] != theirs[0] {
		return []string{fmt.Sprintf("the lease is %s, today %s", ours[0].value, theirs[0].value)}
	}
	var differences []string
	for i, field := range ours {
		if field != theirs[i] {
			differences = append(differences, fmt.Sprintf("%s: %s, today %s", field.name, field.value, theirs[i].value))
		}
	}
	return differences
}

type field struct{ name, value string }

func show(name string, value any) field { return field{name, fmt.Sprintf("%+v", value)} }

func (l *Lease) fields() []field {
	node := show("node", l.node)
	switch stage := l.stage.(type) {
	case notStarted:
		return []field{show("stage", "not started"), node}
	case reading:
		return append([]field{show("stage", "being read, "+stage.try.kind()), node, show("operation", stage.op),
			show("the write before may have landed", stage.unsure)}, stage.try.fields()...)
	case writing:
		return append([]field{show("stage", "being written, "+stage.try.kind()), node, show("operation", stage.op)}, stage.try.fields()...)
	case held:
		return append([]field{show("stage", "held"), node}, stage.grant.fields()...)
	case waiting:
		return []field{show("stage", "waiting to try again"), node, show("terms", stage.spec), show("timer", stage.timer),
			show("nudged", stage.nudged)}
	case fenced:
	}
	return []field{show("stage", "fenced"), node}
}

func (a attempt) kind() string {
	switch a.basis.(type) {
	case renewal:
		return "a renewal"
	case first:
	}
	return "the first"
}

func (a attempt) fields() []field {
	fields := []field{show("record to write", a.record), show("began to write at", a.beganMonoMs), show("nudged", a.nudged)}
	switch basis := a.basis.(type) {
	case first:
		return append(fields, show("terms", basis.spec), show("resumes rooms", basis.resume))
	case renewal:
		return append(fields, basis.of.fields()...)
	}
	return fields
}

func (g grant) fields() []field {
	return []field{show("terms", g.spec), show("record", g.record), show("began at", g.beganMonoMs), show("timers", g.timer),
		show("strays", g.strays), show("reads the rooms", g.rooms)}
}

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
