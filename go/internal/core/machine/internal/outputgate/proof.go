package outputgate

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

type Lease uint8

const (
	LeaseOver Lease = iota
	LeaseHeld
)

type save struct {
	room     core.CellId
	epoch    core.Epoch
	position uint64
}

type proof struct{ of save }

func (p proof) covers(s save) bool {
	return p.of.room == s.room && p.of.epoch == s.epoch && p.of.position >= s.position
}

type stored struct{ save save }

type question struct {
	position uint64
	at       stage
}

type stage interface{ isStage() }

type (
	asksStore struct{}
	asksOwner struct{ stored stored }
)

func (asksStore) isStage() {}
func (asksOwner) isStage() {}

func ask(position uint64) question { return question{position: position, at: asksStore{}} }

type verdict interface{ isVerdict() }

type (
	notAsked struct{}
	askOwner struct{ next question }
	proven   struct{ proof proof }
	unproven struct{}
)

func (notAsked) isVerdict() {}
func (askOwner) isVerdict() {}
func (proven) isVerdict()   {}
func (unproven) isVerdict() {}

func (q question) storeSays(about save, result option.Result[uint64, core.Failure], source core.ProofSource) verdict {
	switch q.at.(type) {
	case asksOwner:
		return notAsked{}
	case asksStore:
	}
	position, ok := result.Get()
	if !ok || position < q.position {
		return unproven{}
	}
	found := stored{save: about}
	switch source {
	case core.ProofSourceFleet:
		return proven{proof: proof{of: found.save}}
	case core.ProofSourceBucket:
		return askOwner{next: question{position: q.position, at: asksOwner{stored: found}}}
	}
	return unproven{}
}

func (q question) ownerSays(result option.Result[option.Unit, core.Failure]) verdict {
	var found stored
	switch at := q.at.(type) {
	case asksStore:
		return notAsked{}
	case asksOwner:
		found = at.stored
	}
	if result.IsErr() {
		return unproven{}
	}
	return proven{proof: proof{of: found.save}}
}

func letOut(a answer, rests save, by proof, lease Lease) Release {
	if lease != LeaseHeld {
		return refuse(a, core.RequestErrorNodeFenced)
	}
	if !by.covers(rests) {
		return refuse(a, core.RequestErrorDurabilityUnproven)
	}
	return Release{answer: a, result: option.Ok[core.RequestError](option.Unit{})}
}

func letOutOf(r *room, a answer, lease Lease) (Release, bool) {
	if lease != LeaseHeld {
		return refuse(a, core.RequestErrorNodeFenced), true
	}
	if r.waits.Len() > 0 {
		return Release{}, false
	}
	return Release{answer: a, result: option.Ok[core.RequestError](option.Unit{})}, true
}

func refuse(a answer, why core.RequestError) Release {
	return Release{answer: a, result: option.Err[option.Unit](why)}
}

func loadedProof(of save) proof { return proof{of: of} }

func loadedQuestion(about save, ownerAsked bool) question {
	if ownerAsked {
		return question{position: about.position, at: asksOwner{stored: stored{save: about}}}
	}
	return ask(about.position)
}
