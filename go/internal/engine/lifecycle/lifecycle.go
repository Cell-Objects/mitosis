package lifecycle

type Receiver uint8

const (
	ToCaller Receiver = iota + 1
	ToOrphan
)

type Requester struct{ completed bool }

func (r *Requester) Reply() Receiver {
	if r.completed {
		return ToOrphan
	}
	r.completed = true
	return ToCaller
}

func (r *Requester) Leave() bool { return r.complete() }

func (r *Requester) Lost() bool { return r.complete() }

func (r *Requester) complete() bool {
	if r.completed {
		return false
	}
	r.completed = true
	return true
}

type Ending uint8

const (
	NotEnded Ending = iota
	Cancelled
)

type Responder struct {
	answered bool
	ending   Ending
}

func (r *Responder) Answer() bool {
	if r.answered {
		return false
	}
	r.answered = true
	return true
}

func (r *Responder) End(why Ending) {
	if r.ending == NotEnded {
		r.ending = why
	}
}

func (r *Responder) Returned() (why Ending, owed bool) {
	if !r.Answer() {
		return NotEnded, false
	}
	return r.ending, true
}

type Life struct{ ended bool }

func (l *Life) Replied(admitted bool) bool { return !admitted && l.end() }

func (l *Life) Retired() bool { return l.end() }

func (l *Life) end() bool {
	if l.ended {
		return false
	}
	l.ended = true
	return true
}
