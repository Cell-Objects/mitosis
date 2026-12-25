package outcome

type Write interface {
	isWrite()
}

type Applied struct {
	Token string
}

type Rejected struct {
	Err error
}

type NotApplied struct {
	Err error
}

type Ambiguous struct {
	Err error
}

func (Applied) isWrite()    {}
func (Rejected) isWrite()   {}
func (NotApplied) isWrite() {}
func (Ambiguous) isWrite()  {}

func WriteName(w Write) string {
	switch w.(type) {
	case Applied:
		return "applied"
	case Rejected:
		return "rejected"
	case NotApplied:
		return "not-applied"
	case Ambiguous:
		return "ambiguous"
	}
	return "ambiguous"
}

func Landed(w Write) (token string, ok bool) {
	switch w := w.(type) {
	case Applied:
		return w.Token, true
	case Rejected, NotApplied, Ambiguous:
	}
	return "", false
}

func WriteErr(w Write) error {
	switch w := w.(type) {
	case Applied:
		return nil
	case Rejected:
		return failure(w.Err)
	case NotApplied:
		return failure(w.Err)
	case Ambiguous:
		return failure(w.Err)
	}
	return ErrNoOutcome
}
