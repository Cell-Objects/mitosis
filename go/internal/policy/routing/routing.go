package routing

type Attempt uint8

const (
	AttemptNotOwner Attempt = iota
	AttemptNeverConnected
	AttemptAmbiguous
)

type Dispatcher struct {
	retriedNotOwner       bool
	retriedNeverConnected bool
}

func (d *Dispatcher) Redispatch(attempt Attempt) bool {
	switch attempt {
	case AttemptNotOwner:
		if d.retriedNotOwner {
			return false
		}
		d.retriedNotOwner = true
		return true
	case AttemptNeverConnected:
		if d.retriedNeverConnected {
			return false
		}
		d.retriedNeverConnected = true
		return true
	case AttemptAmbiguous:
		return false
	default:
		panic("core: unknown Attempt")
	}
}
