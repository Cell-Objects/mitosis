package wake

import (
	"fmt"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

type PublicationId struct {
	Epoch    uint64
	Sequence uint64
}

func (id PublicationId) String() string {
	return fmt.Sprintf("%016x-%016x", id.Epoch, id.Sequence)
}

func (id PublicationId) Compare(other PublicationId) int {
	switch {
	case id.Epoch != other.Epoch:
		if id.Epoch < other.Epoch {
			return -1
		}
		return 1
	case id.Sequence != other.Sequence:
		if id.Sequence < other.Sequence {
			return -1
		}
		return 1
	default:
		return 0
	}
}

type AlarmSource struct {
	ID       PublicationId
	Position uint64
}

type AlarmSnapshot struct {
	atMs      int64
	armed     bool
	source    AlarmSource
	committed bool
}

func AlarmWithoutWake(atMs option.Opt[int64]) AlarmSnapshot {
	at, armed := atMs.Get()
	return AlarmSnapshot{atMs: at, armed: armed}
}

func AlarmCommitted(atMs option.Opt[int64], source AlarmSource) AlarmSnapshot {
	at, armed := atMs.Get()
	return AlarmSnapshot{atMs: at, armed: armed, source: source, committed: true}
}

func (a AlarmSnapshot) AtMs() (atMs int64, ok bool) { return a.atMs, a.armed }

func (a AlarmSnapshot) Source() (source AlarmSource, ok bool) { return a.source, a.committed }

func (a AlarmSnapshot) SameInstallation(other AlarmSnapshot) bool {
	if a.armed != other.armed || a.atMs != other.atMs || a.committed != other.committed {
		return false
	}
	return !a.committed || a.source.ID == other.source.ID
}

func CivilFromDays(z int64) (year int64, month, day uint32) {
	z += 719_468
	era := z
	if z < 0 {
		era = z - 146_096
	}
	era /= 146_097
	doe := z - era*146_097
	yoe := (doe - doe/1460 + doe/36_524 - doe/146_096) / 365
	doy := doe - (365*yoe + yoe/4 - yoe/100)
	mp := (5*doy + 2) / 153
	d := uint32(doy - (153*mp+2)/5 + 1)
	var m uint32
	if mp < 10 {
		m = uint32(mp + 3)
	} else {
		m = uint32(mp - 9)
	}
	year = yoe + era*400
	if m <= 2 {
		year++
	}
	return year, m, d
}
