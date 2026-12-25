package authority

type LocalRead uint8

const (
	NoLocalRead LocalRead = iota
	ReadToConfirm
	ReadToResume
)

func (l *Lease) RoomsRead() LocalRead {
	current, _ := l.grant()
	l.setRooms(NoLocalRead)
	return current.rooms
}

func (l *Lease) StopResuming() {
	l.ending = true
	if current, _ := l.grant(); current.rooms == ReadToResume {
		l.setRooms(NoLocalRead)
	}
}

func (l *Lease) setRooms(rooms LocalRead) {
	switch stage := l.stage.(type) {
	case held:
		stage.grant.rooms = rooms
		l.stage = stage
	case reading:
		stage.try = stage.try.withRooms(rooms)
		l.stage = stage
	case writing:
		stage.try = stage.try.withRooms(rooms)
		l.stage = stage
	case notStarted, waiting, fenced:
	}
}

func (a attempt) withRooms(rooms LocalRead) attempt {
	switch basis := a.basis.(type) {
	case renewal:
		basis.of.rooms = rooms
		a.basis = basis
	case first:
	}
	return a
}
