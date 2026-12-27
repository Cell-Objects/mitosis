package client

import "golang.org/x/sys/unix"

func (l *line) unacked() (bytes int, known bool) {
	known = l.ask(func(fd int) (err error) {
		bytes, err = unix.IoctlGetInt(fd, unix.SIOCOUTQ)
		return err
	})
	return bytes, known
}

func (l *line) unread() (bytes int, known bool) {
	known = l.ask(func(fd int) (err error) {
		bytes, err = unix.IoctlGetInt(fd, unix.SIOCINQ)
		return err
	})
	return bytes, known
}

func (l *line) state() (state uint8, known bool) {
	known = l.ask(func(fd int) error {
		info, err := unix.GetsockoptTCPInfo(fd, unix.IPPROTO_TCP, unix.TCP_INFO)
		if err == nil {
			state = info.State
		}
		return err
	})
	return state, known
}

func (l *line) ask(question func(fd int) error) bool {
	raw, err := l.SyscallConn()
	if err != nil {
		return false
	}
	var refused error
	err = raw.Control(func(fd uintptr) { refused = question(int(fd)) })
	return err == nil && refused == nil
}
