package dial

import (
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/line"
	"golang.org/x/sys/unix"
)

func (c *Conn) SetUserTimeout(d time.Duration) error {
	raw, err := c.TCPConn.SyscallConn()
	if err != nil {
		return err
	}
	return line.SetUnacked(raw, d)
}

func (c *Conn) userTimeout() (time.Duration, error) {
	raw, err := c.TCPConn.SyscallConn()
	if err != nil {
		return 0, err
	}
	var ms int
	var get error
	err = raw.Control(func(fd uintptr) {
		ms, get = unix.GetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_USER_TIMEOUT)
	})
	if err != nil {
		return 0, err
	}
	return time.Duration(ms) * time.Millisecond, get
}
