package stall

import (
	"net"
	"syscall"

	"golang.org/x/sys/unix"
)

func unacknowledged(conn net.Conn) (bytes int, known bool) {
	raw, ok := conn.(syscall.Conn)
	if !ok {
		return 0, false
	}
	control, err := raw.SyscallConn()
	if err != nil {
		return 0, false
	}
	failed := control.Control(func(fd uintptr) {
		bytes, err = unix.IoctlGetInt(int(fd), unix.SIOCOUTQ)
	})
	return bytes, failed == nil && err == nil
}
