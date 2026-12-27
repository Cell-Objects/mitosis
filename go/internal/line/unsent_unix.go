//go:build linux || darwin

package line

import (
	"syscall"

	"golang.org/x/sys/unix"
)

func LimitUnsent(raw syscall.RawConn) {
	_ = raw.Control(func(fd uintptr) {
		_ = unix.SetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_NOTSENT_LOWAT, 128<<10)
	})
}
