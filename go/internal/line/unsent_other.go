//go:build !linux && !darwin

package line

import "syscall"

func LimitUnsent(syscall.RawConn) {}
