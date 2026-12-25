//go:build !linux && !darwin

package bucket

import "syscall"

func limitUnsent(_, _ string, _ syscall.RawConn) error { return nil }
