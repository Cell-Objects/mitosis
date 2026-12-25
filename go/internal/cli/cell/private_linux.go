package cellcmd

import "golang.org/x/sys/unix"

func keepPrivate() error { return unix.Prctl(unix.PR_SET_DUMPABLE, 0, 0, 0, 0) }
