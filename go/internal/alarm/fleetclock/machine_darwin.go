package fleetclock

import "golang.org/x/sys/unix"

func startID() (string, error) { return unix.Sysctl("kern.bootsessionuuid") }
