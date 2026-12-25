//go:build linux

package alarm

import (
	"fmt"
	"log/slog"

	"golang.org/x/sys/unix"
)

var gettime = unix.ClockGettime

func clockNs(id int32) int64 {
	var ts unix.Timespec
	if gettime(id, &ts) != nil {
		return 0
	}
	return ts.Nano()
}

func boottimeNs() int64 { return clockNs(unix.CLOCK_BOOTTIME) }

var machine = Clocks{
	Boottime:  boottimeNs,
	Monotonic: func() int64 { return clockNs(unix.CLOCK_MONOTONIC) },
	Raw:       func() int64 { return clockNs(unix.CLOCK_MONOTONIC_RAW) },
}

func CheckClocks(*slog.Logger) error {
	for _, c := range []struct {
		id         int32
		name, what string
	}{
		{unix.CLOCK_BOOTTIME, "CLOCK_BOOTTIME", "counts the time the machine sleeps"},
		{unix.CLOCK_MONOTONIC_RAW, "CLOCK_MONOTONIC_RAW", "no time service corrects"},
	} {
		var ts unix.Timespec
		if err := gettime(c.id, &ts); err != nil {
			return fmt.Errorf("this machine does not give %s, the clock that %s, and a node's leases are measured on it: "+
				"the node does not start. A sandbox or a seccomp filter refuses clock_gettime: allow it in the container's seccomp "+
				"profile, or run the node outside the sandbox: %w", c.name, c.what, err)
		}
	}
	return nil
}
