//go:build !linux

package alarm

import "log/slog"

func boottimeNs() int64 { return 0 }

var machine = Clocks{Boottime: boottimeNs, Monotonic: boottimeNs, Raw: boottimeNs}

func CheckClocks(log *slog.Logger) error {
	log.Warn("the node reads the clocks of its stopwatch on Linux only: here its leases are measured on a clock that may stand still "+
		"while the machine sleeps, and that the time service may bend; run a fleet on Linux", "event", "stopwatch_without_clocks")
	return nil
}
