//go:build !darwin

package fleetclock

import (
	"os"
	"strings"
)

func startID() (string, error) {
	id, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	return strings.TrimSpace(string(id)), err
}
