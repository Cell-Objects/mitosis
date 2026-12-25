//go:build !linux

package line

import "time"

func setUnacked(uintptr, time.Duration) error { return nil }

func unackedOf(uintptr) (time.Duration, error) { return 0, nil }

func sinceData(uintptr) time.Duration { return 0 }
