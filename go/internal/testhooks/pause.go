//go:build !cellobjects_testhooks

package testhooks

const Enabled = false

func Pause(point, cell string, describe func() string) {}

func PauseCells(point string, cells func() []string, describe func() string) {}

func Recording() bool { return false }

func SetSession(string) {}

func Proof(ProofRecord) {}

func Ensemble(uint64, func() []string, func() bool) {}

func WallShiftMs() int64 { return 0 }

func Machine() string { return "" }
