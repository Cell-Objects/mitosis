//go:build !linux

package place

func statIdentity(string) (identity, error) { return identity{}, nil }
