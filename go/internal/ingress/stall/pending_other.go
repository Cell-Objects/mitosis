//go:build !linux

package stall

import "net"

func unacknowledged(net.Conn) (bytes int, known bool) { return 0, false }
