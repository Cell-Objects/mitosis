//go:build !linux

package dial

import "time"

func (c *Conn) SetUserTimeout(time.Duration) error { return nil }

func (c *Conn) userTimeout() (time.Duration, error) { return 0, nil }
