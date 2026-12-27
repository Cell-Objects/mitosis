//go:build !linux

package client

func (l *line) unacked() (bytes int, known bool) { return 0, false }

func (l *line) unread() (bytes int, known bool) { return 0, false }

func (l *line) state() (state uint8, known bool) { return 0, false }
