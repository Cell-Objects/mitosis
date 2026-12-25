package dial

import (
	"context"
	"errors"
	"net"
	"strconv"
	"strings"
	"syscall"
)

func ErrorText(err error) string {
	var denied *Denied
	var limit *LimitError
	var errno syscall.Errno
	var dns *net.DNSError
	switch {
	case errors.As(err, &denied):
		return denied.Error()
	case errors.As(err, &limit):
		return limit.Error()
	case errors.As(err, &errno):
		return osText(errno)
	case errors.As(err, &dns):
		if dns.IsNotFound {
			return "failed to lookup address information: Name or service not known"
		}
		return "failed to lookup address information: Temporary failure in name resolution"
	case errors.Is(err, context.DeadlineExceeded):
		return osText(syscall.ETIMEDOUT)
	}
	return err.Error()
}

func osText(errno syscall.Errno) string {
	text := errno.Error()
	return strings.ToUpper(text[:1]) + text[1:] + " (os error " + strconv.Itoa(int(errno)) + ")"
}
