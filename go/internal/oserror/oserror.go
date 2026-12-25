package oserror

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"strings"
	"syscall"
)

func Rust(err error) error {
	errno, ok := systemErrno(err)
	if !ok {
		return err
	}
	text := errno.Error()
	return rustError{
		text:  fmt.Sprintf("%s%s (os error %d)", strings.ToUpper(text[:1]), text[1:], int(errno)),
		errno: errno,
	}
}

func systemErrno(err error) (syscall.Errno, bool) {
	var inner error
	switch e := err.(type) {
	case syscall.Errno:
		return e, true
	case *fs.PathError:
		inner = e.Err
	case *os.LinkError:
		inner = e.Err
	case *os.SyscallError:
		inner = e.Err
	case *exec.Error:
		return syscall.ENOENT, errors.Is(e.Err, exec.ErrNotFound)
	default:
		return 0, false
	}
	errno, ok := inner.(syscall.Errno)
	return errno, ok
}

type rustError struct {
	text  string
	errno syscall.Errno
}

func (e rustError) Error() string { return e.text }
func (e rustError) Unwrap() error { return e.errno }
