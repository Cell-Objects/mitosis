package ltxerr

import (
	"errors"
	"io/fs"
)

var (
	ErrNoSnapshots      = errors.New("no snapshots available")
	ErrChecksumMismatch = errors.New("invalid replica, checksum mismatch")
	ErrLTXCorrupted     = errors.New("ltx file corrupted")
	ErrLTXMissing       = errors.New("ltx file missing")
	ErrTxNotAvailable   = errors.New("transaction not available")
	ErrForbidden        = errors.New("the object store refused the credential")
)

const (
	hintMissing = "LTX file is missing. This can happen after VACUUM, manual checkpoint, " +
		"or state corruption. Run 'litestream reset <db>' or delete the " +
		".sqlite-litestream directory and restart."
	hintCorrupted = "LTX file is corrupted. Delete the .sqlite-litestream directory and " +
		"restart to recover from replica."
)

type LTXError struct {
	Op               string
	Path             string
	Level            int
	MinTXID, MaxTXID uint64
	Err              error
	Hint             string
}

func New(op, path string, level int, minTXID, maxTXID uint64, err error) *LTXError {
	e := &LTXError{Op: op, Path: path, Level: level, MinTXID: minTXID, MaxTXID: maxTXID, Err: err}
	switch {
	case errors.Is(err, fs.ErrNotExist), errors.Is(err, ErrLTXMissing):
		e.Hint = hintMissing
	case errors.Is(err, ErrLTXCorrupted), errors.Is(err, ErrChecksumMismatch):
		e.Hint = hintCorrupted
	}
	return e
}

func (e *LTXError) Error() string {
	if e.Path != "" {
		return e.Op + " ltx file " + e.Path + ": " + e.Err.Error()
	}
	return e.Op + " ltx file: " + e.Err.Error()
}

func (e *LTXError) Unwrap() error { return e.Err }

func (e *LTXError) IsAutoRecoverable() bool {
	return errors.Is(e.Err, fs.ErrNotExist) ||
		errors.Is(e.Err, ErrLTXMissing) ||
		errors.Is(e.Err, ErrLTXCorrupted) ||
		errors.Is(e.Err, ErrChecksumMismatch)
}
