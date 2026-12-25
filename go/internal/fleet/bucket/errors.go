package bucket

import (
	"errors"
	"fmt"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

type Kind int

const (
	KindOther Kind = iota
	KindNotFound
	KindPrecondition
	KindAlreadyExists
	KindNotModified
	KindUnauthenticated
	KindPermissionDenied
	KindInvalidKey
	KindNotSupported
	KindConfig
	KindNotSent
	KindNoToken
	KindInvalidRange
	KindNoBucket
)

func (k Kind) String() string {
	switch k {
	case KindOther:
		return "other"
	case KindNotFound:
		return "not-found"
	case KindPrecondition:
		return "precondition-failed"
	case KindAlreadyExists:
		return "already-exists"
	case KindNotModified:
		return "not-modified"
	case KindUnauthenticated:
		return "unauthenticated"
	case KindPermissionDenied:
		return "permission-denied"
	case KindInvalidKey:
		return "invalid-key"
	case KindNotSupported:
		return "not-supported"
	case KindConfig:
		return "config"
	case KindNotSent:
		return "not-sent"
	case KindNoToken:
		return "no-token"
	case KindInvalidRange:
		return "invalid-range"
	case KindNoBucket:
		return "no-bucket"
	}
	return fmt.Sprintf("kind(%d)", int(k))
}

type Error struct {
	Kind   Kind
	Status int
	Code   string
	Op     string
	Key    string
	Err    error
}

func (e *Error) Error() string {
	if e.Kind == KindConfig && e.Err != nil {
		return e.Err.Error()
	}
	text := e.Op
	if e.Key != "" {
		text += " " + e.Key
	}
	text += ": " + e.Kind.String()
	if e.Status != 0 {
		text += fmt.Sprintf(" (status %d", e.Status)
		if e.Code != "" {
			text += " " + e.Code
		}
		text += ")"
	}
	if e.Err != nil {
		text += ": " + e.Err.Error()
	}
	return text
}

func (e *Error) Unwrap() error { return e.Err }

func KindOf(err error) Kind {
	var e *Error
	if errors.As(err, &e) {
		return e.Kind
	}
	return KindOther
}

func StatusOf(err error) int {
	var e *Error
	if errors.As(err, &e) {
		return e.Status
	}
	return 0
}

func IsNotFound(err error) bool { return err != nil && KindOf(err) == KindNotFound }

func IsUnauthorized(err error) bool {
	if err == nil {
		return false
	}
	switch KindOf(err) {
	case KindUnauthenticated, KindPermissionDenied:
		return true
	case KindOther, KindNotFound, KindPrecondition, KindAlreadyExists, KindNotModified, KindInvalidKey,
		KindNotSupported, KindConfig, KindNotSent, KindNoToken, KindInvalidRange, KindNoBucket:
	}
	switch StatusOf(err) {
	case 401, 403:
		return true
	}
	return false
}

func IsUnsupportedOperation(err error) bool {
	if err == nil {
		return false
	}
	if KindOf(err) == KindNotSupported {
		return true
	}
	switch StatusOf(err) {
	case 405, 501:
		return true
	}
	return false
}

func kindForStatus(status int) Kind {
	switch status {
	case 404:
		return KindNotFound
	case 304:
		return KindNotModified
	case 412:
		return KindPrecondition
	case 409:
		return KindAlreadyExists
	case 403:
		return KindPermissionDenied
	case 401:
		return KindUnauthenticated
	}
	return KindOther
}

func ClassifyCAS(token string, err error) outcome.Write {
	if err == nil {
		return outcome.Applied{Token: token}
	}
	var e *Error
	if !errors.As(err, &e) {
		return outcome.Ambiguous{Err: err}
	}
	if e.transientConflict() {
		return outcome.Ambiguous{Err: err}
	}
	switch e.Kind {
	case KindPrecondition, KindAlreadyExists:
		return outcome.Rejected{Err: err}
	case KindUnauthenticated, KindPermissionDenied, KindNotFound, KindNoBucket,
		KindInvalidKey, KindNotSupported, KindConfig, KindNotSent:
		return outcome.NotApplied{Err: err}
	case KindOther, KindNotModified, KindNoToken, KindInvalidRange:
		return outcome.Ambiguous{Err: err}
	}
	return outcome.Ambiguous{Err: err}
}

func IsTransientConflict(err error) bool {
	var e *Error
	return errors.As(err, &e) && e.transientConflict()
}

func (e *Error) transientConflict() bool {
	return e.Status == 409 && (e.Code == "OperationAborted" || e.Code == "ConditionalRequestConflict")
}
