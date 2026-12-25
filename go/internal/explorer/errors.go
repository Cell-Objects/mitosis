package explorer

import (
	"errors"
	"fmt"

	"github.com/Cell-Objects/mitosis-go/go/internal/explorer/image"
)

var (
	ErrNothingDeployed = errors.New("nothing is deployed here; to find an object by its name, say whose class it is with --script")
	ErrNoTable         = errors.New("there is no such table")
	ErrView            = errors.New("it is a view: a view runs a query, and only tables are opened")
	ErrAfter           = errors.New("this is no mark of a next page of this table")
	ErrTooLong         = errors.New("the look took too long and was stopped")
)

type CannotShowError struct {
	Table string
	Why   error
}

func (e *CannotShowError) Error() string {
	return fmt.Sprintf("the table %q cannot be shown: %v", e.Table, e.Why)
}
func (e *CannotShowError) Unwrap() error { return e.Why }

type QuestionError struct {
	Code Code
	Text string
}

func (e *QuestionError) Error() string { return e.Text }

type Code string

const (
	BadQuestion     Code = "bad_question"
	ReservedClass   Code = "reserved_class"
	NothingDeployed Code = "nothing_deployed"
	NoTable         Code = "no_table"
	BadAfter        Code = "bad_after"
	CannotShow      Code = "cannot_show"
	Failed          Code = "failed"
)

func CodeOf(err error) Code {
	asked, table, large := (*QuestionError)(nil), (*CannotShowError)(nil), image.TooLargeError{}
	switch {
	case errors.As(err, &asked):
		return asked.Code
	case errors.Is(err, ErrNothingDeployed):
		return NothingDeployed
	case errors.Is(err, ErrNoTable):
		return NoTable
	case errors.Is(err, ErrAfter):
		return BadAfter
	case errors.Is(err, ErrView), errors.Is(err, ErrTooLong), errors.Is(err, image.ErrReadLimit), errors.As(err, &large), errors.As(err, &table):
		return CannotShow
	}
	return Failed
}
