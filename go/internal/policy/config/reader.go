package config

import "github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"

type Reader struct {
	Source Source             `required:"where the settings are read"`
	Words  func(*Error) error `optional:"a refusal has the start check's words"`
	err    error
}

func (r *Reader) Err() error { return r.err }

func (r *Reader) Refuse(err error) {
	if r.err == nil {
		r.err = err
	}
}

func (r *Reader) note(err error) {
	if err == nil || r.err != nil {
		return
	}
	if bad, ok := err.(*Error); ok && r.Words != nil {
		err = r.Words(bad)
	}
	r.err = err
}

func (r *Reader) Raw(name string) (value string, set bool) { return Raw(r.Source, name) }

func (r *Reader) Text(name string) (value string, set bool) {
	value, set, err := outcome.Get(Text(r.Source, name))
	r.note(err)
	return value, set
}

func (r *Reader) Uint(name string, fallback, min, max uint64) uint64 {
	value, err := Uint(r.Source, name, fallback, min, max)
	r.note(err)
	return value
}

func (r *Reader) Digits(name string, fallback, min, max uint64) uint64 {
	value, err := Digits(r.Source, name, fallback, min, max)
	r.note(err)
	return value
}

func (r *Reader) Int(name string, fallback int64) int64 {
	value, err := Int(r.Source, name, fallback)
	r.note(err)
	return value
}

func (r *Reader) Flag(name string, fallback bool) bool {
	value, err := Flag(r.Source, name, fallback)
	if err != nil {
		r.note(err)
		return fallback
	}
	return value
}
