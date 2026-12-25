package config

import (
	"cmp"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

var startOrder = func() []Spec {
	rows := slices.DeleteFunc(slices.Clone(Settings), func(s Spec) bool { return s.At == 0 })
	slices.SortFunc(rows, func(a, b Spec) int { return cmp.Compare(a.At, b.At) })
	return rows
}()

func StartCheck(src Source, environ []string) error {
	for _, s := range startOrder {
		if err := s.startCheck(src, environ); err != nil {
			return err
		}
	}
	return nil
}

func (s Spec) startCheck(src Source, environ []string) error {
	if s.Origin == Removed {
		return s.refuseRemoved(src, environ)
	}
	var err error
	switch s.Check {
	case Unchecked:
	case CheckFlag:
		_, err = Flag(src, s.Name, false)
	case CheckPositive:
		_, err = Uint(src, s.Name, 0, 1, math.MaxUint64)
	case CheckNumber:
		_, err = Uint(src, s.Name, 0, 0, math.MaxUint64)
	case CheckNumberOrEmpty:
		var value string
		if value, _, err = outcome.Get(Text(src, s.Name)); err == nil && value != "" {
			_, err = Uint(src, s.Name, 0, 0, math.MaxUint64)
		}
	}
	return err
}

func (s Spec) refuseRemoved(src Source, environ []string) error {
	if !s.Family {
		if value, set := src(s.Name); set && (value != "" || !s.EmptyInert) {
			return fmt.Errorf("%s is removed; %s", s.Name, s.Instead)
		}
		return nil
	}
	for _, entry := range environ {
		if name, _, _ := strings.Cut(entry, "="); strings.HasPrefix(name, s.Name) {
			return fmt.Errorf("%s is removed; %s", strings.ToValidUTF8(name, "\uFFFD"), s.Instead)
		}
	}
	return nil
}
