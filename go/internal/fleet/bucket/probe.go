package bucket

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

type Verdict struct {
	Violation string
}

func (v Verdict) Conformant() bool { return v.Violation == "" }

func violation(format string, args ...any) Verdict {
	return Verdict{Violation: fmt.Sprintf(format, args...)}
}

func (s *Store) ProbeStartup(ctx context.Context) (Verdict, error) {
	verdict, err := s.ProbeCASSteps(ctx)
	if err != nil {
		if IsUnsupportedOperation(err) {
			return violation("the store does not support conditional writes, so cellobjects cannot acquire a cell"), nil
		}
		return Verdict{}, err
	}
	if !verdict.Conformant() {
		return verdict, nil
	}
	verdict, err = s.probeRange(ctx)
	if err != nil && (IsUnsupportedOperation(err) || KindOf(err) == KindInvalidRange) {
		return violation("the store does not honor ranged reads, so cellobjects cannot read stored cell data"), nil
	}
	return verdict, err
}

func (s *Store) ProbeCAS(ctx context.Context) error {
	verdict, err := s.ProbeCASSteps(ctx)
	if err != nil {
		return err
	}
	if !verdict.Conformant() {
		return errors.New(verdict.Violation)
	}
	return nil
}

func (s *Store) ProbeCASSteps(ctx context.Context) (Verdict, error) {
	key := s.probeKey("cas")
	verdict, err := s.casContract(ctx, key)
	s.dropProbe(ctx, key, "the conditional-write probe could not delete its object")
	return verdict, err
}

func (s *Store) probeKey(kind string) string {
	nanos := max(s.options.Now().UnixMilli(), 0) * 1_000_000
	return fmt.Sprintf("probe/%s-%d-%d-%016x", kind, nanos, os.Getpid(), s.options.Random())
}

func (s *Store) dropProbe(ctx context.Context, key, message string) {
	if err := s.Delete(ctx, key); err != nil {
		s.logger.Warn(message, logline.Error(err))
	}
}

func (s *Store) casContract(ctx context.Context, key string) (Verdict, error) {
	precondition := s.Backend().Precondition()
	ambiguous := func(err error) error {
		return fmt.Errorf("the store answered a conditional write with an error where cellobjects requires a "+
			"clean rejection, so cellobjects cannot tell a lost race from a failed write and reconciles forever; "+
			"the store must answer %s with a rejection: %w", precondition, err)
	}

	var token string
	switch created := s.PutCAS(ctx, key, []byte("probe-create"), IfAbsent()).(type) {
	case outcome.Applied:
		token = created.Token
	case outcome.Rejected:
		return violation("the store rejected a conditional create of an object that does not exist"), nil
	case outcome.NotApplied, outcome.Ambiguous:
		return Verdict{}, fmt.Errorf("the conditional-write probe could not create its object: %w", outcome.WriteErr(created))
	}

	switch again := s.PutCAS(ctx, key, []byte("probe-recreate"), IfAbsent()).(type) {
	case outcome.Rejected:
	case outcome.Applied:
		return violation("the store overwrote an object although the write was conditional on that object "+
			"being absent; the store accepts %s and does not enforce it, so two nodes can own one cell",
			precondition), nil
	case outcome.NotApplied, outcome.Ambiguous:
		return Verdict{}, ambiguous(outcome.WriteErr(again))
	}

	switch updated := s.PutCAS(ctx, key, []byte("probe-update"), IfToken(token)).(type) {
	case outcome.Applied:
	case outcome.Rejected:
		return violation("the store rejected a conditional update that carried the current token; " +
			"CELLOBJECTS_S3_UNQUOTED_IF_MATCH must be 1 for Akamai (Linode) Object Storage and unset for any other store"), nil
	case outcome.NotApplied, outcome.Ambiguous:
		return Verdict{}, fmt.Errorf("the conditional-write probe could not update its object: %w", outcome.WriteErr(updated))
	}

	switch stale := s.PutCAS(ctx, key, []byte("probe-stale"), IfToken(token)).(type) {
	case outcome.Rejected:
	case outcome.Applied:
		return violation("the store applied a conditional write that carried a stale token; the store "+
			"accepts %s and does not enforce it, so two nodes can own one cell", precondition), nil
	case outcome.NotApplied, outcome.Ambiguous:
		return Verdict{}, ambiguous(outcome.WriteErr(stale))
	}
	return Verdict{}, nil
}

func (s *Store) probeRange(ctx context.Context) (Verdict, error) {
	const body, start, length = "cellobjects-range-probe", 6, 5
	key := s.probeKey("range")
	defer s.dropProbe(ctx, key, "the ranged-read probe could not delete its object")
	if err := s.Put(ctx, key, []byte(body)); err != nil {
		return Verdict{}, fmt.Errorf("the ranged-read probe could not create its object: %w", err)
	}
	object, served, err := s.readAll(ctx, s.path(key), GetOptions{Range: Bounded(start, length)})
	if failure := (*bodyFailure)(nil); errors.As(err, &failure) {
		return Verdict{}, failure.labelled("the ranged-read probe could not read its response body")
	}
	if err != nil {
		return Verdict{}, fmt.Errorf("the ranged-read probe could not read %s://%s/%s: %w",
			s.Scheme(), s.Name(), s.key(key), err)
	}
	if object.Offset != start || object.Length != length || string(served) != body[start:start+length] {
		return violation("the store does not honor ranged reads because it returned a different range or " +
			"different bytes"), nil
	}
	return Verdict{}, nil
}
