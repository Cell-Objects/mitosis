package takeover

import (
	"context"
	"fmt"
	"log/slog"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/logtier"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

func mustRecover(log *logtier.LogRecord) bool {
	return logtier.LogTierTakeoverGate(log) == logtier.TakeoverGateRecoverFirst
}

func (r *Recoverer) EnsureRecovered(ctx context.Context, prior string) (err error) {
	ctx, sp := span(ctx, "nodelog.takeover.ensure_recovered", slog.String("prior", prior), slog.String("node", r.Node))
	defer func() { sp.End(trace.Err(err)) }()
	if err := r.RecoverSelf(ctx); err != nil {
		return err
	}
	if prior == "" || prior == r.Node {
		decided(ctx, "nodelog.takeover.ensure_recovered.skip", "no prior owner, or this node", slog.String("prior", prior))
		return nil
	}
	for range absentSealTries {
		record, found, err := outcome.Get(r.Records.Read(ctx, prior))
		if err == nil && !found {
			sealed, err := r.sealAbsentLog(ctx, prior)
			if err != nil || sealed {
				return err
			}
			continue
		}
		return r.recoverFound(ctx, prior, record, found, err)
	}
	return fmt.Errorf("sealing the absent log of %s lost every CAS race", prior)
}

const absentSealTries = 5

func (r *Recoverer) sealAbsentLog(ctx context.Context, node string) (bool, error) {
	lease, token, found, err := outcome.GetVersion(r.Leases.ReadLease(ctx, node))
	if err != nil || !found {
		return err == nil, err
	}
	if lease.Log != nil {
		return false, nil
	}
	if now, expires := r.Clock.WallMs(), r.expires(lease); expires > now {
		return false, fmt.Errorf("refusing to take over from %s: its lease is live again (expires in %dms)", node, expires-now)
	}
	applied, err := outcome.Accepted(r.Records.WriteDead(ctx, node, Record{Lease: lease, Token: token}, logtier.SealedAbsent()))
	decided(ctx, "nodelog.takeover.seal_absent", "a dead lease that never opened a log", slog.String("node", node),
		slog.Bool("applied", applied), trace.Err(err))
	return applied, err
}

func (r *Recoverer) recoverFound(ctx context.Context, prior string, record Record, found bool, err error) error {
	if err != nil || !found || !mustRecover(&record.Log) {
		if trace.NodeLog.On() {
			reason := "the prior owner's log is sealed or absent"
			if err != nil {
				reason = "the prior owner's record could not be read"
			} else if !found {
				reason = "the prior owner has no record"
			}
			decided(ctx, "nodelog.takeover.ensure_recovered.skip", reason, slog.String("prior", prior),
				slog.Bool("found", found), slog.Any("log", record.Log), trace.Err(err))
		}
		return err
	}
	return r.recoverAs(ctx, prior+"/"+record.Lease.Generation, requesting)
}

func (r *Recoverer) RecoverSelf(ctx context.Context) (err error) {
	if r.predecessorsClean.Load() {
		return nil
	}
	ctx, sp := span(ctx, "nodelog.takeover.recover_self", slog.String("node", r.Node), slog.String("session", r.Session))
	defer func() { sp.End(trace.Err(err)) }()
	record, found, err := outcome.Get(r.Records.Read(ctx, r.Node))
	if err != nil {
		return err
	}
	if found {
		session := r.Node + "/" + record.Lease.Generation
		if session != r.Session && mustRecover(&record.Log) {
			r.Log.Info("recovering a predecessor session's node log", "session", session)
			if err := r.recoverAs(ctx, session, booting); err != nil {
				return err
			}
		}
	}
	if err := r.gcStaleGenerations(ctx); err != nil {
		r.Log.Warn("stale-generation bundle GC failed; retried at the next restart", logline.Error(err))
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	r.predecessorsClean.Store(true)
	return nil
}

func recoveryObject(name string) bool {
	return strings.HasPrefix(name, "bundle/") || strings.HasPrefix(name, "recovered/")
}

func (r *Recoverer) gcStaleGenerations(ctx context.Context) error {
	prefix := "log/" + r.Node + "/"
	listed, err := r.Bucket.List(ctx, prefix)
	if err != nil {
		return err
	}
	current, found, err := outcome.Get(r.Records.Read(ctx, r.Node))
	if err != nil {
		return err
	}
	var stale []string
	for _, object := range listed {
		rest, ok := strings.CutPrefix(object.Key, prefix)
		if !ok {
			continue
		}
		generation, name, ok := strings.Cut(rest, "/")
		if !ok || !recoveryObject(name) || r.Node+"/"+generation == r.Session {
			continue
		}
		if found && generation == current.Lease.Generation && mustRecover(&current.Log) {
			continue
		}
		stale = append(stale, object.Key)
	}
	return r.deleteAll(ctx, r.Node+" (stale generations)", stale)
}

func (r *Recoverer) deleteAll(ctx context.Context, owner string, keys []string) error {
	if len(keys) == 0 {
		return nil
	}
	if gone := r.Bucket.DeleteMany(ctx, keys); len(gone) != len(keys) {
		return fmt.Errorf("%d of %d recovery objects survived the delete", len(keys)-len(gone), len(keys))
	}
	r.Log.Info("recovery objects of a sealed session retired", "session", owner, "objects", len(keys))
	return nil
}
