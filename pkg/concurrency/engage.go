// Package concurrency is the autoscaling setup shared by the migrate, move and
// sync runners: given the Aurora probe for every target server, Engage decides
// whether autoscaling engages, derives the thread and flush bounds (Derive),
// and overrides the configured thread counts when it does. On an instance too
// small to scale it selects small-instance mode instead, which fixes every pool at
// one worker and shrinks the copy chunks. Either way, on Aurora the thread
// counts come from the instance, not from --threads and --write-threads,
// except where autoscaling falls back (a failed probe or a non-Aurora sibling
// target).
//
// The three runners used to each derive these with their own copy of the
// rules. What stays with each runner is genuinely topology-specific: which
// servers it watches and how many targets share each one. Fitting the bounds
// to a runner's connection pool is the runner's, after Engage
// (dbconn.ReadBoundsForPool).
package concurrency

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"math"
	"runtime"

	"github.com/block/spirit/pkg/autoscale"
	"github.com/block/spirit/pkg/copier"
	"github.com/block/spirit/pkg/flags"
	"github.com/block/spirit/pkg/throttler"
)

// Target is one distinct target server a runner watches for load. Targets
// that share a server (schemas on one host) are one Target with Shards > 1:
// they share its capacity, so they must share its budget.
type Target struct {
	// DB reads the server's vCPU count.
	DB *sql.DB
	// Aurora is the probe that built this server's load throttlers. Sizing
	// from the same result is what makes the signal autoscaling scales against
	// the one throttling the run.
	Aurora throttler.AuroraResult
	// Shards is how many targets live on this server. Zero means one.
	Shards int
	// Name labels log lines. Empty for single-target runners.
	Name string
}

// Source is one distinct source server the readers read when it is not a
// target server.
type Source struct {
	// DB reads the server's vCPU count.
	DB *sql.DB
	// Handles is how many sources (schemas) live on this server. Zero means
	// one. A checksum worker queries every source handle at once, so they share
	// the server's checksum read budget; a copy reader reads one per chunk.
	Handles int
}

// Request is everything Engage needs beyond the flags.
type Request struct {
	// Targets holds one entry per distinct target server. Autoscaling engages
	// only when every one supplies an Aurora load signal. Small-instance mode is
	// selected instead when any one confirmed as Aurora is below
	// autoscale.MinVCPUs, whatever the others are.
	Targets []Target
	// Sources is how many change feeds fan their flushes out to the targets.
	// Zero means one.
	Sources int
	// VCPUs reads a target's vCPU count. Nil means throttler.AuroraVCPUs; tests
	// replace it because CI has no Aurora instance.
	VCPUs func(context.Context, *sql.DB) (int, error)
	// ReadSources holds one entry per distinct source server the readers read,
	// set only when no source is also a target server (host.Disjoint). The read
	// bounds are then capped by the sources (see capReadsBySources). Nil means
	// the readers read a watched target server, as a migration's do, and the
	// target bounds apply to them.
	ReadSources []Source
	// SourceVCPUs reads a source's vCPU count, zero when the source is not
	// Aurora. Nil means throttler.IsAurora then throttler.AuroraVCPUs; tests
	// replace it.
	SourceVCPUs func(context.Context, *sql.DB) (int, error)
	// ClientCeiling bounds derived counts by this host's CPU. Zero means
	// autoscale.ClientCeiling().
	ClientCeiling int
	// NewHosts declares that the target servers serve nothing but this run,
	// so each target gets at least autoscale.NewHostMinWriteThreads write
	// workers. The write floor is the only autoscaling difference today; more
	// are likely to follow, since a server no client depends on can be loaded
	// harder than a serving one. Add them behind this field.
	NewHosts bool
	Logger   *slog.Logger
}

// Plan is the outcome of Engage. When neither Engaged nor SmallInstance is set
// every other field is zero: the configured thread counts stand, the
// controllers stay off, and the change feed keeps the change package's flush
// defaults.
type Plan struct {
	Engaged bool
	// SmallInstance is set instead of Engaged when a target is below
	// autoscale.MinVCPUs (autoscale.IsSmallInstance). The controllers stay
	// off; Engage has already set the flags' thread counts and chunk size, and
	// FlushConcurrency holds the feed's width. FlushBatchSize stays zero, the
	// change package's default. The thread bounds stay zero: callers size
	// fixed pools from the flags, as they do for a disengaged plan.
	SmallInstance bool
	// ReadStart and MaxReadThreads bound the checksum's workers. Engage sets
	// flags.Threads to ReadStart.
	ReadStart, MaxReadThreads int
	// CopyReadStart and MaxCopyReadThreads bound the copier's read workers.
	// They differ from ReadStart and MaxReadThreads only when several targets
	// share one server (see Derive). With one shard per server they are equal,
	// which is why migrate and sync use one count for both.
	CopyReadStart, MaxCopyReadThreads int
	// WriteStart and MaxWriteThreads bound each target's apply workers, and
	// MinWriteThreads is the fewest the controller may shed to (one, or
	// autoscale.NewHostMinWriteThreads for new hosts).
	WriteStart, MaxWriteThreads, MinWriteThreads int
	// FlushConcurrency and FlushBatchSize shape each change feed's drain. They
	// are a starting point, not autoscaled: the drain has its own AIMD
	// controller keyed on lock contention.
	FlushConcurrency, FlushBatchSize int
}

// Copier returns the copier's autoscaling config for this plan. The zero value
// when the plan did not engage.
func (p Plan) Copier() copier.AutoscaleConfig {
	if !p.Engaged {
		return copier.AutoscaleConfig{}
	}
	return copier.AutoscaleConfig{
		Enabled:        true,
		StartThreads:   p.WriteStart,
		MaxThreads:     p.MaxWriteThreads,
		MinThreads:     p.MinWriteThreads,
		MaxReadThreads: p.MaxCopyReadThreads,
	}
}

// Topology describes the servers a plan is sized for.
type Topology struct {
	// VCPUs holds one entry per distinct target server.
	VCPUs []int
	// ShardsPerHost is the most targets on one server. Zero means one.
	ShardsPerHost int
	// Targets is the total number of targets. Zero means one.
	Targets int
	// Sources is the number of change feeds. Zero means one.
	Sources int
	// NewHosts declares that the servers serve nothing but the run (see
	// Request.NewHosts).
	NewHosts bool
}

// Derive sizes a plan from the targets' capacity. ok is false when there is
// no target or any target is below autoscale.MinVCPUs (Engage selects
// small-instance mode for those before it calls Derive).
//
// Every bound comes from the smallest target, not the sum of target capacity:
// skewed input can route every row to one shard, and the controllers scale all
// shards in lockstep on the busiest server's signal. A single-target run is
// the degenerate case of the same rules (one server, one shard, one source),
// so migrate, move and sync derive identical numbers for identical servers.
//
//   - Checksum reads: autoscale.ReadBounds, divided by the shards on one
//     server (a checksum reads every target for each chunk, so schemas on one
//     server share its read budget) and capped by the client ceiling.
//   - Copy reads: autoscale.ReadBounds capped by the client ceiling, and not
//     divided by shards. The copier's readers read the sources only, so the
//     checksum's reason for dividing does not apply to them. What reaches a
//     target is bounded by its write workers, not by how many readers feed
//     them. Dividing anyway pinned a move of 4 shards per 8-vCPU host to one
//     reader with a ceiling of one, so the read controller could never grow
//     it. With one shard per server the two read bounds are equal.
//   - Write side: autoscale.WriteStart, divided the same way, with the ceiling
//     from throttler.ResolveMaxWriteThreads. Both are capped by the client
//     ceiling split across targets, since each target runs its own workers.
//     On new hosts (Topology.NewHosts) no target gets fewer than
//     autoscale.NewHostMinWriteThreads, whatever the division and the client
//     ceiling give: one worker per target leaves the target idle between its
//     statements.
//   - Flush: autoscale.FlushBounds, divided by sources × shards on one server
//     (every feed's flush fans out to the busiest server) and capped by the
//     client ceiling split across sources, but never below
//     autoscale.MinFlushConcurrency — the width every run had before this was
//     derived, so engaging never narrows a drain. With one source the floor
//     never exceeds the client ceiling, because autoscale.ClientCeiling is
//     at least autoscale.ClientThreadsPerCore (16); so for migrate and sync
//     this is the old ceiling-capped width.
//
// redoAware and commitLatencyEnabled decide whether the write ceiling may
// exceed the start (see throttler.ResolveMaxWriteThreads).
func Derive(t Topology, clientCeiling int, redoAware, commitLatencyEnabled bool) (Plan, bool) {
	if len(t.VCPUs) == 0 {
		return Plan{}, false
	}
	smallest := t.VCPUs[0]
	for _, n := range t.VCPUs {
		if n < autoscale.MinVCPUs {
			return Plan{}, false
		}
		smallest = min(smallest, n)
	}
	shards := max(1, t.ShardsPerHost)
	targets := max(1, t.Targets)
	sources := max(1, t.Sources)
	clientCeiling = max(1, clientCeiling)

	instanceReadStart, instanceReadMax := autoscale.ReadBounds(smallest)
	readMax := min(max(1, instanceReadMax/shards), clientCeiling)
	readStart := min(max(1, instanceReadStart/shards), readMax)
	copyReadMax := min(instanceReadMax, clientCeiling)
	copyReadStart := min(instanceReadStart, copyReadMax)

	writeMin := 1
	if t.NewHosts {
		writeMin = autoscale.NewHostMinWriteThreads
	}
	writeBudget := max(writeMin, clientCeiling/targets)
	writeStart := min(max(writeMin, autoscale.WriteStart(smallest)/shards), writeBudget)
	writeMax := min(throttler.ResolveMaxWriteThreads(writeStart, true, redoAware, commitLatencyEnabled), writeBudget)

	width, _ := autoscale.FlushBounds(smallest)
	width = min(width/(sources*shards), clientCeiling/sources)
	width = max(autoscale.MinFlushConcurrency, width)

	return Plan{
		Engaged:   true,
		ReadStart: readStart, MaxReadThreads: readMax,
		CopyReadStart: copyReadStart, MaxCopyReadThreads: copyReadMax,
		WriteStart: writeStart, MaxWriteThreads: writeMax, MinWriteThreads: writeMin,
		FlushConcurrency: width, FlushBatchSize: autoscale.FlushBatchSize(width),
	}, true
}

// Engage is the autoscaling setup shared by migrate, move and sync. It decides
// whether autoscaling engages for these targets and, when it does, overrides
// flags.Threads and flags.WriteThreads with the plan's starting sizes.
//
// When any target is below autoscale.MinVCPUs (autoscale.IsSmallInstance)
// Engage selects small-instance mode instead: Threads and WriteThreads become
// autoscale.SmallInstanceThreads, TargetChunkSize is lowered to
// autoscale.SmallInstanceTargetChunkBytes, and the plan carries
// autoscale.SmallInstanceFlushConcurrency. Any one target is enough, because
// the counts are shared by every target and the smallest must not run out of
// memory or be steered by a signal too coarse to steer it. That holds even
// when another target is not Aurora or its probe failed, which would
// otherwise disable autoscaling. SkipAutoscaling turns off
// both: Engage returns a zero plan and changes nothing.
//
// Otherwise autoscaling engages only when every target supplies a
// usable Aurora load signal; anything else
// leaves the configured counts alone and returns a disengaged plan. All targets
// or none, because the controllers scale every target in lockstep on one
// composite signal. A failed probe warns (an operator has something to fix: a
// locked-down perf_schema or an under-granted user); a target that is simply
// not Aurora is an ordinary configuration and logs at Info.
//
// When the readers read only separate source servers (Request.ReadSources),
// the sources also cap the read bounds: see capReadsBySources. --threads then
// survives as the read cap of any source whose capacity is unknown.
//
// Bounds are derived once, at startup, so a target or source instance resize
// needs a restart to be picked up.
//
// The only error is a failed vCPU read on a target already confirmed Aurora.
func Engage(ctx context.Context, f *flags.Common, req Request) (Plan, error) {
	logger := req.Logger
	if logger == nil {
		logger = slog.Default()
	}
	clientCeiling := req.ClientCeiling
	if clientCeiling <= 0 {
		clientCeiling = autoscale.ClientCeiling()
	}
	plan, err := engage(ctx, f, req, clientCeiling, logger)
	if err != nil || plan.Engaged || plan.SmallInstance {
		return plan, err
	}
	// Configured counts are not overridden — an operator who names a number
	// owns it — but the mismatch is worth saying once, since the symptom (flat
	// throughput as threads rise, with an idle-looking target) is hard to read.
	if configured := max(f.Threads, f.WriteThreads); configured > clientCeiling {
		logger.Warn("configured thread count is high for this host's CPU count; the extra workers may add latency without throughput",
			"gomaxprocs", runtime.GOMAXPROCS(0),
			"client_ceiling", clientCeiling,
			"threads", f.Threads,
			"write_threads", f.WriteThreads)
	}
	return plan, nil
}

func engage(ctx context.Context, f *flags.Common, req Request, clientCeiling int, logger *slog.Logger) (Plan, error) {
	if f.SkipAutoscaling {
		return Plan{}, nil
	}
	if len(req.Targets) == 0 {
		logger.Info("autoscaling disabled: no target to read a load signal from; thread counts stay as configured")
		return Plan{}, nil
	}
	// Small-instance mode is decided first, over the targets confirmed as Aurora
	// only: it protects a small target from the configured counts, so another
	// target that is not Aurora (or whose probe failed) must not stand in its
	// way. vcpus[i] is zero for a target that is not confirmed Aurora.
	readVCPUs := req.VCPUs
	if readVCPUs == nil {
		readVCPUs = throttler.AuroraVCPUs
	}
	vcpus := make([]int, len(req.Targets))
	for i, target := range req.Targets {
		if target.Aurora.ProbeErr != nil || len(target.Aurora.Throttlers) == 0 {
			continue
		}
		n, err := readVCPUs(ctx, target.DB)
		if err != nil {
			if target.Name != "" {
				return Plan{}, fmt.Errorf("target %s CPU capacity: %w", target.Name, err)
			}
			return Plan{}, fmt.Errorf("target CPU capacity: %w", err)
		}
		vcpus[i] = n
	}
	if plan, ok := smallInstance(f, req, vcpus, logger); ok {
		return plan, nil
	}

	redoAware := false
	topology := Topology{Sources: req.Sources, VCPUs: vcpus, NewHosts: req.NewHosts}
	for _, target := range req.Targets {
		log := logger
		if target.Name != "" {
			log = logger.With("target", target.Name)
		}
		switch {
		case target.Aurora.ProbeErr != nil:
			log.Warn("autoscaling disabled: could not determine whether the target is Aurora; thread counts stay as configured",
				"error", target.Aurora.ProbeErr.Error(),
				"threads", f.Threads, "write_threads", f.WriteThreads)
			return Plan{}, nil
		case len(target.Aurora.Throttlers) == 0:
			log.Info("autoscaling disabled: every target must provide an Aurora load signal; thread counts stay as configured",
				"threads", f.Threads, "write_threads", f.WriteThreads)
			return Plan{}, nil
		}
		// One redo-aware target is enough to need the backstop: the composite
		// signal cannot see that target's redo log oversubscribed.
		redoAware = redoAware || target.Aurora.RedoAware
		shards := max(1, target.Shards)
		topology.Targets += shards
		topology.ShardsPerHost = max(topology.ShardsPerHost, shards)
	}

	commitLatencyEnabled := f.MaxCommitLatency > 0
	// smallInstance has already taken every target below autoscale.MinVCPUs, so
	// Derive does not refuse here; the zero plan is only a guard.
	plan, ok := Derive(topology, clientCeiling, redoAware, commitLatencyEnabled)
	if !ok {
		return Plan{}, nil
	}
	// Derive caps the counts at this host's CPU, because a worker also builds
	// its statement locally, which is pure client CPU: a small pod must not
	// derive a count it has no cores to run. Nothing on the target side can see
	// that excess (its CPU and commit latency both read idle while spirit is
	// the one saturated), so say so.
	if uncapped, _ := Derive(topology, math.MaxInt, redoAware, commitLatencyEnabled); uncapped.ReadStart != plan.ReadStart || uncapped.CopyReadStart != plan.CopyReadStart || uncapped.WriteStart != plan.WriteStart {
		logger.Warn("thread counts capped by this host's CPU count: the target would justify more workers than spirit has cores to run them on. Give spirit more CPU to use the target's full capacity",
			"gomaxprocs", runtime.GOMAXPROCS(0),
			"client_ceiling", clientCeiling,
			"read_threads", plan.ReadStart, "instance_read_threads", uncapped.ReadStart,
			"copy_read_threads", plan.CopyReadStart, "instance_copy_read_threads", uncapped.CopyReadStart,
			"write_threads", plan.WriteStart, "instance_write_threads", uncapped.WriteStart)
	}

	// Readers that read only the sources are bounded by the sources, not by the
	// targets the bounds above were derived from.
	readsHonorThreads := false
	readsCappedBySources := len(req.ReadSources) > 0
	if readsCappedBySources {
		readsHonorThreads = capReadsBySources(ctx, &plan, req, configuredThreads(f), logger)
	}

	// Autoscaling has engaged, so it owns the thread counts. The alternative —
	// honoring the flags as starting points — makes the outcome depend on a
	// number the caller usually left at its default, and that default is what
	// capped the checksum at 8 workers on a 24xlarge no matter how much
	// headroom the signal reported. A controller that is told to find the
	// right size should not also be told where to stop.
	//
	// A count other than the default was most likely set on purpose, often as
	// a load cap on a production writer, so say loudly that it is replaced —
	// unless the caller declared its counts a baseline (ThreadsAreBaseline).
	// Sources with no usable capacity reading keep --threads as the read cap,
	// so only --write-threads is replaced then.
	if deliberateThreads(f, !readsHonorThreads) {
		logger.Warn("autoscaling replaces the configured --threads/--write-threads with derived counts; pass --skip-autoscaling to keep them",
			"threads", f.Threads, "write_threads", f.WriteThreads,
			"read_threads", plan.ReadStart, "max_read_threads", plan.MaxReadThreads,
			"write_threads_per_target", plan.WriteStart, "max_write_threads_per_target", plan.MaxWriteThreads)
	}
	f.Threads = plan.ReadStart
	f.WriteThreads = plan.WriteStart
	msg := "autoscaling engaged: thread counts are derived from the targets; --threads and --write-threads are ignored"
	switch {
	case readsHonorThreads:
		msg = "autoscaling engaged: write threads are derived from the targets and read threads are bounded by the sources and --threads; --write-threads is ignored"
	case readsCappedBySources:
		msg = "autoscaling engaged: write threads are derived from the targets and read threads are bounded by the sources; --threads and --write-threads are ignored"
	}
	logger.Info(msg,
		"vcpus", topology.VCPUs, "targets", topology.Targets,
		"read_threads", plan.ReadStart, "max_read_threads", plan.MaxReadThreads,
		"copy_read_threads", plan.CopyReadStart, "max_copy_read_threads", plan.MaxCopyReadThreads,
		"write_threads_per_target", plan.WriteStart, "max_write_threads_per_target", plan.MaxWriteThreads,
		"min_write_threads_per_target", plan.MinWriteThreads, "new_hosts", topology.NewHosts,
		"flush_concurrency", plan.FlushConcurrency, "flush_batch_size", plan.FlushBatchSize)
	return plan, nil
}

// deliberateThreads reports whether f's thread counts look like a deliberate
// setting worth warning about when they are replaced: either count differs
// from its default, and the caller has not declared them a baseline
// (flags.Common.ThreadsAreBaseline). Zero is the programmatic "use the
// default" (flags.Common.Normalize). threadsReplaced is false when Threads
// survives as a cap (capReadsBySources), so only WriteThreads counts.
func deliberateThreads(f *flags.Common, threadsReplaced bool) bool {
	if f.ThreadsAreBaseline {
		return false
	}
	differs := func(n, def int) bool { return n != 0 && n != def }
	return (threadsReplaced && differs(f.Threads, flags.DefaultThreads)) || differs(f.WriteThreads, flags.DefaultWriteThreads)
}

// configuredThreads is the read count the caller configured: Threads, or
// flags.DefaultThreads for the programmatic zero.
func configuredThreads(f *flags.Common) int {
	if f.Threads <= 0 {
		return flags.DefaultThreads
	}
	return f.Threads
}

// capReadsBySources bounds plan's read pools by the servers the readers read
// when those are not target servers (Request.ReadSources). The target-derived
// bounds say nothing about a separate source: a large target would otherwise
// size, and let the queue-driven read controller grow, a reader pool its
// source was never measured for.
//
// Each source server has a read budget. For Aurora with at least
// autoscale.MinVCPUs it is autoscale.ReadBounds of that server. Aurora below
// autoscale.MinVCPUs gets autoscale.SmallInstanceThreads, as a target that
// small does. Otherwise (a source that is not Aurora, such as a vtgate, or a
// failed probe) the server's capacity is unknown and the budget is the
// configured --threads, as both start and ceiling, so the readers never grow
// past it. A failed probe warns, because an operator has something to fix (a
// locked-down performance_schema or an under-granted user) and the readers
// lose their room to grow until it is fixed. A copy reader reads one
// source per chunk, so the copy is capped by the budget whole. A checksum
// worker queries every source handle at once, so the checksum is capped by the
// budget divided by the handles on that server (Source.Handles), floored at
// one. The lowest bounds across the servers apply, and they only ever lower
// the plan. It reports whether --threads is the budget of any server.
func capReadsBySources(ctx context.Context, plan *Plan, req Request, configured int, logger *slog.Logger) bool {
	probe := req.SourceVCPUs
	if probe == nil {
		probe = auroraSourceVCPUs
	}
	honorsThreads := false
	for _, source := range req.ReadSources {
		handles := max(1, source.Handles)
		n, err := probe(ctx, source.DB)
		var start, ceiling int
		switch {
		case err != nil:
			start, ceiling = configured, configured
			logger.Warn("could not read the source's capacity; read threads are capped by --threads and cannot grow past it",
				"error", err.Error(), "threads", configured, "source_handles", handles)
			honorsThreads = true
		case n <= 0:
			start, ceiling = configured, configured
			logger.Info("source is not Aurora, so its capacity is unknown; read threads are capped by --threads and cannot grow past it",
				"threads", configured, "source_handles", handles)
			honorsThreads = true
		case autoscale.IsSmallInstance(n):
			start, ceiling = autoscale.SmallInstanceThreads, autoscale.SmallInstanceThreads
			logger.Info("source is a small instance; read threads are capped at small-instance size",
				"source_vcpus", n, "min_vcpus", autoscale.MinVCPUs, "source_handles", handles,
				"source_max_read_threads", ceiling)
		default:
			start, ceiling = autoscale.ReadBounds(n)
			logger.Info("read threads are capped by the source instance", "source_vcpus", n,
				"source_handles", handles, "source_read_threads", start, "source_max_read_threads", ceiling)
		}
		plan.MaxCopyReadThreads = min(plan.MaxCopyReadThreads, ceiling)
		plan.CopyReadStart = min(plan.CopyReadStart, start, plan.MaxCopyReadThreads)
		plan.MaxReadThreads = min(plan.MaxReadThreads, max(1, ceiling/handles))
		plan.ReadStart = min(plan.ReadStart, max(1, start/handles), plan.MaxReadThreads)
	}
	return honorsThreads
}

// auroraSourceVCPUs is the default Request.SourceVCPUs: the source's vCPU
// count when it is Aurora, zero when it is not.
func auroraSourceVCPUs(ctx context.Context, db *sql.DB) (int, error) {
	if db == nil {
		return 0, nil
	}
	isAurora, err := throttler.IsAurora(ctx, db)
	if err != nil || !isAurora {
		return 0, err
	}
	return throttler.AuroraVCPUs(ctx, db)
}

// smallInstance selects small-instance mode when any target, with vcpus[i] the
// vCPU count of req.Targets[i] (zero for a target not confirmed as Aurora, which is
// skipped), is below autoscale.MinVCPUs (autoscale.IsSmallInstance).
// When it does, it overrides the thread counts and lowers the chunk size in f.
func smallInstance(f *flags.Common, req Request, vcpus []int, logger *slog.Logger) (Plan, bool) {
	for i, target := range req.Targets {
		if vcpus[i] == 0 || !autoscale.IsSmallInstance(vcpus[i]) {
			continue
		}
		if deliberateThreads(f, true) {
			logger.Warn("small-instance mode replaces the configured --threads/--write-threads; pass --skip-autoscaling to keep them",
				"threads", f.Threads, "write_threads", f.WriteThreads,
				"small_instance_threads", autoscale.SmallInstanceThreads)
		}
		f.Threads = autoscale.SmallInstanceThreads
		f.WriteThreads = autoscale.SmallInstanceThreads
		if f.TargetChunkSize == 0 || f.TargetChunkSize > autoscale.SmallInstanceTargetChunkBytes {
			f.TargetChunkSize = autoscale.SmallInstanceTargetChunkBytes
		}
		log := logger
		if target.Name != "" {
			log = logger.With("target", target.Name)
		}
		log.Info("small-instance mode engaged: the target has fewer vCPUs than autoscaling needs, so the pools run at one worker each with small chunks and do not scale; --threads, --write-threads and --target-chunk-size are overridden",
			"vcpus", vcpus[i], "min_vcpus", autoscale.MinVCPUs,
			"read_threads", f.Threads, "write_threads", f.WriteThreads,
			"target_chunk_size", f.TargetChunkSize,
			"flush_concurrency", autoscale.SmallInstanceFlushConcurrency)
		return Plan{SmallInstance: true, FlushConcurrency: autoscale.SmallInstanceFlushConcurrency}, true
	}
	return Plan{}, false
}
