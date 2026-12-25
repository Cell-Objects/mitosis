package decisions

import "time"

const DefaultDurability = "fleet"

const FollowerNeedsPersistentDir = true

const SilenceNeedsOwnGrace = true

const TruncateAfterDeclaredLoss = true

const AlarmTerminateAfterAbort = 2 * time.Second

type Point struct {
	ID       string
	Decision string
	Value    string
	FlipSpot string
	Reader   string
	Note     string
}

var Points = []Point{
	{
		ID:       "DP-1",
		Decision: "D39",
		Value:    DefaultDurability + " when CELLOBJECTS_DURABILITY is unset",
		FlipSpot: "go/internal/policy/decisions/decisions.go:DefaultDurability",
		Reader:   "go/internal/node/settings.go:decisions.DefaultDurability",
		Note:     "option B: bucket until the guard exists",
	},
	{
		ID:       "DP-1 guard",
		Decision: "D39",
		Value:    "only a node with CELLOBJECTS_WATCH set may follow",
		FlipSpot: "go/internal/policy/decisions/decisions.go:FollowerNeedsPersistentDir",
		Reader:   "go/internal/node/nodelog.go:decisions.FollowerNeedsPersistentDir",
		Note:     "option C: any node may follow (celld)",
	},
	{
		ID:       "DP-2",
		Decision: "D38",
		Value:    "a silent member is gone a grace after its lease expired, and after a whole grace of observed silence under one recovery claim",
		FlipSpot: "go/internal/policy/decisions/decisions.go:SilenceNeedsOwnGrace",
		Reader:   "go/internal/nodelog/takeover/members.go:decisions.SilenceNeedsOwnGrace",
		Note:     "option B: from the lease expiry only (celld)",
	},
	{
		ID:       "DP-3",
		Decision: "D38",
		Value:    "truncate a cell epoch at the first hole after a declared loss; the rest in a second loss record",
		FlipSpot: "go/internal/policy/decisions/decisions.go:TruncateAfterDeclaredLoss",
		Reader:   "go/internal/nodelog/takeover/hole.go:decisions.TruncateAfterDeclaredLoss",
		Note:     "option B: upload all, the cell stays unopenable",
	},
	{
		ID:       "DP-3 fold",
		Decision: "D38",
		Value:    "a bundle that does not read back leaves the cell unopenable and the session sealable (option B kept)",
		FlipSpot: "go/internal/nodelog/takeover/fold.go:DP-3 option B on this path",
		Note:     "on the owner's reverify list (ledger 38.9)",
	},
	{
		ID:       "DP-4",
		Decision: "P47",
		Value:    "Go fleet p50 <= 2x celld fleet p50 and <= 0.5x Go bucket p50 (default A)",
		FlipSpot: "docs/fleet-mode/DESIGN.md:DP-4",
		Note:     "a measurement threshold, not code; options B (faster than Go bucket) and C (<= 1.2x celld)",
	},
	{
		ID:       "DP-5",
		Decision: "D45",
		Value:    "the core has one behaviour; every fix lands in Go and on the branch reference/fixed",
		FlipSpot: "go/internal/core/retired/norustmode_test.go:TestTheCoreHasNoRustMode",
		Note:     "D37 built default A (the fixes off in a Rust mode); D45 replaced it, swept in step 1a of the core refactor",
	},
	{
		ID:       "D20",
		Decision: "D20",
		Value:    "no durability switch: any store is the durable path",
		Note:     "the switch variable is gone; nothing reads it",
	},
	{
		ID:       "D27",
		Decision: "D27",
		Value:    "a node is authoritative only while the wall clock and the monotonic clock say its lease is valid",
		FlipSpot: "go/internal/core/machine/questions.go:NodeAuthoritative",
		Note:     "celld differs; on reference/fixed too (D45)",
	},
	{
		ID:       "D30a",
		Decision: "D30",
		Value:    "a failed cron arm round is retried at each deployment poll",
		FlipSpot: "go/internal/node/cron.go:armCrons",
		Note:     "celld gives up until the next deploy",
	},
	{
		ID:       "D32",
		Decision: "D32",
		Value:    "a node without CELLOBJECTS_NODE pins the name it draws in its data directory",
		FlipSpot: "go/cmd/cellobjects-node/datadir.go:nodeName",
		Note:     "an explicit CELLOBJECTS_NODE is recorded in the pin (reverify)",
	},
	{
		ID:       "D33",
		Decision: "D33",
		Value:    "a fleet-mode node with neither CELLOBJECTS_WATCH nor CELLOBJECTS_NODE refuses to start",
		FlipSpot: "go/cmd/cellobjects-node/datadir.go:refuseUnstableNode",
	},
	{
		ID:       "D35",
		Decision: "D35",
		Value:    "a first lease acquisition never replaces another process's live lease under the same name",
		FlipSpot: "go/internal/core/lease.go:ForeignLiveLease",
		Note:     "celld differs; on reference/fixed too (D45)",
	},
	{
		ID:       "D43.1",
		Decision: "D43",
		Value:    "an aborted alarm handler still running 2 s later is terminated",
		FlipSpot: "go/internal/policy/decisions/decisions.go:AlarmTerminateAfterAbort",
		Note:     "not built yet: alarm step 7 reads it",
	},
	{
		ID:       "D43.2",
		Decision: "D43",
		Value:    "a draining node starts no alarm",
		FlipSpot: "go/internal/core/machine/ring.go:alarmDue",
		Note:     "celld differs; on reference/fixed too (D45)",
	},
	{
		ID:       "D44.Q5",
		Decision: "D44",
		Value:    "an engine loss during an alarm is not one of its retries",
		FlipSpot: "docs/areas/alarms/DESIGN.md:D44",
		Note:     "the engine keeps the count; replaces D43 item 5",
	},
	{
		ID:       "D44.3.7",
		Decision: "D44",
		Value:    "setAlarm with a time <= 0 throws, as workerd",
		FlipSpot: "docs/areas/alarms/DESIGN.md:3.7",
		Note:     "engine library, alarm step 9",
	},
}
