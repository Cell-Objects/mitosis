package actor

import (
	"maps"
	"slices"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
)

type Snapshot struct {
	State       StateReport
	Pins        []core.DrainPin
	Swapping    uint
	Generations map[string]uint64
	Active      []string
	Status      DrainStatus
}

type StateReport struct {
	OwnedCells            uint            `json:"owned_cells"`
	Occupied              uint            `json:"occupied"`
	Quiescing             uint            `json:"quiescing"`
	Evicting              uint            `json:"evicting"`
	Releasing             uint            `json:"releasing"`
	Adopting              uint            `json:"adopting"`
	Restoring             uint            `json:"restoring"`
	Activating            uint            `json:"activating"`
	ActivationWaiting     int             `json:"activation_waiting"`
	CapacityWaiting       int             `json:"capacity_waiting"`
	Phases                map[string]uint `json:"phases"`
	HandedOff             uint64          `json:"handed_off"`
	HandoffFailed         uint64          `json:"handoff_failed"`
	Rebalanced            uint64          `json:"rebalanced"`
	RebalanceFailed       uint64          `json:"rebalance_failed"`
	RemoteRouteRefreshes  uint64          `json:"remote_route_refreshes"`
	RemoteRouteRenewals   uint64          `json:"remote_route_renewals"`
	Shedding              *string         `json:"shedding"`
	RssBytes              uint64          `json:"rss_bytes"`
	InUseBytes            uint64          `json:"in_use_bytes"`
	CgroupWorkingSetBytes *uint64         `json:"cgroup_working_set_bytes"`
	CgroupCurrentBytes    *uint64         `json:"cgroup_current_bytes"`
	Residents             []string        `json:"residents"`
	Published             []string        `json:"published"`
	Publishes             uint64          `json:"publishes"`
	Stops                 uint64          `json:"stops"`
	KeptUnfolded          []string        `json:"kept_unfolded,omitempty"`
	DeadlinesMissing      *MissingReport  `json:"deadlines_missing,omitempty"`
}

func (a *Actor) snapshot() Snapshot {
	a.storeLoad(a.state.Occupied())
	activity := a.state.PresenceSnapshot().Activity
	report := StateReport{
		OwnedCells: a.state.OwnedCells(), Occupied: a.state.Occupied(),
		Quiescing: a.state.Quiescing(), Evicting: a.state.Evicting(),
		Releasing: a.state.Releasing(), Adopting: a.state.Adopting(),
		Restoring: a.state.ActivationBacklog(), Activating: a.state.Activating(),
		ActivationWaiting: len(a.state.ActivationWaiting()), CapacityWaiting: len(a.state.Waiting()),
		Phases:    map[string]uint{},
		HandedOff: activity.HandedOff, HandoffFailed: activity.HandoffFailed,
		Rebalanced: activity.Rebalanced, RebalanceFailed: activity.RebalanceFailed,
		RemoteRouteRefreshes: activity.RemoteRouteRefreshes, RemoteRouteRenewals: activity.RemoteRouteRenewals,
		RssBytes: a.sample.RssBytes, InUseBytes: a.sample.InUseBytes,
		CgroupWorkingSetBytes: pointer(a.sample.CgroupWorkingSetBytes), CgroupCurrentBytes: pointer(a.sample.CgroupCurrentBytes),
		Residents: append([]string{}, a.state.Residents()...),
		Published: append([]string{}, slices.Sorted(maps.Keys(a.published))...),
		Publishes: a.publishes, Stops: a.stops,
	}
	if reason, ok := a.state.ShedReason(); ok {
		report.Shedding = &reason
	}
	if kept := a.state.KeptUnfolded(); len(kept) > 0 {
		report.KeptUnfolded = slices.Sorted(slices.Values(kept))
	}
	report.DeadlinesMissing = a.missingReport()
	for _, row := range a.state.PhaseCensus() {
		report.Phases[row.Name] = row.Cells
	}
	generations := map[string]uint64{}
	for _, cell := range report.Residents {
		generations[cell], _ = a.state.CellGeneration(cell)
	}
	var active []string
	for _, cell := range report.Residents {
		if a.state.IsActive(cell) {
			active = append(active, cell)
		}
	}
	return Snapshot{Active: active, State: report, Pins: a.state.DrainPins(), Swapping: a.state.Swapping(), Generations: generations, Status: a.drainStatus()}
}
