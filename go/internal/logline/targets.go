package logline

import (
	"runtime"
	"strings"
	"sync"
)

const modulePath = "github.com/Cell-Objects/mitosis-go/go/"

var packageTargets = map[string]string{
	"cmd":                              "cellobjects",
	"internal/node":                    "cellobjects",
	"internal/ingress":                 "cellobjects",
	"internal/enginecalls":             "cellobjects",
	"internal/servicebindings":         "cellobjects",
	"internal/actor":                   "cellobjects::actor",
	"internal/replica":                 "cellobjects::ltx_repl",
	"internal/nodelog":                 "cellobjects::node_log",
	"internal/fleet/leases":            "cellobjects::ownership_store",
	"internal/fleet/leases/capacity":   "cellobjects::ownership_store",
	"internal/fleet/leases/draintoken": "cellobjects::drain_token",
	"internal/fleet/leases/fleetloop":  "cellobjects",
	"internal/fleet/ownership":         "cellobjects::ownership_store",
	"internal/fleet/deadnode":          "cellobjects::dead_node_gc",
	"internal/fleet/bucket":            "cellobjects::bucket",
	"internal/r2":                      "cellobjects::r2_store",
	"internal/r2/worker":               "cellobjects::js::r2_ops",
	"internal/controlplane":            "cellobjects::control_plane",
	"internal/containers":              "cellobjects::container",
	"internal/deploy":                  "cellobjects::deploy",
	"internal/cli":                     "cellobjects",
	"internal/cli/dev":                 "cellobjects::dev",
	"internal/cli/cell":                "cellobjects::cell_cli",
	"internal/cli/d1":                  "cellobjects::d1_cli",
	"internal/cli/kv":                  "cellobjects::kv_cli",
	"internal/cli/queue":               "cellobjects::queue_cli",
	"internal/cli/r2":                  "cellobjects::r2_cli",
	"internal/cli/diagnose":            "cellobjects::fleet",
	"internal/websockets/hub":          "cellobjects::websocket",
	"internal/websockets/host":         "cellobjects::wshost",
	"internal/websockets/client":       "cellobjects::egress::wsclient",
	"internal/websockets/tunnel":       "cellobjects::peertunnel",
}

var eventTargets = map[string]string{
	"alarm_copy_beside_stopping":  "cellobjects::alarm_ledger",
	"alarm_copy_ended":            "cellobjects::alarm_ledger",
	"alarm_copy_started":          "cellobjects::alarm_ledger",
	"alarm_second_copy":           "cellobjects::alarm_ledger",
	"alarm_stopped_copy_ended":    "cellobjects::alarm_ledger",
	"alarm_summary":               "cellobjects::alarm_ledger",
	"asset_cache_cleanup_failed":  "cellobjects::assets",
	"awaiting_initial_deployment": "cellobjects::fleet",
	"initial_deployment_found":    "cellobjects::fleet",
	"cell_request_lifecycle":      "timing",
	"cell_route_timing":           "timing",
	"core_actor_exit":             "cellobjects",
	"durable_wait":                "timing",
	"file_limit_bounds_residency": "cellobjects::startup",
	"gate_write_timing":           "timing",
	"log_append_encode":           "timing",
	"log_append_router":           "cellobjects",
	"node_lease_attempt":          "cellobjects::actor::effects",
	"node_lease_attempt_started":  "cellobjects::actor::effects",
	"node_lease_readback":         "cellobjects::actor::effects",
	"node_lease_readback_timeout": "cellobjects::actor::effects",
	"queue_alarm_write_timing":    "queue_timing",
	"queue_sql_timing":            "queue_timing",
	"queue_transaction_timing":    "queue_timing",
	"r2_read_resumed":             "cellobjects::stream_client",
	"shutdown_handoff_stalled":    "cellobjects",
	"shutdown_pre_drain_forced":   "cellobjects",
	"websocket_connection_timing": "timing",
	"websocket_route_timing":      "timing",
	"worker_fetch_timing":         "timing",

	"alarm_note_failed_after_handler_error": "cellobjects::js",
}

var byPC sync.Map

func targetOf(event string, pc uintptr) string {
	if name, ok := eventTargets[event]; ok {
		return name
	}
	if pc == 0 {
		return "cellobjects"
	}
	if known, ok := byPC.Load(pc); ok {
		if name, ok := known.(string); ok {
			return name
		}
	}
	frame, _ := runtime.CallersFrames([]uintptr{pc}).Next()
	name := PackageTarget(packageOf(frame.Function))
	byPC.Store(pc, name)
	return name
}

func packageOf(function string) string {
	slash := strings.LastIndexByte(function, '/')
	dot := strings.IndexByte(function[slash+1:], '.')
	if dot < 0 {
		return function
	}
	return function[:slash+1+dot]
}

func PackageTarget(path string) string {
	rest, ours := strings.CutPrefix(path, modulePath)
	if !ours {
		return "cellobjects"
	}
	best := ""
	for prefix := range packageTargets {
		if (rest == prefix || strings.HasPrefix(rest, prefix+"/")) && len(prefix) > len(best) {
			best = prefix
		}
	}
	if best != "" {
		return packageTargets[best]
	}
	return "cellobjects::" + strings.ReplaceAll(strings.TrimPrefix(rest, "internal/"), "/", "::")
}
