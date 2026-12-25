package proxy

import (
	"time"

	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/platform"
	"github.com/Resinat/Resin/internal/routing"
)

// HealthRecorder abstracts passive health feedback reporting.
// topology.GlobalNodePool satisfies this interface.
type HealthRecorder interface {
	RecordResult(hash node.Hash, success bool)
	RecordLatency(hash node.Hash, rawTarget string, latency *time.Duration)
}

type passiveHealthRecorder interface {
	RecordPassiveResult(platformID string, hash node.Hash, success bool)
}

// platformNodeDisabler disables or re-enables a node on a single platform.
// topology.GlobalNodePool satisfies this interface. The disable is
// platform-scoped: the node stays routable on every other platform.
type platformNodeDisabler interface {
	DisableNodeForPlatform(platformID string, hash node.Hash, reason string, statusCode int) bool
	EnableNodeForPlatform(platformID string, hash node.Hash) bool
}

// shouldDisableForUpstreamStatus reports whether an upstream HTTP status code
// is configured as a per-platform node-disable trigger.
//
// statusSource MUST be an actual upstream response. Callers must never pass a
// status code that Resin generated itself (e.g. AUTH_FAILED is also 403):
// doing so would disable healthy nodes because of local auth failures.
func shouldDisableForUpstreamStatus(health HealthRecorder, platformID string, statusCode int) bool {
	if health == nil || platformID == "" {
		return false
	}
	lookup, ok := health.(platformLookup)
	if !ok {
		return false
	}
	plat, ok := lookup.GetPlatform(platformID)
	if !ok || plat == nil || len(plat.DisableOnStatusCodes) == 0 {
		return false
	}
	return platform.DisableOnStatusCodesMatches(plat.DisableOnStatusCodes, statusCode)
}

// disableNodeForUpstreamStatus applies the per-platform disable rule for an
// upstream response. It runs synchronously so the node leaves the platform's
// routable view before the caller finishes handling the request ("disable
// immediately"). Returns true when the node was disabled by this call.
func disableNodeForUpstreamStatus(
	health HealthRecorder,
	route routing.RouteResult,
	statusCode int,
) bool {
	if !shouldDisableForUpstreamStatus(health, route.PlatformID, statusCode) {
		return false
	}
	disabler, ok := health.(platformNodeDisabler)
	if !ok {
		return false
	}
	return disabler.DisableNodeForPlatform(
		route.PlatformID,
		route.NodeHash,
		platform.DisableReasonUpstreamStatus,
		statusCode,
	)
}

func recordPassiveResultAsync(health HealthRecorder, route routing.RouteResult, success bool) {
	if health == nil {
		return
	}
	if recorder, ok := health.(passiveHealthRecorder); ok {
		go recorder.RecordPassiveResult(route.PlatformID, route.NodeHash, success)
		return
	}
	go health.RecordResult(route.NodeHash, success)
}
