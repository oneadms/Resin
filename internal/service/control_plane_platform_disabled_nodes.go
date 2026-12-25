package service

import (
	"sort"
	"time"

	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/platform"
)

// PlatformDisabledNode is the API response for a node disabled on a platform.
type PlatformDisabledNode struct {
	NodeHash         string `json:"node_hash"`
	DisplayTag       string `json:"display_tag,omitempty"`
	Reason           string `json:"reason"`
	StatusCode       int    `json:"status_code,omitempty"`
	CreatedAt        string `json:"created_at"`
	CreatedAtNs      int64  `json:"created_at_ns"`
	EgressIP         string `json:"egress_ip,omitempty"`
	Region           string `json:"region,omitempty"`
	ManualDisabled   bool   `json:"manual_disabled"`
	DisabledByStatus bool   `json:"disabled_by_status"`
}

// ListPlatformDisabledNodes returns the nodes disabled on a platform, newest first.
func (s *ControlPlaneService) ListPlatformDisabledNodes(platformID string) ([]PlatformDisabledNode, error) {
	plat, ok := s.Pool.GetPlatform(platformID)
	if !ok || plat == nil {
		return nil, notFound("platform not found")
	}

	disabled := plat.DisabledNodes()
	result := make([]PlatformDisabledNode, 0, len(disabled))
	for h, entry := range disabled {
		item := PlatformDisabledNode{
			NodeHash:         h.Hex(),
			Reason:           entry.Reason,
			StatusCode:       entry.Status,
			CreatedAt:        time.Unix(0, entry.CreatedNs).UTC().Format(time.RFC3339Nano),
			CreatedAtNs:      entry.CreatedNs,
			DisabledByStatus: entry.Reason == platform.DisableReasonUpstreamStatus,
		}
		if nodeEntry, exists := s.Pool.GetEntry(h); exists {
			item.ManualDisabled = nodeEntry.IsManuallyDisabled()
			item.DisplayTag = s.Pool.ResolveNodeDisplayTag(h)
			if egressIP := nodeEntry.GetEgressIP(); egressIP.IsValid() {
				item.EgressIP = egressIP.String()
				item.Region = nodeEntry.GetRegion(nil)
				if s.GeoIP != nil {
					item.Region = nodeEntry.GetRegion(s.GeoIP.Lookup)
				}
			}
		}
		result = append(result, item)
	}
	sort.Slice(result, func(i, j int) bool {
		if result[i].CreatedAtNs != result[j].CreatedAtNs {
			return result[i].CreatedAtNs > result[j].CreatedAtNs
		}
		return result[i].NodeHash < result[j].NodeHash
	})
	return result, nil
}

// EnablePlatformNode clears a platform-scoped disable. The node only returns
// to the platform's routable view if it passes every other routability filter.
// Returns ErrNotFound-style failure when the platform or the disable is missing.
func (s *ControlPlaneService) EnablePlatformNode(platformID, nodeHash string) error {
	if _, ok := s.Pool.GetPlatform(platformID); !ok {
		return notFound("platform not found")
	}
	h, err := node.ParseHex(nodeHash)
	if err != nil {
		return invalidArg("node_hash: invalid format")
	}
	if !s.Pool.IsNodeDisabledOnPlatform(platformID, h) {
		return notFound("node is not disabled on this platform")
	}
	s.Pool.EnableNodeForPlatform(platformID, h)
	return nil
}
