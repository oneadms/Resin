package platform

import (
	"time"

	"github.com/Resinat/Resin/internal/node"
)

// DisabledNodeEntry records why and when a node was disabled on a platform.
type DisabledNodeEntry struct {
	Reason    string
	Status    int
	CreatedNs int64
}

// Disable reason constants stored in DisabledNodeEntry.Reason.
const (
	// DisableReasonUpstreamStatus means the node returned a configured
	// upstream status code (disable_on_status_codes) and was auto-disabled.
	DisableReasonUpstreamStatus = "UPSTREAM_STATUS"
	// DisableReasonManual means an operator disabled the node on this
	// platform explicitly.
	DisableReasonManual = "MANUAL"
)

// disabledSize mirrors len(disabledNodes) so the empty-set fast path stays
// lock-free. It is only a hint: the authoritative check is the map lookup.

// IsNodeDisabled reports whether the node is disabled on this platform.
// The empty-set fast path is lock-free; safe for routing hot paths.
func (p *Platform) IsNodeDisabled(h node.Hash) bool {
	if p == nil {
		return false
	}
	if p.disabledSize.Load() == 0 {
		return false
	}
	p.disabledMu.RLock()
	defer p.disabledMu.RUnlock()
	_, ok := p.disabledNodes[h]
	return ok
}

func (p *Platform) setDisabledSize(n int) {
	p.disabledSize.Store(int64(n))
}

func (p *Platform) incDisabledSize() {
	p.disabledSize.Add(1)
}

// DisabledNodeCount returns the number of nodes disabled on this platform.
func (p *Platform) DisabledNodeCount() int {
	if p == nil {
		return 0
	}
	return int(p.disabledSize.Load())
}

// DisabledNodes returns a snapshot of the platform-scoped disabled nodes.
func (p *Platform) DisabledNodes() map[node.Hash]DisabledNodeEntry {
	if p == nil {
		return nil
	}
	p.disabledMu.RLock()
	defer p.disabledMu.RUnlock()
	out := make(map[node.Hash]DisabledNodeEntry, len(p.disabledNodes))
	for h, e := range p.disabledNodes {
		out[h] = e
	}
	return out
}

func (p *Platform) isNodeDisabledLocked(h node.Hash) bool {
	_, ok := p.disabledNodes[h]
	return ok
}

// DisableNode marks a node as disabled on this platform and removes it from
// the routable view immediately. Returns true when the state changed.
//
// Lock order: viewMu -> disabledMu. NotifyDirty and FullRebuild take viewMu
// and then read disabledNodes, so this order is consistent with them.
func (p *Platform) DisableNode(h node.Hash, reason string, status int) bool {
	if p == nil {
		return false
	}
	p.viewMu.Lock()
	defer p.viewMu.Unlock()
	if p.setDisabledLocked(h, reason, status) {
		p.view.Remove(h)
		return true
	}
	return false
}

// EnableNode clears a platform-scoped disable and re-evaluates the node.
// Returns true when the state changed. The node only returns to the routable
// view when it passes every other routability filter again.
func (p *Platform) EnableNode(
	h node.Hash,
	getEntry GetEntryFunc,
	subLookup node.SubLookupFunc,
	geoLookup GeoLookupFunc,
) bool {
	if p == nil {
		return false
	}
	p.viewMu.Lock()
	defer p.viewMu.Unlock()
	if !p.clearDisabledLocked(h) {
		return false
	}
	// Re-evaluate: the node may still be unhealthy or filtered out.
	if entry, ok := getEntry(h); ok && p.evaluateNode(entry, subLookup, geoLookup) {
		p.view.Add(h)
	}
	return true
}

func (p *Platform) setDisabledLocked(h node.Hash, reason string, status int) bool {
	p.disabledMu.Lock()
	defer p.disabledMu.Unlock()
	if _, exists := p.disabledNodes[h]; exists {
		return false
	}
	p.disabledNodes[h] = DisabledNodeEntry{
		Reason:    reason,
		Status:    status,
		CreatedNs: time.Now().UnixNano(),
	}
	p.incDisabledSize()
	return true
}

func (p *Platform) clearDisabledLocked(h node.Hash) bool {
	p.disabledMu.Lock()
	defer p.disabledMu.Unlock()
	if _, exists := p.disabledNodes[h]; !exists {
		return false
	}
	delete(p.disabledNodes, h)
	p.disabledSize.Add(-1)
	return true
}

// LoadDisabledNode seeds a platform-scoped disable without touching the view.
// Used during bootstrap, before the routable view is rebuilt.
func (p *Platform) LoadDisabledNode(h node.Hash, e DisabledNodeEntry) {
	if p == nil {
		return
	}
	p.disabledMu.Lock()
	defer p.disabledMu.Unlock()
	if _, exists := p.disabledNodes[h]; exists {
		return
	}
	p.disabledNodes[h] = e
	p.incDisabledSize()
}

// CopyDisabledNodesFrom transfers platform-scoped disables from the previous
// platform instance (copy-on-write platform replacement).
func (p *Platform) CopyDisabledNodesFrom(prev *Platform) {
	if p == nil || prev == nil || p == prev {
		return
	}
	prev.disabledMu.RLock()
	defer prev.disabledMu.RUnlock()
	if len(prev.disabledNodes) == 0 {
		return
	}
	p.disabledMu.Lock()
	defer p.disabledMu.Unlock()
	for h, e := range prev.disabledNodes {
		if _, exists := p.disabledNodes[h]; exists {
			continue
		}
		p.disabledNodes[h] = e
		p.incDisabledSize()
	}
}
