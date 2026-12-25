package topology

import (
	"encoding/json"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/Resinat/Resin/internal/model"
	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/outbound"
	"github.com/Resinat/Resin/internal/platform"
	"github.com/Resinat/Resin/internal/subscription"
	"github.com/Resinat/Resin/internal/testutil"
)

// newPlatformDisableEnv builds a pool with one routable node shared by two
// platforms, plus an optional persistence callback recorder.
func newPlatformDisableEnv(t *testing.T, onPersist func(model.PlatformNodeDisable, bool)) (*GlobalNodePool, node.Hash, *platform.Platform, *platform.Platform) {
	t.Helper()

	subMgr := NewSubscriptionManager()
	cfg := PoolConfig{
		SubLookup:                    subMgr.Lookup,
		GeoLookup:                    func(netip.Addr) string { return "us" },
		MaxLatencyTableEntries:       16,
		MaxConsecutiveFailures:       func() int { return 3 },
		OnPlatformNodeDisableChanged: onPersist,
	}
	pool := NewGlobalNodePool(cfg)

	platA := platform.NewPlatform("plat-a", "A", nil, nil)
	platB := platform.NewPlatform("plat-b", "B", nil, nil)
	pool.RegisterPlatform(platA)
	pool.RegisterPlatform(platB)

	sub := subscription.NewSubscription("sub-1", "sub-1", "https://example.com", true, false)
	subMgr.Register(sub)

	raw := json.RawMessage(`{"type":"stub","server":"127.0.0.1","server_port":1}`)
	hash := node.HashFromRawOptions(raw)
	sub.ManagedNodes().StoreNode(hash, subscription.ManagedNode{Tags: []string{"tag"}})
	pool.AddNodeFromSub(hash, raw, sub.ID)

	entry, ok := pool.GetEntry(hash)
	if !ok {
		t.Fatal("node not found in pool")
	}
	entry.SetEgressIP(netip.MustParseAddr("203.0.113.10"))
	if entry.LatencyTable == nil {
		t.Fatal("latency table should be initialized")
	}
	entry.LatencyTable.Update("example.com", 20*time.Millisecond, 10*time.Minute)
	pool.RecordResult(hash, true)

	// evaluateNode requires a ready outbound, just like production bootstrap.
	outbound.NewOutboundManager(pool, &testutil.StubOutboundBuilder{}).EnsureNodeOutbound(hash)
	if !entry.HasOutbound() {
		t.Fatal("outbound should be initialized")
	}

	pool.RebuildAllPlatforms()
	for _, plat := range []*platform.Platform{platA, platB} {
		if !plat.View().Contains(hash) {
			t.Fatalf("node should be routable on %s before the test", plat.ID)
		}
	}
	return pool, hash, platA, platB
}

func TestDisableNodeForPlatform_OnlyAffectsTargetPlatform(t *testing.T) {
	pool, hash, platA, platB := newPlatformDisableEnv(t, nil)

	if !pool.DisableNodeForPlatform("plat-a", hash, platform.DisableReasonUpstreamStatus, 403) {
		t.Fatal("expected first disable to change state")
	}

	// Removed from the target platform's routable view immediately.
	if platA.View().Contains(hash) {
		t.Fatal("node should be removed from plat-a routable view")
	}
	if !platB.View().Contains(hash) {
		t.Fatal("node must stay routable on plat-b (platform-scoped disable leaked)")
	}

	// Not globally disabled: other platforms and operator state are untouched.
	if pool.IsNodeDisabled(hash) {
		t.Fatal("platform-scoped disable must not set the global disabled state")
	}
	entry, _ := pool.GetEntry(hash)
	if entry.IsManuallyDisabled() {
		t.Fatal("platform-scoped disable must not set manual_disabled")
	}

	// Idempotent.
	if pool.DisableNodeForPlatform("plat-a", hash, platform.DisableReasonUpstreamStatus, 403) {
		t.Fatal("re-disabling an already disabled node must report no change")
	}

	// Unknown platform is a no-op.
	if pool.DisableNodeForPlatform("missing", hash, platform.DisableReasonUpstreamStatus, 403) {
		t.Fatal("unknown platform must be a no-op")
	}
}

func TestDisableNodeForPlatform_SurvivesNotifyDirtyAndRebuild(t *testing.T) {
	pool, hash, platA, platB := newPlatformDisableEnv(t, nil)
	pool.DisableNodeForPlatform("plat-a", hash, platform.DisableReasonUpstreamStatus, 403)

	// Unrelated re-evaluations must not resurrect the node on plat-a.
	pool.NotifyNodeDirty(hash)
	if platA.View().Contains(hash) {
		t.Fatal("NotifyDirty resurrected a platform-disabled node")
	}
	pool.RebuildAllPlatforms()
	if platA.View().Contains(hash) {
		t.Fatal("full rebuild resurrected a platform-disabled node")
	}
	if !platB.View().Contains(hash) {
		t.Fatal("full rebuild dropped the node from plat-b")
	}
}

func TestDisableNodeForPlatform_PersistsAndClears(t *testing.T) {
	type record struct {
		disable model.PlatformNodeDisable
		deleted bool
	}
	var mu sync.Mutex
	var records []record
	pool, hash, platA, _ := newPlatformDisableEnv(t, func(d model.PlatformNodeDisable, deleted bool) {
		mu.Lock()
		defer mu.Unlock()
		records = append(records, record{disable: d, deleted: deleted})
	})

	pool.DisableNodeForPlatform("plat-a", hash, platform.DisableReasonUpstreamStatus, 403)

	mu.Lock()
	got := append([]record(nil), records...)
	mu.Unlock()
	if len(got) != 1 || got[0].deleted {
		t.Fatalf("expected one upsert record, got %+v", got)
	}
	if got[0].disable.PlatformID != "plat-a" || got[0].disable.NodeHash != hash.Hex() ||
		got[0].disable.Reason != platform.DisableReasonUpstreamStatus || got[0].disable.StatusCode != 403 {
		t.Fatalf("unexpected persisted record: %+v", got[0].disable)
	}

	// Re-enabling restores routability (the node still passes every other filter).
	if !pool.EnableNodeForPlatform("plat-a", hash) {
		t.Fatal("expected enable to change state")
	}
	if !platA.View().Contains(hash) {
		t.Fatal("node should return to plat-a routable view after enable")
	}
	mu.Lock()
	got = append([]record(nil), records...)
	mu.Unlock()
	if len(got) != 2 || !got[1].deleted {
		t.Fatalf("expected a delete record after enable, got %+v", got)
	}

	// Enabling a node that is not disabled reports no change.
	if pool.EnableNodeForPlatform("plat-a", hash) {
		t.Fatal("enable on a non-disabled node must report no change")
	}
}

func TestReplacePlatform_KeepsPlatformScopedDisables(t *testing.T) {
	pool, hash, platA, _ := newPlatformDisableEnv(t, nil)
	pool.DisableNodeForPlatform("plat-a", hash, platform.DisableReasonUpstreamStatus, 403)

	// Config edits swap in a brand-new Platform instance.
	next := platform.NewPlatform(platA.ID, platA.Name, nil, nil)
	if err := pool.ReplacePlatform(next); err != nil {
		t.Fatal(err)
	}
	if next.View().Contains(hash) {
		t.Fatal("platform-scoped disable was lost across ReplacePlatform")
	}
	if !pool.IsNodeDisabledOnPlatform("plat-a", hash) {
		t.Fatal("platform-scoped disable should still be reported after replacement")
	}
}

func TestLoadPlatformNodeDisable_RejectsMalformedHash(t *testing.T) {
	pool, _, _, _ := newPlatformDisableEnv(t, nil)
	if err := pool.LoadPlatformNodeDisable(model.PlatformNodeDisable{PlatformID: "plat-a", NodeHash: "not-a-hash"}); err == nil {
		t.Fatal("expected malformed node_hash to return an error")
	}
}
