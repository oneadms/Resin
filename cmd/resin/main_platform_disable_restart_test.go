package main

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"path/filepath"
	"testing"
	"time"

	"github.com/Resinat/Resin/internal/config"
	"github.com/Resinat/Resin/internal/model"
	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/outbound"
	"github.com/Resinat/Resin/internal/proxy"
	"github.com/Resinat/Resin/internal/routing"
	"github.com/Resinat/Resin/internal/state"
	"github.com/Resinat/Resin/internal/subscription"
	"github.com/Resinat/Resin/internal/testutil"
	"github.com/Resinat/Resin/internal/topology"
	"github.com/sagernet/sing-box/adapter"
	M "github.com/sagernet/sing/common/metadata"
)

// newPersistingBootstrapRuntime builds a pool wired to a real StateEngine the
// same way main() wires it, so platform-scoped disables really hit cache.db.
func newPersistingBootstrapRuntime(
	runtimeCfg *config.RuntimeConfig,
	engine *state.StateEngine,
) (*topology.SubscriptionManager, *topology.GlobalNodePool) {
	subManager := topology.NewSubscriptionManager()
	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		SubLookup:              subManager.Lookup,
		GeoLookup:              func(netip.Addr) string { return "" },
		MaxLatencyTableEntries: 16,
		MaxConsecutiveFailures: func() int { return runtimeCfg.MaxConsecutiveFailures },
		LatencyDecayWindow: func() time.Duration {
			return time.Duration(runtimeCfg.LatencyDecayWindow)
		},
		OnPlatformNodeDisableChanged: func(disable model.PlatformNodeDisable, deleted bool) {
			if deleted {
				_ = engine.DeletePlatformNodeDisable(disable.PlatformID, disable.NodeHash)
				return
			}
			_ = engine.UpsertPlatformNodeDisable(disable)
		},
	})
	return subManager, pool
}

// TestBootstrapRestart_PlatformNodeDisableSurvivesRestart covers the full
// lifecycle of the disable_on_status_codes rule across a restart:
//
//	run 1: upstream 403 through a real forward proxy -> node disabled on the
//	       platform only -> persisted to cache.db
//	run 2: the disable is restored before views are rebuilt, so the node is
//	       never routable on that platform, while other platforms keep it.
func TestBootstrapRestart_PlatformNodeDisableSurvivesRestart(t *testing.T) {
	root := t.TempDir()
	stateDir := filepath.Join(root, "state")
	cacheDir := filepath.Join(root, "cache")

	envCfg := newDefaultPlatformEnvConfig()
	envCfg.MaxLatencyTableEntries = 16
	runtimeCfg := config.NewDefaultRuntimeConfig()

	const (
		subID      = "sub-disable"
		platformID = "plat-disable"
		otherID    = "plat-other"
		latencyDir = "example.com"
	)

	raw := json.RawMessage(`{"type":"stub","server":"198.51.100.31","server_port":443}`)
	hash := node.HashFromRawOptions(raw)

	// ---------------- run 1 ----------------
	engine1, closer1, err := state.PersistenceBootstrap(stateDir, cacheDir)
	if err != nil {
		t.Fatalf("first PersistenceBootstrap: %v", err)
	}
	now := time.Now().UnixNano()
	if err := engine1.UpsertSubscription(model.Subscription{
		ID: subID, Name: "DisableSub", URL: "https://example.com/sub",
		UpdateIntervalNs: int64(time.Hour), Enabled: true,
		EphemeralNodeEvictDelayNs: int64(72 * time.Hour), CreatedAtNs: now, UpdatedAtNs: now,
	}); err != nil {
		t.Fatalf("UpsertSubscription: %v", err)
	}
	for _, p := range []model.Platform{
		{ID: platformID, Name: "DisablePlat", StickyTTLNs: int64(time.Hour),
			RegexFilters: []string{}, RegionFilters: []string{},
			ReverseProxyMissAction: "TREAT_AS_EMPTY", AllocationPolicy: "BALANCED",
			DisableOnStatusCodes: []int{403}, UpdatedAtNs: now},
		{ID: otherID, Name: "OtherPlat", StickyTTLNs: int64(time.Hour),
			RegexFilters: []string{}, RegionFilters: []string{},
			ReverseProxyMissAction: "TREAT_AS_EMPTY", AllocationPolicy: "BALANCED", UpdatedAtNs: now},
	} {
		if err := engine1.UpsertPlatform(p); err != nil {
			t.Fatalf("UpsertPlatform %s: %v", p.ID, err)
		}
	}

	subManager1, pool1 := newPersistingBootstrapRuntime(runtimeCfg, engine1)
	if err := bootstrapTopology(engine1, subManager1, pool1, envCfg); err != nil {
		t.Fatalf("first bootstrapTopology: %v", err)
	}
	sub1, ok := subManager1.Get(subID)
	if !ok {
		t.Fatalf("subscription %q not loaded on first boot", subID)
	}
	sub1.ManagedNodes().StoreNode(hash, subscription.ManagedNode{Tags: []string{"disable-tag"}})
	pool1.AddNodeFromSub(hash, raw, subID)

	outboundMgr1 := outbound.NewOutboundManager(pool1, &testutil.StubOutboundBuilder{})
	outboundMgr1.EnsureNodeOutbound(hash)
	entry1, _ := pool1.GetEntry(hash)
	entry1.SetEgressIP(netip.MustParseAddr("203.0.113.31"))
	if entry1.LatencyTable == nil {
		t.Fatal("latency table should be initialized")
	}
	entry1.LatencyTable.Update(latencyDir, 20*time.Millisecond, 5*time.Minute)
	pool1.RecordResult(hash, true)
	pool1.RebuildAllPlatforms()

	plat1, _ := pool1.GetPlatform(platformID)
	other1, _ := pool1.GetPlatform(otherID)
	if !plat1.View().Contains(hash) || !other1.View().Contains(hash) {
		t.Fatal("node should be routable on both platforms before the upstream block")
	}

	// Route the node's outbound straight to a test upstream that rejects with 403.
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	}))
	defer upstream.Close()
	var wrapped adapter.Outbound = &directOutbound{}
	entry1.Outbound.Store(&wrapped)

	router1 := routing.NewRouter(routing.RouterConfig{
		Pool:            pool1,
		Authorities:     func() []string { return []string{latencyDir} },
		P2CWindow:       func() time.Duration { return 5 * time.Minute },
		NodeTagResolver: pool1.ResolveNodeDisplayTag,
	})
	forward := proxy.NewForwardProxy(proxy.ForwardProxyConfig{
		ProxyToken: "tok",
		Router:     router1,
		Pool:       pool1,
		Health:     pool1,
	})

	req := httptest.NewRequest(http.MethodGet, upstream.URL+"/blocked", nil)
	req.Header.Set("Proxy-Authorization", "Basic dG9rOkRpc2FibGVQbGF0") // tok:DisablePlat
	rec := httptest.NewRecorder()
	forward.ServeHTTP(rec, req)

	if rec.Code != http.StatusForbidden {
		t.Fatalf("proxy status: got %d, want 403 (resinErr=%q)", rec.Code, rec.Header().Get("X-Resin-Error"))
	}
	if plat1.View().Contains(hash) {
		t.Fatal("node should be disabled on the platform after an upstream 403")
	}
	if !other1.View().Contains(hash) {
		t.Fatal("platform-scoped disable must not affect other platforms")
	}
	if entry1.IsManuallyDisabled() {
		t.Fatal("platform-scoped disable must not set the global manual disable")
	}
	persisted, err := engine1.LoadAllPlatformNodeDisables()
	if err != nil {
		t.Fatalf("LoadAllPlatformNodeDisables: %v", err)
	}
	if len(persisted) != 1 || persisted[0].PlatformID != platformID ||
		persisted[0].NodeHash != hash.Hex() || persisted[0].StatusCode != 403 {
		t.Fatalf("expected one persisted disable for the platform, got %+v", persisted)
	}

	// Persist node state before shutdown (weak-persist data is batch-flushed).
	// The platform-scoped disable itself is already on disk: it is written
	// synchronously when the upstream status code is matched.
	engine1.MarkNodeStatic(hash.Hex())
	engine1.MarkSubscriptionNode(subID, hash.Hex())
	engine1.MarkNodeDynamic(hash.Hex())
	engine1.MarkNodeLatency(hash.Hex(), latencyDir)
	if err := engine1.FlushDirtySets(newFlushReaders(pool1, subManager1, router1)); err != nil {
		t.Fatalf("first FlushDirtySets: %v", err)
	}

	if err := closer1.Close(); err != nil {
		t.Fatalf("first closer.Close: %v", err)
	}

	// ---------------- run 2 ----------------
	engine2, closer2, err := state.PersistenceBootstrap(stateDir, cacheDir)
	if err != nil {
		t.Fatalf("second PersistenceBootstrap: %v", err)
	}
	defer func() { _ = closer2.Close() }()

	subManager2, pool2 := newPersistingBootstrapRuntime(runtimeCfg, engine2)
	if err := bootstrapTopology(engine2, subManager2, pool2, envCfg); err != nil {
		t.Fatalf("second bootstrapTopology: %v", err)
	}
	outboundMgr2 := outbound.NewOutboundManager(pool2, &testutil.StubOutboundBuilder{})
	if err := bootstrapNodes(engine2, pool2, subManager2, outboundMgr2, envCfg, runtimeCfg.LatencyAuthorities); err != nil {
		t.Fatalf("bootstrapNodes: %v", err)
	}
	pool2.RebuildAllPlatforms()

	plat2, _ := pool2.GetPlatform(platformID)
	other2, _ := pool2.GetPlatform(otherID)
	if plat2 == nil || other2 == nil {
		t.Fatal("platforms missing after restart")
	}
	if plat2.View().Contains(hash) {
		t.Fatal("platform-scoped disable was lost across restart")
	}
	if !other2.View().Contains(hash) {
		t.Fatal("other platform lost the node across restart")
	}
	if !pool2.IsNodeDisabledOnPlatform(platformID, hash) {
		t.Fatal("disable should be reported after restart")
	}
	if got := plat2.DisableOnStatusCodes; len(got) != 1 || got[0] != 403 {
		t.Fatalf("disable_on_status_codes not restored from state.db: got %v", got)
	}

	// A sticky account bound to the disabled node must be re-routed, not fail.
	router2 := routing.NewRouter(routing.RouterConfig{
		Pool:            pool2,
		Authorities:     func() []string { return []string{latencyDir} },
		P2CWindow:       func() time.Duration { return 5 * time.Minute },
		NodeTagResolver: pool2.ResolveNodeDisplayTag,
	})
	if _, err := router2.RouteRequest("DisablePlat", "acct", "https://"+latencyDir+"/x"); err == nil {
		t.Fatal("expected NO_AVAILABLE_NODES when the platform's only node is disabled")
	}
	// Clearing the disable brings the node back on that platform only.
	if !pool2.EnableNodeForPlatform(platformID, hash) {
		t.Fatal("expected enable to change state")
	}
	if !plat2.View().Contains(hash) {
		t.Fatal("node should be routable again after the disable is cleared")
	}
	route, err := router2.RouteRequest("DisablePlat", "acct", "https://"+latencyDir+"/x")
	if err != nil {
		t.Fatalf("RouteRequest after re-enable: %v", err)
	}
	if route.NodeHash != hash {
		t.Fatalf("route hash: got %s, want %s", route.NodeHash.Hex(), hash.Hex())
	}
}

// directOutbound dials the requested destination directly, so the node's
// traffic reaches the httptest upstream.
type directOutbound struct{}

func (*directOutbound) Type() string           { return "direct" }
func (*directOutbound) Tag() string            { return "direct" }
func (*directOutbound) Dependencies() []string { return nil }
func (*directOutbound) Network() []string      { return []string{"tcp"} }

func (*directOutbound) DialContext(ctx context.Context, network string, dest M.Socksaddr) (net.Conn, error) {
	return net.Dial(network, dest.String())
}

func (*directOutbound) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	return nil, net.ErrClosed // packet dialing is not used by this test
}
