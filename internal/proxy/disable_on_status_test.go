package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/outbound"
	"github.com/Resinat/Resin/internal/platform"
	"github.com/Resinat/Resin/internal/routing"
	"github.com/Resinat/Resin/internal/subscription"
	"github.com/Resinat/Resin/internal/testutil"
	"github.com/Resinat/Resin/internal/topology"
	"github.com/sagernet/sing-box/adapter"
	M "github.com/sagernet/sing/common/metadata"
)

// disableStatusEnv is a real end-to-end environment: the proxy's Health is the
// real GlobalNodePool, so the whole chain (upstream status -> proxy detection
// -> pool disable -> routable view removal) is exercised.
type disableStatusEnv struct {
	pool   *topology.GlobalNodePool
	router *routing.Router
	plat   *platform.Platform
	hash   node.Hash
}

func newDisableStatusEnv(t *testing.T, disableOnStatusCodes []int) *disableStatusEnv {
	t.Helper()

	subMgr := topology.NewSubscriptionManager()
	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		SubLookup:              subMgr.Lookup,
		GeoLookup:              func(netip.Addr) string { return "us" },
		MaxLatencyTableEntries: 16,
		MaxConsecutiveFailures: func() int { return 3 },
	})

	plat := platform.NewPlatform("plat-id", "plat", nil, nil)
	plat.StickyTTLNs = int64(time.Hour)
	plat.ReverseProxyMissAction = "TREAT_AS_EMPTY"
	plat.DisableOnStatusCodes = disableOnStatusCodes
	pool.RegisterPlatform(plat)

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
	outbound.NewOutboundManager(pool, &testutil.StubOutboundBuilder{}).EnsureNodeOutbound(hash)
	entry.SetEgressIP(netip.MustParseAddr("203.0.113.10"))
	if entry.LatencyTable == nil {
		t.Fatal("latency table should be initialized")
	}
	entry.LatencyTable.Update("example.com", 20*time.Millisecond, 10*time.Minute)
	pool.RecordResult(hash, true)
	pool.NotifyNodeDirty(hash)
	if !plat.View().Contains(hash) {
		t.Fatal("node should be routable before the test")
	}

	router := routing.NewRouter(routing.RouterConfig{
		Pool:        pool,
		Authorities: func() []string { return []string{"example.com"} },
		P2CWindow:   func() time.Duration { return 10 * time.Minute },
	})
	return &disableStatusEnv{pool: pool, router: router, plat: plat, hash: hash}
}

// setDialDirect routes the node's outbound straight to the test upstream.
func (e *disableStatusEnv) setDialDirect(t *testing.T) {
	t.Helper()
	entry, ok := e.pool.GetEntry(e.hash)
	if !ok {
		t.Fatal("node not found")
	}
	ob := &mockOutbound{dialFunc: func(ctx context.Context, network string, dest M.Socksaddr) (net.Conn, error) {
		return net.Dial("tcp", dest.String())
	}}
	var wrapped adapter.Outbound = ob
	entry.Outbound.Store(&wrapped)
}

func waitForLog(t *testing.T, emitter *mockEventEmitter) RequestLogEntry {
	t.Helper()
	select {
	case ev := <-emitter.logCh:
		return ev
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for request log event")
		return RequestLogEntry{}
	}
}

func TestForwardProxy_UpstreamStatusDisablesNodeOnPlatform(t *testing.T) {
	env := newDisableStatusEnv(t, []int{403})
	env.setDialDirect(t)
	emitter := newMockEventEmitter()

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	}))
	defer upstream.Close()

	fp := NewForwardProxy(ForwardProxyConfig{
		ProxyToken: "tok",
		Router:     env.router,
		Pool:       env.pool,
		Health:     env.pool,
		Events:     emitter,
	})

	req := httptest.NewRequest(http.MethodGet, upstream.URL+"/blocked", nil)
	req.Header.Set("Proxy-Authorization", basicAuth("tok", "plat"))
	w := httptest.NewRecorder()
	fp.ServeHTTP(w, req)

	// The upstream response is still relayed to the client unchanged.
	if w.Code != http.StatusForbidden {
		t.Fatalf("status: got %d, want %d (resinErr=%q)", w.Code, http.StatusForbidden, w.Header().Get("X-Resin-Error"))
	}
	if got := w.Header().Get("X-Resin-Error"); got != "" {
		t.Fatalf("upstream 403 must be relayed as-is, not rewritten into a Resin error: %q", got)
	}

	// The node is disabled on this platform immediately.
	if env.plat.View().Contains(env.hash) {
		t.Fatal("node should have been removed from the platform routable view")
	}
	if !env.pool.IsNodeDisabledOnPlatform("plat-id", env.hash) {
		t.Fatal("node should be reported as disabled on the platform")
	}

	// And the request log records why.
	logEv := waitForLog(t, emitter)
	if !logEv.NodeDisabledByStatus || logEv.NodeDisabledByStatusCode != 403 {
		t.Fatalf("log should mark the node disable: %+v", logEv)
	}
	if logEv.HTTPStatus != http.StatusForbidden {
		t.Fatalf("logged status: got %d, want 403", logEv.HTTPStatus)
	}
}

func TestForwardProxy_ResinOwn403DoesNotDisableNode(t *testing.T) {
	// Resin answers 403 itself for failed proxy auth (AUTH_FAILED). That is a
	// local decision, not evidence that the upstream blocked the egress IP,
	// so it must never disable a node.
	env := newDisableStatusEnv(t, []int{403})
	env.setDialDirect(t)

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Fatal("upstream must not be reached when proxy auth fails")
	}))
	defer upstream.Close()

	fp := NewForwardProxy(ForwardProxyConfig{
		ProxyToken: "tok",
		Router:     env.router,
		Pool:       env.pool,
		Health:     env.pool,
		Events:     NoOpEventEmitter{},
	})

	req := httptest.NewRequest(http.MethodGet, upstream.URL+"/anything", nil)
	req.Header.Set("Proxy-Authorization", basicAuth("wrong-token", "plat"))
	w := httptest.NewRecorder()
	fp.ServeHTTP(w, req)

	if w.Code != http.StatusForbidden || w.Header().Get("X-Resin-Error") != "AUTH_FAILED" {
		t.Fatalf("expected Resin AUTH_FAILED 403, got %d (%q)", w.Code, w.Header().Get("X-Resin-Error"))
	}
	if !env.plat.View().Contains(env.hash) {
		t.Fatal("Resin's own 403 must NOT disable the node")
	}
	// Auth is rejected before a request lifecycle exists, so no log event is
	// emitted on this path and there is nothing further to inspect.
}

func TestForwardProxy_StatusNotConfiguredKeepsNode(t *testing.T) {
	env := newDisableStatusEnv(t, []int{403})
	env.setDialDirect(t)
	emitter := newMockEventEmitter()

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests) // 429 is not configured
	}))
	defer upstream.Close()

	fp := NewForwardProxy(ForwardProxyConfig{
		ProxyToken: "tok",
		Router:     env.router,
		Pool:       env.pool,
		Health:     env.pool,
		Events:     emitter,
	})
	req := httptest.NewRequest(http.MethodGet, upstream.URL+"/limited", nil)
	req.Header.Set("Proxy-Authorization", basicAuth("tok", "plat"))
	fp.ServeHTTP(httptest.NewRecorder(), req)

	if !env.plat.View().Contains(env.hash) {
		t.Fatal("an unconfigured status code must not disable the node")
	}
	if logEv := waitForLog(t, emitter); logEv.NodeDisabledByStatus {
		t.Fatalf("unconfigured status must not be logged as a node disable: %+v", logEv)
	}
}

func TestReverseProxy_UpstreamStatusDisablesNodeOnPlatform(t *testing.T) {
	env := newDisableStatusEnv(t, []int{403})
	env.setDialDirect(t)
	emitter := newMockEventEmitter()

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	}))
	defer upstream.Close()

	host := strings.TrimPrefix(upstream.URL, "http://")
	path := fmt.Sprintf("/tok/plat:acct/http/%s/api/v1/items", host)

	rp := NewReverseProxy(ReverseProxyConfig{
		ProxyToken:     "tok",
		Router:         env.router,
		Pool:           env.pool,
		PlatformLookup: env.pool,
		Health:         env.pool,
		Events:         emitter,
	})
	w := httptest.NewRecorder()
	rp.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))

	if w.Code != http.StatusForbidden {
		t.Fatalf("status: got %d, want 403 (resinErr=%q)", w.Code, w.Header().Get("X-Resin-Error"))
	}
	if env.plat.View().Contains(env.hash) {
		t.Fatal("node should have been removed from the platform routable view")
	}
	logEv := waitForLog(t, emitter)
	if !logEv.NodeDisabledByStatus || logEv.NodeDisabledByStatusCode != 403 {
		t.Fatalf("log should mark the node disable: %+v", logEv)
	}
}

func TestShouldDisableForUpstreamStatus_RequiresPlatformRule(t *testing.T) {
	h := node.HashFromRawOptions([]byte(`{"type":"ss","n":"status-rule"}`))

	// A recorder without platform lookup never triggers the rule.
	rec := &mockHealthRecorder{}
	if disableNodeForUpstreamStatus(rec, routing.RouteResult{PlatformID: "plat", NodeHash: h}, 403) {
		t.Fatal("plain HealthRecorder must never trigger a disable")
	}
	if disableNodeForUpstreamStatus(nil, routing.RouteResult{PlatformID: "plat", NodeHash: h}, 403) {
		t.Fatal("nil health must never trigger a disable")
	}
}
