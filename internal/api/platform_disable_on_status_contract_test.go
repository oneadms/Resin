package api

import (
	"net/http"
	"testing"
)

func TestAPIContract_PlatformDisableOnStatusCodes(t *testing.T) {
	srv, _, _ := newControlPlaneTestServer(t)

	// Defaults to an empty rule when omitted.
	rec := doJSONRequest(t, srv, http.MethodPost, "/api/v1/platforms", map[string]any{
		"name": "status-codes",
	}, true)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create status: got %d, want %d, body=%s", rec.Code, http.StatusCreated, rec.Body.String())
	}
	body := decodeJSONMap(t, rec)
	if codes, ok := body["disable_on_status_codes"].([]any); !ok || len(codes) != 0 {
		t.Fatalf("create disable_on_status_codes: got %v, want []", body["disable_on_status_codes"])
	}
	platformID, _ := body["id"].(string)
	if platformID == "" {
		t.Fatalf("create platform missing id: body=%s", rec.Body.String())
	}

	// Create with a rule; duplicates are removed and the list is sorted.
	rec = doJSONRequest(t, srv, http.MethodPost, "/api/v1/platforms", map[string]any{
		"name":                    "status-codes-2",
		"disable_on_status_codes": []any{403, 429, 403},
	}, true)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create with rule status: got %d, want %d, body=%s", rec.Code, http.StatusCreated, rec.Body.String())
	}
	body = decodeJSONMap(t, rec)
	assertFloat64Slice(t, body["disable_on_status_codes"], []float64{403, 429})
	platformID2, _ := body["id"].(string)

	// PATCH replaces the whole list and persists it.
	rec = doJSONRequest(t, srv, http.MethodPatch, "/api/v1/platforms/"+platformID2, map[string]any{
		"disable_on_status_codes": []any{451},
	}, true)
	if rec.Code != http.StatusOK {
		t.Fatalf("patch status: got %d, want %d, body=%s", rec.Code, http.StatusOK, rec.Body.String())
	}
	assertFloat64Slice(t, decodeJSONMap(t, rec)["disable_on_status_codes"], []float64{451})

	rec = doJSONRequest(t, srv, http.MethodGet, "/api/v1/platforms/"+platformID2, nil, true)
	if rec.Code != http.StatusOK {
		t.Fatalf("get status: got %d, want %d, body=%s", rec.Code, http.StatusOK, rec.Body.String())
	}
	assertFloat64Slice(t, decodeJSONMap(t, rec)["disable_on_status_codes"], []float64{451})

	// Invalid values are rejected without changing the stored rule.
	for name, payload := range map[string]map[string]any{
		"not-an-array":   {"disable_on_status_codes": 403},
		"string-element": {"disable_on_status_codes": []any{"403"}},
		"float-element":  {"disable_on_status_codes": []any{403.5}},
		"out-of-range":   {"disable_on_status_codes": []any{999}},
		"too-low":        {"disable_on_status_codes": []any{99}},
	} {
		rec = doJSONRequest(t, srv, http.MethodPatch, "/api/v1/platforms/"+platformID, payload, true)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("patch %s: got %d, want %d, body=%s", name, rec.Code, http.StatusBadRequest, rec.Body.String())
		}
		assertErrorCode(t, rec, "INVALID_ARGUMENT")
	}

	// An empty list clears the rule.
	rec = doJSONRequest(t, srv, http.MethodPatch, "/api/v1/platforms/"+platformID2, map[string]any{
		"disable_on_status_codes": []any{},
	}, true)
	if rec.Code != http.StatusOK {
		t.Fatalf("clear status: got %d, want %d, body=%s", rec.Code, http.StatusOK, rec.Body.String())
	}
	assertFloat64Slice(t, decodeJSONMap(t, rec)["disable_on_status_codes"], []float64{})

	// The platform-level disabled-nodes endpoint is reachable and empty by default.
	rec = doJSONRequest(t, srv, http.MethodGet, "/api/v1/platforms/"+platformID2+"/disabled-nodes", nil, true)
	if rec.Code != http.StatusOK {
		t.Fatalf("list disabled nodes status: got %d, want %d, body=%s", rec.Code, http.StatusOK, rec.Body.String())
	}
	if items, ok := decodeJSONMap(t, rec)["items"].([]any); !ok || len(items) != 0 {
		t.Fatalf("expected empty disabled-nodes list, got %s", rec.Body.String())
	}

	// Enabling a node that is not disabled on the platform is a 404.
	rec = doJSONRequest(t, srv, http.MethodDelete,
		"/api/v1/platforms/"+platformID2+"/disabled-nodes/00000000000000000000000000000000", nil, true)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("enable non-disabled node: got %d, want %d, body=%s", rec.Code, http.StatusNotFound, rec.Body.String())
	}
	assertErrorCode(t, rec, "NOT_FOUND")
}

func assertFloat64Slice(t *testing.T, got any, want []float64) {
	t.Helper()
	items, ok := got.([]any)
	if !ok {
		t.Fatalf("expected a JSON array, got %T (%v)", got, got)
	}
	if len(items) != len(want) {
		t.Fatalf("slice length: got %d (%v), want %d (%v)", len(items), items, len(want), want)
	}
	for i, item := range items {
		f, ok := item.(float64)
		if !ok || f != want[i] {
			t.Fatalf("slice[%d]: got %v, want %v (full: %v)", i, item, want[i], items)
		}
	}
}
