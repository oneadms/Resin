package api

import (
	"net/http"

	"github.com/Resinat/Resin/internal/service"
)

// HandleListPlatformDisabledNodes returns a handler for
// GET /api/v1/platforms/{id}/disabled-nodes.
func HandleListPlatformDisabledNodes(cp *service.ControlPlaneService) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id, ok := requireUUIDPathParam(w, r, "id", "platform_id")
		if !ok {
			return
		}
		items, err := cp.ListPlatformDisabledNodes(id)
		if err != nil {
			writeServiceError(w, err)
			return
		}
		WriteJSON(w, http.StatusOK, map[string]any{"items": items})
	}
}

// HandleEnablePlatformNode returns a handler for
// DELETE /api/v1/platforms/{id}/disabled-nodes/{hash}.
func HandleEnablePlatformNode(cp *service.ControlPlaneService) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id, ok := requireUUIDPathParam(w, r, "id", "platform_id")
		if !ok {
			return
		}
		hash := PathParam(r, "hash")
		if hash == "" {
			writeInvalidArgument(w, "node_hash: required")
			return
		}
		if err := cp.EnablePlatformNode(id, hash); err != nil {
			writeServiceError(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}
}
