package apihttp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
)

const defaultSSEHeartbeatInterval = 15 * time.Second

// RegisterProjectRoutes mounts the declarative read-only project routes on mux:
//   - GET  /api/projects
//   - GET  /api/projects/{slug}
//   - POST /api/projects/{slug}/sync/retry
//   - GET  /api/projects/{slug}/validation
//   - GET  /api/projects/{slug}/graph
//   - GET  /api/projects/{slug}/events
//   - GET  /api/projects/{slug}/changes/{change}/requirements
func (r *ProjectRegistry) RegisterProjectRoutes(mux *http.ServeMux, auth *Authenticator) {
	if auth == nil {
		return
	}
	tr := NewTypedRouter(mux, auth)
	tr.HandleTenantFunc("GET /api/projects", RouteSecurity{Role: domain.RoleOperator, AuditAction: "project.list"}, r.handleListProjects)
	tr.HandleTenantFunc("GET /api/projects/{slug}", RouteSecurity{Role: domain.RoleOperator, AuditAction: "project.get"}, r.handleGetProject)
	tr.HandleTenantFunc("POST /api/projects/{slug}/sync/retry", RouteSecurity{Role: domain.RoleOperator, AuditAction: "project.sync.retry"}, r.handleSyncRetry)
	tr.HandleTenantFunc("GET /api/projects/{slug}/validation", RouteSecurity{Role: domain.RoleOperator, AuditAction: "project.validation"}, r.handleValidation)
	tr.HandleTenantFunc("GET /api/projects/{slug}/graph", RouteSecurity{Role: domain.RoleOperator, AuditAction: "project.graph"}, r.handleGraph)
	tr.HandleTenantFunc("GET /api/projects/{slug}/events", RouteSecurity{Role: domain.RoleOperator, AuditAction: "project.events"}, r.handleEvents)
	tr.HandleTenantFunc("GET /api/projects/{slug}/changes/{change}/requirements", RouteSecurity{Role: domain.RoleOperator, AuditAction: "project.change.requirements"}, r.handleChangeRequirements)
}

func (r *ProjectRegistry) projectSummary(ctx context.Context, ps *projectState) ProjectSummary {
	g, err := r.rebuildOne(ctx, ps.cfg.Slug)
	if err != nil {
		g = emptyMergedGraph(r.nowFn().UTC())
	}
	epics := 0
	stories := 0
	for _, n := range g.Nodes {
		switch n.Kind {
		case "epic":
			epics++
		case "story":
			stories++
		}
	}
	return ProjectSummary{
		ID:            ps.id,
		Slug:          ps.cfg.Slug,
		Name:          ps.cfg.Name,
		StorePath:     ps.cfg.StorePath,
		Repository:    ps.cfg.Repository,
		CreatedAt:     timeToUnixFloat(ps.createdAt),
		Valid:         g.Validation.Valid,
		Errors:        len(g.Validation.Errors),
		Epics:         epics,
		Stories:       stories,
		SessionActive: false,
	}
}

func (r *ProjectRegistry) handleListProjects(w http.ResponseWriter, req *http.Request) {
	if _, _, ok := requirePrincipalTenant(w, req); !ok {
		return
	}
	slugs := r.Slugs()
	out := make([]ProjectSummary, 0, len(slugs))
	for _, slug := range slugs {
		if ps, ok := r.lookup(slug); ok {
			out = append(out, r.projectSummary(req.Context(), ps))
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"projects": out})
}

func (r *ProjectRegistry) handleGetProject(w http.ResponseWriter, req *http.Request) {
	if _, _, ok := requirePrincipalTenant(w, req); !ok {
		return
	}
	slug := strings.TrimSpace(req.PathValue("slug"))
	ps, ok := r.lookup(slug)
	if !ok || ps.cfg.Slug != slug {
		writeError(w, http.StatusNotFound, "not_found", fmt.Sprintf("unknown project %q", slug))
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"project":       r.projectSummary(req.Context(), ps),
		"tracker":       nil,
		"tracker_error": nil,
	})
}

func (r *ProjectRegistry) handleSyncRetry(w http.ResponseWriter, req *http.Request) {
	if _, _, ok := requirePrincipalTenant(w, req); !ok {
		return
	}
	slug := strings.TrimSpace(req.PathValue("slug"))
	ps, ok := r.lookup(slug)
	if !ok || ps.cfg.Slug != slug {
		writeError(w, http.StatusNotFound, "not_found", fmt.Sprintf("unknown project %q", slug))
		return
	}
	st, err := r.TriggerSyncRetry(req.Context(), slug)
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func (r *ProjectRegistry) handleValidation(w http.ResponseWriter, req *http.Request) {
	if _, _, ok := requirePrincipalTenant(w, req); !ok {
		return
	}
	slug := strings.TrimSpace(req.PathValue("slug"))
	ps, ok := r.lookup(slug)
	if !ok || ps.cfg.Slug != slug {
		writeError(w, http.StatusNotFound, "not_found", fmt.Sprintf("unknown project %q", slug))
		return
	}
	g, err := r.rebuildOne(req.Context(), slug)
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"version":   g.Validation.Version,
		"valid":     g.Validation.Valid,
		"errors":    g.Validation.Errors,
		"has_graph": len(g.Nodes) > 0,
	})
}

func (r *ProjectRegistry) handleGraph(w http.ResponseWriter, req *http.Request) {
	if _, _, ok := requirePrincipalTenant(w, req); !ok {
		return
	}
	slug := strings.TrimSpace(req.PathValue("slug"))
	ps, ok := r.lookup(slug)
	if !ok || ps.cfg.Slug != slug {
		writeError(w, http.StatusNotFound, "not_found", fmt.Sprintf("unknown project %q", slug))
		return
	}
	g, err := r.rebuildOne(req.Context(), slug)
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, g)
}

func (r *ProjectRegistry) handleEvents(w http.ResponseWriter, req *http.Request) {
	_, tenantID, ok := requirePrincipalTenant(w, req)
	if !ok {
		return
	}
	slug := strings.TrimSpace(req.PathValue("slug"))
	ps, ok := r.lookup(slug)
	if !ok || ps.cfg.Slug != slug {
		writeError(w, http.StatusNotFound, "not_found", fmt.Sprintf("unknown project %q", slug))
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "streaming_unsupported", "streaming is not supported")
		return
	}

	initial, err := r.rebuildOne(req.Context(), slug)
	if err != nil {
		writeDomainError(w, err)
		return
	}

	ch := make(chan MergedGraph, 4)
	ps.mu.Lock()
	ps.subs[ch] = tenantID
	ps.mu.Unlock()
	defer func() {
		ps.mu.Lock()
		delete(ps.subs, ch)
		ps.mu.Unlock()
	}()

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)

	if err := writeSSEEvent(w, "graph", initial); err != nil {
		return
	}
	flusher.Flush()

	ticker := time.NewTicker(r.heartbeat)
	defer ticker.Stop()

	for {
		select {
		case <-req.Context().Done():
			return
		case g := <-ch:
			if err := writeSSEEvent(w, "graph", g); err != nil {
				return
			}
			flusher.Flush()
		case <-ticker.C:
			if _, err := fmt.Fprint(w, ": keepalive\n\n"); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}

func writeSSEEvent(w http.ResponseWriter, event string, payload any) error {
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, raw)
	return err
}

func (r *ProjectRegistry) handleChangeRequirements(w http.ResponseWriter, req *http.Request) {
	_, tenantID, ok := requirePrincipalTenant(w, req)
	if !ok {
		return
	}
	ctx := ContextWithTenantID(req.Context(), tenantID)
	slug := strings.TrimSpace(req.PathValue("slug"))
	pc, found := r.ResolveForTenant(ctx, tenantID, slug)
	if !found || pc.Slug != slug {
		writeError(w, http.StatusNotFound, "not_found", fmt.Sprintf("unknown project %q", slug))
		return
	}
	change := strings.TrimSpace(req.PathValue("change"))
	resp, err := loadChangeRequirements(pc.StorePath, change)
	if err != nil {
		if errors.Is(err, errUnknownChange) {
			writeError(w, http.StatusNotFound, "unknown_change", fmt.Sprintf("no change %q in the store", change))
			return
		}
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}
