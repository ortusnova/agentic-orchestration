package features_test

import (
	"fmt"
	"net/http"
)

// apiCaller dispatches an authenticated Control API request for tenant.
type apiCaller func(method, path, tenant string, body any) (int, map[string]any, error)

// tenantIsolationSpec describes a tenant-owned Control API resource created by
// OwnerTenant and probed by OtherTenant to prove strict cross-tenant isolation
// (Create-as-A -> Read/Update/Delete/List-as-B returns 404/403/empty, while A's
// resource remains intact).
type tenantIsolationSpec struct {
	ResourceName string
	OwnerTenant  string
	OtherTenant  string
	ItemID       string
	ItemPath     string // Optional GET/PUT/DELETE item path (e.g. "/api/v1/flows/{id}")
	UpdateMethod string // Optional (e.g. http.MethodPut or http.MethodPost)
	UpdatePath   string // Defaults to ItemPath when empty
	UpdateBody   any
	DeletePath   string // Optional DELETE path (e.g. "/api/v1/flows/{id}")
	ListPath     string // Optional GET list path (e.g. "/api/v1/flows")
	ListKey      string // JSON field holding the slice (e.g. "flows", "sessions", "records")
	IDField      string // JSON field identifying each item (defaults to "id")
	VerifyOwner  bool   // When true and ItemPath != "", asserts OwnerTenant GET still returns 200
}

// assertTenantIsolated proves that a resource created by OwnerTenant cannot be
// read, updated, deleted, or listed by OtherTenant, and that OtherTenant's
// rejected mutation attempts leave OwnerTenant's resource intact.
func assertTenantIsolated(call apiCaller, spec tenantIsolationSpec) error {
	if spec.OwnerTenant == "" || spec.OtherTenant == "" {
		return fmt.Errorf("tenancytest(%s): owner and other tenants are required", spec.ResourceName)
	}
	idField := spec.IDField
	if idField == "" {
		idField = "id"
	}

	// 1. Read-as-B must return 404 or 403.
	if spec.ItemPath != "" {
		code, doc, err := call(http.MethodGet, spec.ItemPath, spec.OtherTenant, nil)
		if err != nil {
			return fmt.Errorf("tenancytest(%s): GET %s as %s: %w", spec.ResourceName, spec.ItemPath, spec.OtherTenant, err)
		}
		if code != http.StatusNotFound && code != http.StatusForbidden {
			return fmt.Errorf("tenancytest(%s): cross-tenant GET %s as %s returned HTTP %d (want 404 or 403); body=%v",
				spec.ResourceName, spec.ItemPath, spec.OtherTenant, code, doc)
		}
	}

	// 2. Update-as-B must return 404 or 403.
	if spec.UpdateMethod != "" {
		updPath := spec.UpdatePath
		if updPath == "" {
			updPath = spec.ItemPath
		}
		code, doc, err := call(spec.UpdateMethod, updPath, spec.OtherTenant, spec.UpdateBody)
		if err != nil {
			return fmt.Errorf("tenancytest(%s): %s %s as %s: %w", spec.ResourceName, spec.UpdateMethod, updPath, spec.OtherTenant, err)
		}
		if code != http.StatusNotFound && code != http.StatusForbidden {
			return fmt.Errorf("tenancytest(%s): cross-tenant %s %s as %s returned HTTP %d (want 404 or 403); body=%v",
				spec.ResourceName, spec.UpdateMethod, updPath, spec.OtherTenant, code, doc)
		}
	}

	// 3. Delete-as-B must return 404 or 403.
	if spec.DeletePath != "" {
		code, doc, err := call(http.MethodDelete, spec.DeletePath, spec.OtherTenant, nil)
		if err != nil {
			return fmt.Errorf("tenancytest(%s): DELETE %s as %s: %w", spec.ResourceName, spec.DeletePath, spec.OtherTenant, err)
		}
		if code != http.StatusNotFound && code != http.StatusForbidden {
			return fmt.Errorf("tenancytest(%s): cross-tenant DELETE %s as %s returned HTTP %d (want 404 or 403); body=%v",
				spec.ResourceName, spec.DeletePath, spec.OtherTenant, code, doc)
		}
	}

	// 4. List-as-B must return 200 and omit OwnerTenant's item (or be empty).
	if spec.ListPath != "" && spec.ListKey != "" {
		code, doc, err := call(http.MethodGet, spec.ListPath, spec.OtherTenant, nil)
		if err != nil {
			return fmt.Errorf("tenancytest(%s): GET %s as %s: %w", spec.ResourceName, spec.ListPath, spec.OtherTenant, err)
		}
		if code != http.StatusOK {
			return fmt.Errorf("tenancytest(%s): GET %s as %s returned HTTP %d (want 200); body=%v",
				spec.ResourceName, spec.ListPath, spec.OtherTenant, code, doc)
		}
		rawList, exists := doc[spec.ListKey]
		if !exists {
			return fmt.Errorf("tenancytest(%s): GET %s as %s missing expected list key %q (body=%v)",
				spec.ResourceName, spec.ListPath, spec.OtherTenant, spec.ListKey, doc)
		}
		var items []any
		if rawList != nil {
			var ok bool
			items, ok = rawList.([]any)
			if !ok {
				return fmt.Errorf("tenancytest(%s): GET %s as %s key %q has type %T, want array (body=%v)",
					spec.ResourceName, spec.ListPath, spec.OtherTenant, spec.ListKey, rawList, doc)
			}
		}
		for _, raw := range items {
			m, ok := raw.(map[string]any)
			if !ok {
				continue
			}
			gotID, _ := m[idField].(string)
			if spec.ItemID == "" || gotID == spec.ItemID {
				return fmt.Errorf("tenancytest(%s): cross-tenant GET %s as %s leaked item %q (list=%v)",
					spec.ResourceName, spec.ListPath, spec.OtherTenant, gotID, items)
			}
		}
	}

	// 5. Verify OwnerTenant's resource is still intact after OtherTenant's probes.
	if spec.VerifyOwner && spec.ItemPath != "" {
		code, doc, err := call(http.MethodGet, spec.ItemPath, spec.OwnerTenant, nil)
		if err != nil {
			return fmt.Errorf("tenancytest(%s): verify owner GET %s as %s: %w", spec.ResourceName, spec.ItemPath, spec.OwnerTenant, err)
		}
		if code != http.StatusOK {
			return fmt.Errorf("tenancytest(%s): owner GET %s as %s returned HTTP %d after cross-tenant probes (want 200); body=%v",
				spec.ResourceName, spec.ItemPath, spec.OwnerTenant, code, doc)
		}
	}

	return nil
}
