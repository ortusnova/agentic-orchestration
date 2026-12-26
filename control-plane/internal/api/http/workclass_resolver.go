package apihttp

import (
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/service"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

// ValidateWorkClassRecordPolicy delegates to the canonical transport-agnostic
// core service implementation in internal/api/service.
func ValidateWorkClassRecordPolicy(base *workclass.Catalog, name, configJSON string) error {
	return service.ValidateWorkClassRecordPolicy(base, name, configJSON)
}

// TenantWorkClassResolver aliases the canonical service.TenantWorkClassResolver.
type TenantWorkClassResolver = service.TenantWorkClassResolver

// NewTenantWorkClassResolver creates a tenant-aware WorkClass catalog resolver.
func NewTenantWorkClassResolver(st store.TenantTxRunner, base *workclass.Catalog) *TenantWorkClassResolver {
	return service.NewTenantWorkClassResolver(st, base)
}
