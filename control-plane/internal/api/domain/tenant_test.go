package domain

import (
	"strings"
	"testing"
)

func TestTenantIDValidationAndPrincipal(t *testing.T) {
	if err := DefaultTenantID.Validate(); err != nil {
		t.Fatalf("DefaultTenantID.Validate() = %v, want nil", err)
	}
	if err := TenantID("acme-corp_01.prod").Validate(); err != nil {
		t.Fatalf("valid TenantID rejected: %v", err)
	}
	for _, bad := range []TenantID{"", "   ", "bad/tenant", "bad tenant", TenantID(strings.Repeat("a", 129))} {
		if err := bad.Validate(); !IsCode(err, ErrCodeValidation) {
			t.Fatalf("TenantID(%q).Validate() = %v, want ErrCodeValidation", bad, err)
		}
	}
	if !IsValidTenantStatus(TenantStatusActive) || !IsValidTenantStatus(TenantStatusSuspended) {
		t.Fatal("expected active and suspended tenant statuses to be valid")
	}
	if IsValidTenantStatus(TenantStatus("deleted")) {
		t.Fatal("expected unknown tenant status to be invalid")
	}

	p := Principal{Username: "alice", AuthMethod: AuthMethodOIDC}
	if p.HasTenant() {
		t.Fatal("expected empty TenantID on Principal to report HasTenant=false")
	}
	p.TenantID = "acme"
	if !p.HasTenant() {
		t.Fatal("expected valid TenantID on Principal to report HasTenant=true")
	}
}
