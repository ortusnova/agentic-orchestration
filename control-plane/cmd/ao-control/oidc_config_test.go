package main

import (
	"io"
	"slices"
	"testing"
)

func TestParseFlagsOIDCZitadelAndBuildAuthConfig(t *testing.T) {
	cfg, err := parseFlags([]string{
		"--session-secret", "test-session-secret-0123456789",
		"--oidc-issuer", "https://auth.example.com",
		"--oidc-client-id", "web-client",
		"--oidc-redirect-url", "https://control.example.com/api/auth/callback",
		"--oidc-device-client-id", "cli-client",
		"--oidc-scopes", "openid profile email urn:zitadel:iam:org:project:roles urn:zitadel:iam:user:resourceowner",
		"--oidc-device-scopes", "openid,profile,email,urn:zitadel:iam:org:project:roles",
		"--oidc-roles-claim", "groups,urn:zitadel:iam:org:project:roles",
		"--oidc-org-id-claim", "org_id,urn:zitadel:iam:user:resourceowner:id",
		"--oidc-approver-groups", "ao-approvers",
		"--oidc-planner-groups", "ao-planners",
		"--oidc-operator-groups", "ao-operators",
	}, io.Discard)
	if err != nil {
		t.Fatalf("parseFlags: %v", err)
	}
	authCfg, err := cfg.buildAuthConfig()
	if err != nil {
		t.Fatalf("buildAuthConfig: %v", err)
	}
	if authCfg.OIDC == nil {
		t.Fatalf("expected OIDC config to be populated")
	}
	if authCfg.OIDC.RolesClaim != "groups,urn:zitadel:iam:org:project:roles" {
		t.Fatalf("RolesClaim = %q", authCfg.OIDC.RolesClaim)
	}
	if authCfg.OIDC.OrgIDClaim != "org_id,urn:zitadel:iam:user:resourceowner:id" {
		t.Fatalf("OrgIDClaim = %q", authCfg.OIDC.OrgIDClaim)
	}
	if !slices.Contains(authCfg.OIDC.Scopes, "openid profile email urn:zitadel:iam:org:project:roles urn:zitadel:iam:user:resourceowner") {
		t.Fatalf("unexpected OIDC Scopes: %v", authCfg.OIDC.Scopes)
	}
	if len(authCfg.OIDC.DeviceScopes) != 4 || authCfg.OIDC.DeviceScopes[3] != "urn:zitadel:iam:org:project:roles" {
		t.Fatalf("unexpected OIDC DeviceScopes: %v", authCfg.OIDC.DeviceScopes)
	}
}
