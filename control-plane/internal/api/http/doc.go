// Package apihttp implements the ao-control HTTP authentication, RBAC,
// CSRF/Origin validation, and auth route layer (/api/{me,auth/mode,about,login,logout,auth/login,auth/callback}).
//
// All four live authentication modes may coexist simultaneously and fail closed
// by default:
//   - Authentik reverse-proxy forward-auth headers (trusted peer CIDRs only)
//   - OIDC Authorization Code + PKCE + JWKS + RFC 8628 Device Flow Bearer JWTs
//   - Local scrypt password + HMAC-SHA256 signed HttpOnly session cookie
//   - Static Bearer operator token(s) with explicit least-privilege roles
//
// This package depends on api_domain for canonical Principal and RBAC semantics
// and never imports SQL drivers, egress proxy, ACP gateway, romcp, or chat
// adapters.
package apihttp
