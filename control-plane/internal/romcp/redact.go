// Package romcp implements Go-stdlib-only, read-only MCP JSON-RPC 2.0 servers
// mounted on the control plane behind authenticated Pomerium/job-token routing:
// openobserve-ro, cluster-ro, and factory-state.
//
// All three servers enforce server-side authentication, strict read-only
// semantics, bounded response sizes/timeouts, and sensitive header/secret
// redaction so raw upstream credentials never leave the control plane.
package romcp

import (
	"encoding/json"
	"net/http"
	"regexp"
	"strings"
)

const redactedValue = "[REDACTED]"

var (
	// Pattern-based secret redaction for free-form strings, logs, and errors.
	reAuthScheme   = regexp.MustCompile(`(?i)\b(bearer|basic|token)\s+[A-Za-z0-9._~+/=-]{6,}`)
	reGitHubToken  = regexp.MustCompile(`\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9_]{8,}\b`)
	reGitHubPAT    = regexp.MustCompile(`\bgithub_pat_[A-Za-z0-9_]{8,}\b`)
	reAPIKeyPrefix = regexp.MustCompile(`\bsk-(?:ant-)?[A-Za-z0-9_-]{8,}\b`)
	reSlackToken   = regexp.MustCompile(`\bxox[baprs]-[A-Za-z0-9-]{8,}\b`)
	reAWSKey       = regexp.MustCompile(`\bAKIA[0-9A-Z]{16}\b`)
	reJWT          = regexp.MustCompile(`\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\b`)
	rePEMKey       = regexp.MustCompile(`(?s)-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?-----END [A-Z0-9 ]*PRIVATE KEY-----`)
	reKVSecret     = regexp.MustCompile(`(?i)\b(password|passwd|secret|token|api[_-]?key|access[_-]?token|refresh[_-]?token|client[_-]?secret|private[_-]?key|authorization)(["']?\s*[:=]\s*["']?)([^\s"',;&}\]]+)`)
	reURLUserInfo  = regexp.MustCompile(`(https?://)([^/\s:@]+):([^/\s@]+)@`)
)

// nonSecretMetricKeys are known numeric/counter keys that contain "token" or
// "secret" in their names but carry usage metrics rather than credentials.
var nonSecretMetricKeys = map[string]bool{
	"input_tokens":          true,
	"output_tokens":         true,
	"cache_read_tokens":     true,
	"cache_write_tokens":    true,
	"total_tokens":          true,
	"limit_tokens":          true,
	"override_tokens":       true,
	"add_tokens":            true,
	"job_max_tokens":        true,
	"workstream_max_tokens": true,
	"token_count":           true,
	"tokens_used":           true,
	"remaining_tokens":      true,
	"filtered_secrets":      true,
}

// Redactor scrubs configured upstream credentials, sensitive headers, sensitive
// JSON field values, and common secret patterns from all outbound MCP payloads.
type Redactor struct {
	literals []string
}

// NewRedactor creates a Redactor that scrubs every non-empty literal secret
// (length >= 4) in addition to standard sensitive header/key/pattern rules.
func NewRedactor(secrets ...string) *Redactor {
	seen := make(map[string]struct{}, len(secrets))
	var literals []string
	for _, s := range secrets {
		s = strings.TrimSpace(s)
		if len(s) < 4 {
			continue
		}
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		literals = append(literals, s)
	}
	return &Redactor{literals: literals}
}

// String redacts configured upstream secrets and credential patterns from s.
func (r *Redactor) String(s string) string {
	if s == "" {
		return ""
	}
	out := s
	if r != nil {
		for _, lit := range r.literals {
			if strings.Contains(out, lit) {
				out = strings.ReplaceAll(out, lit, redactedValue)
			}
		}
	}
	out = rePEMKey.ReplaceAllString(out, "[REDACTED_PRIVATE_KEY]")
	out = reURLUserInfo.ReplaceAllString(out, "${1}"+redactedValue+"@")
	out = reAuthScheme.ReplaceAllString(out, "${1} "+redactedValue)
	out = reGitHubToken.ReplaceAllString(out, redactedValue)
	out = reGitHubPAT.ReplaceAllString(out, redactedValue)
	out = reAPIKeyPrefix.ReplaceAllString(out, redactedValue)
	out = reSlackToken.ReplaceAllString(out, redactedValue)
	out = reAWSKey.ReplaceAllString(out, redactedValue)
	out = reJWT.ReplaceAllString(out, redactedValue)
	out = reKVSecret.ReplaceAllStringFunc(out, func(match string) string {
		sub := reKVSecret.FindStringSubmatch(match)
		if len(sub) < 4 || sub[3] == redactedValue || strings.HasPrefix(sub[3], "[REDACTED") {
			return match
		}
		return sub[1] + sub[2] + redactedValue
	})
	return out
}

// IsSensitiveHeader reports whether header name carries authentication or
// credential material.
func IsSensitiveHeader(name string) bool {
	lower := strings.ToLower(strings.TrimSpace(name))
	switch lower {
	case "authorization", "proxy-authorization", "cookie", "set-cookie",
		"x-api-key", "x-auth-token", "x-access-token", "private-token",
		"x-vault-token", "x-forwarded-access-token", "x-csrf-token", "x-xsrf-token":
		return true
	}
	for _, tok := range []string{"token", "secret", "password", "passwd", "credential", "api-key", "apikey", "cookie", "auth"} {
		if strings.Contains(lower, tok) {
			return true
		}
	}
	return false
}

// Headers returns a redacted copy of an http.Header map.
func (r *Redactor) Headers(h http.Header) map[string][]string {
	out := make(map[string][]string, len(h))
	for k, vals := range h {
		if IsSensitiveHeader(k) {
			out[k] = []string{redactedValue}
			continue
		}
		cp := make([]string, len(vals))
		for i, v := range vals {
			cp[i] = r.String(v)
		}
		out[k] = cp
	}
	return out
}

// isSensitiveKey reports whether a JSON object key name is likely to hold
// secret or credential material.
func isSensitiveKey(key string) bool {
	lower := strings.ToLower(strings.TrimSpace(key))
	if nonSecretMetricKeys[lower] {
		return false
	}
	switch lower {
	case "password", "passwd", "secret", "secrets", "token", "access_token",
		"refresh_token", "id_token", "api_key", "apikey", "private_key",
		"client_secret", "authorization", "proxy_authorization", "proxy-authorization",
		"cookie", "set_cookie", "set-cookie", "credential", "credentials",
		"kubeconfig", "tls.key", "tls_key", "signing_key", "master_key",
		"bearer", "basic_auth", "connection_string", "dsn", "x-api-key", "x-auth-token":
		return true
	}
	for _, sub := range []string{
		"password", "passwd", "secret", "private_key", "api_key", "apikey",
		"credential", "authorization", "cookie", "access_token", "refresh_token",
		"auth_token", "bearer_token", "client_secret",
	} {
		if strings.Contains(lower, sub) {
			return true
		}
	}
	if strings.HasSuffix(lower, "_token") || strings.HasSuffix(lower, "-token") {
		return true
	}
	return false
}

// Value recursively redacts any JSON-compatible Go value (maps, slices,
// strings, structs marshaled via JSON round-trip when needed).
func (r *Redactor) Value(v any) any {
	switch x := v.(type) {
	case nil:
		return nil
	case string:
		return r.String(x)
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, val := range x {
			if isSensitiveKey(k) {
				if isNumericOrBool(val) && strings.Contains(strings.ToLower(k), "token") {
					out[k] = val
					continue
				}
				out[k] = redactedValue
				continue
			}
			// Special case: Kubernetes annotations like last-applied-configuration
			// can embed JSON with secret-like keys; parse and redact if JSON.
			if s, ok := val.(string); ok && strings.Contains(strings.ToLower(k), "last-applied-configuration") {
				var nested any
				if err := json.Unmarshal([]byte(s), &nested); err == nil {
					if b, err := json.Marshal(r.Value(nested)); err == nil {
						out[k] = string(b)
						continue
					}
				}
			}
			out[k] = r.Value(val)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, elem := range x {
			out[i] = r.Value(elem)
		}
		return out
	case map[string]string:
		out := make(map[string]string, len(x))
		for k, val := range x {
			if isSensitiveKey(k) || IsSensitiveHeader(k) {
				out[k] = redactedValue
			} else {
				out[k] = r.String(val)
			}
		}
		return out
	case []string:
		out := make([]string, len(x))
		for i, s := range x {
			out[i] = r.String(s)
		}
		return out
	case bool, int, int64, uint64, float64, json.Number:
		return x
	default:
		// Normalize arbitrary structs through JSON so every field is scrubbed.
		b, err := json.Marshal(x)
		if err != nil {
			return r.String(err.Error())
		}
		var normalized any
		if err := json.Unmarshal(b, &normalized); err != nil {
			return r.String(string(b))
		}
		return r.Value(normalized)
	}
}

func isNumericOrBool(v any) bool {
	switch v.(type) {
	case bool, int, int64, uint64, float64, json.Number:
		return true
	default:
		return false
	}
}
