package orgctx

import (
	"encoding/json"
	"net/url"
	"os"
	"strings"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

const RedactedPlaceholder = secret.Redacted

var exactSensitiveKeys = map[string]struct{}{
	"password":            {},
	"passwd":              {},
	"secret":              {},
	"token":               {},
	"api_key":             {},
	"apikey":              {},
	"access_token":        {},
	"refresh_token":       {},
	"id_token":            {},
	"client_secret":       {},
	"private_key":         {},
	"authorization":       {},
	"cookie":              {},
	"set-cookie":          {},
	"dsn":                 {},
	"database_url":        {},
	"org_context_db_url":  {},
	"x-org-context-proxy": {},
}

var sensitiveKeySubstrings = []string{
	"password",
	"passwd",
	"secret",
	"api_key",
	"apikey",
	"private_key",
	"authorization",
}

var nonSecretMetricKeys = map[string]struct{}{
	"token_count":       {},
	"input_tokens":      {},
	"output_tokens":     {},
	"total_tokens":      {},
	"prompt_tokens":     {},
	"completion_tokens": {},
	"max_tokens":        {},
	"cached_tokens":     {},
}

// SecretRedactor scrubs known literal secrets, secret patterns, and sensitive
// JSON keys from logs, errors, and MCP responses via the shared pkg/secret.Redactor.
type SecretRedactor struct {
	inner *secret.Redactor
}

// NewSecretRedactor builds a SecretRedactor from explicit secret strings.
func NewSecretRedactor(secrets ...string) *SecretRedactor {
	r := &SecretRedactor{inner: secret.NewRedactor()}
	r.AddSecrets(secrets...)
	return r
}

// NewSecretRedactorFromEnv collects known secret env vars and password fields
// from ORG_CONTEXT_DATABASE_URL.
func NewSecretRedactorFromEnv(env map[string]string, extra ...string) *SecretRedactor {
	var secrets []string
	secrets = append(secrets, extra...)
	directKeys := []string{
		"ORG_CONTEXT_FORGEJO_TOKEN",
		"ORG_CONTEXT_GIT_TOKEN",
		"ORG_CONTEXT_CONTROL_PLANE_TOKEN",
		"ORG_CONTEXT_SORTIE_CONTROL_TOKEN",
		"ORG_CONTEXT_OPERATOR_TOKEN",
		"ORG_CONTEXT_EGRESS_TOKEN",
		"ORG_CONTEXT_OPERATOR_PROXY_SECRET",
		"ORG_CONTEXT_WEBDAV_TOKEN",
		"ORG_CONTEXT_OTLP_TOKEN",
	}
	for _, k := range directKeys {
		if v := strings.TrimSpace(env[k]); v != "" {
			secrets = append(secrets, v)
		}
		if f := strings.TrimSpace(env[k+"_FILE"]); f != "" {
			// #nosec G304 -- explicitly configured secret file path
			if raw, err := os.ReadFile(f); err == nil {
				if v := strings.TrimSpace(string(raw)); v != "" {
					secrets = append(secrets, v)
				}
			}
		}
	}
	if dsn := strings.TrimSpace(env["ORG_CONTEXT_DATABASE_URL"]); dsn != "" {
		if parsed, err := url.Parse(dsn); err == nil && parsed.User != nil {
			if pw, ok := parsed.User.Password(); ok && pw != "" {
				secrets = append(secrets, pw)
			}
		}
	}
	return NewSecretRedactor(secrets...)
}

// AddSecrets registers additional literal secrets (length >= 4).
func (r *SecretRedactor) AddSecrets(secrets ...string) {
	if r == nil || len(secrets) == 0 {
		return
	}
	if r.inner == nil {
		r.inner = secret.NewRedactor()
	}
	filtered := make([]string, 0, len(secrets))
	for _, raw := range secrets {
		if s := strings.TrimSpace(raw); len(s) >= 4 {
			filtered = append(filtered, s)
		}
	}
	r.inner.Add(filtered...)
}

// AddSecretValues registers self-redacting Secret values with the redactor.
func (r *SecretRedactor) AddSecretValues(secrets ...secret.Secret) {
	if r == nil || len(secrets) == 0 {
		return
	}
	raw := make([]string, 0, len(secrets))
	for _, s := range secrets {
		if !s.IsEmpty() {
			raw = append(raw, s.Expose())
		}
	}
	r.AddSecrets(raw...)
}

// ScrubText redacts all known literal secrets and canonical secret patterns from text.
func (r *SecretRedactor) ScrubText(text string) string {
	if text == "" {
		return ""
	}
	if r == nil || r.inner == nil {
		return secret.Scrub(text)
	}
	return r.inner.Scrub(text)
}

// ScrubValue recursively redacts strings and sensitive keys in a JSON-compatible value.
func (r *SecretRedactor) ScrubValue(v any) any {
	switch val := v.(type) {
	case string:
		return r.ScrubText(val)
	case []any:
		out := make([]any, len(val))
		for i, item := range val {
			out[i] = r.ScrubValue(item)
		}
		return out
	case []string:
		out := make([]string, len(val))
		for i, item := range val {
			out[i] = r.ScrubText(item)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(val))
		for k, item := range val {
			if isSensitiveKey(k, item) {
				out[k] = RedactedPlaceholder
			} else {
				out[k] = r.ScrubValue(item)
			}
		}
		return out
	default:
		return v
	}
}

func isSensitiveKey(key string, val any) bool {
	low := strings.ToLower(strings.TrimSpace(key))
	if _, ok := nonSecretMetricKeys[low]; ok {
		return false
	}
	if _, ok := exactSensitiveKeys[low]; ok {
		return true
	}
	for _, sub := range sensitiveKeySubstrings {
		if strings.Contains(low, sub) {
			return true
		}
	}
	if strings.HasSuffix(low, "_token") || strings.HasSuffix(low, "-token") {
		switch val.(type) {
		case int, int64, float64, json.Number:
			return false
		default:
			return true
		}
	}
	return false
}

// FormatBoundedJSON redacts payload and marshals it to compact JSON bounded by
// maxBytes (minimum 128 bytes), trimming text or array fields cleanly if needed.
func (r *SecretRedactor) FormatBoundedJSON(payload any, maxBytes int) string {
	if maxBytes < 128 {
		maxBytes = 128
	}
	// Round-trip through JSON so structs normalize to map[string]any for uniform scrubbing/trimming.
	rawBytes, err := json.Marshal(payload)
	if err != nil {
		return `{"error":"marshal failure"}`
	}
	var generic any
	if err := json.Unmarshal(rawBytes, &generic); err != nil {
		return `{"error":"unmarshal failure"}`
	}
	scrubbed := r.ScrubValue(generic)
	encoded, err := json.Marshal(scrubbed)
	if err != nil {
		return `{"error":"marshal failure"}`
	}
	if len(encoded) <= maxBytes {
		return string(encoded)
	}

	origLen := len(encoded)
	if m, ok := scrubbed.(map[string]any); ok {
		// 1. Try binary-searching array fields (hits, chunks, sources, items).
		for _, arrKey := range []string{"hits", "chunks", "sources", "items"} {
			arr, ok := m[arrKey].([]any)
			if !ok || len(arr) == 0 {
				continue
			}
			total := len(arr)
			lo, hi := 0, total
			var best []byte
			for lo <= hi {
				mid := (lo + hi) / 2
				cand := CloneMap(m)
				cand[arrKey] = arr[:mid]
				cand["truncated"] = true
				cand["original_bytes"] = origLen
				cand["max_bytes"] = maxBytes
				cand["returned"] = mid
				if _, hasTotal := cand["total"]; !hasTotal {
					cand["total"] = total
				}
				b, merr := json.Marshal(cand)
				if merr == nil && len(b) <= maxBytes {
					best = b
					lo = mid + 1
				} else {
					hi = mid - 1
				}
			}
			if best != nil {
				return string(best)
			}
		}

		// 2. Try trimming long string fields (content, excerpt, body, output).
		for _, strKey := range []string{"content", "excerpt", "body", "output"} {
			s, ok := m[strKey].(string)
			if !ok || len(s) == 0 {
				continue
			}
			lo, hi := 0, len(s)
			var best []byte
			for lo <= hi {
				mid := (lo + hi) / 2
				cand := CloneMap(m)
				cand[strKey] = truncateUTF8(s, mid)
				cand["truncated"] = true
				cand["original_bytes"] = origLen
				cand["max_bytes"] = maxBytes
				b, merr := json.Marshal(cand)
				if merr == nil && len(b) <= maxBytes {
					best = b
					lo = mid + 1
				} else {
					hi = mid - 1
				}
			}
			if best != nil {
				return string(best)
			}
		}
	}

	// 3. Fallback preview envelope.
	previewBudget := max(maxBytes-96, 0)
	env := map[string]any{
		"truncated":      true,
		"original_bytes": origLen,
		"max_bytes":      maxBytes,
		"preview":        truncateUTF8(string(encoded), previewBudget),
	}
	out, _ := json.Marshal(env)
	if len(out) > maxBytes {
		env["preview"] = ""
		out, _ = json.Marshal(env)
	}
	return string(out)
}

func truncateUTF8(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	b := []byte(s[:maxBytes])
	for len(b) > 0 && (b[len(b)-1]&0xc0) == 0x80 {
		b = b[:len(b)-1]
	}
	if len(b) > 0 && (b[len(b)-1]&0x80) != 0 {
		// Trim potentially incomplete leading UTF-8 byte.
		b = b[:len(b)-1]
	}
	return string(b)
}
