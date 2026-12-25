package orgctx

import (
	"encoding/json"
	"net/url"
	"os"
	"regexp"
	"sort"
	"strings"
)

const RedactedPlaceholder = "[REDACTED]"

var (
	rePEMBlock = regexp.MustCompile(`(?s)-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?-----END [A-Z0-9 ]*PRIVATE KEY-----`)
	reURLCreds = regexp.MustCompile(`([a-zA-Z][a-zA-Z0-9+.-]*://)([^/\s@:]+:[^/\s@]+)@`)
	reAuthHdr  = regexp.MustCompile(`(?i)\b(Bearer|Basic|Token)\s+([A-Za-z0-9._~+/=-]{6,})`)
	reGitHub   = regexp.MustCompile(`\b(?:gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,})\b`)
	reGitLab   = regexp.MustCompile(`\bglpat-[A-Za-z0-9_-]{16,}\b`)
	reSK       = regexp.MustCompile(`\bsk-(?:ant-|proj-)?[A-Za-z0-9_-]{16,}\b`)
	reHF       = regexp.MustCompile(`\bhf_[A-Za-z0-9]{16,}\b`)
	reGroq     = regexp.MustCompile(`\bgsk_[A-Za-z0-9]{16,}\b`)
	reGoogle   = regexp.MustCompile(`\bAIza[0-9A-Za-z_-]{20,}\b`)
	reSlack    = regexp.MustCompile(`\bxox[baprs]-[0-9A-Za-z-]{10,}\b`)
	reAWS      = regexp.MustCompile(`\bAKIA[0-9A-Z]{16}\b`)
	reJWT      = regexp.MustCompile(`\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\b`)
	reKVSecret = regexp.MustCompile(`(?i)\b(password|passwd|secret|token|api_key|access_token|refresh_token|client_secret|private_key|authorization|dsn)\b(\s*[:=]\s*)(?:"([^"\r\n]{4,})"|'([^'\r\n]{4,})'|([^\s,;'"}{]{4,}))`)
)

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
// JSON keys from logs, errors, and MCP responses.
type SecretRedactor struct {
	literals []string
}

// NewSecretRedactor builds a SecretRedactor from explicit secret strings.
func NewSecretRedactor(secrets ...string) *SecretRedactor {
	r := &SecretRedactor{}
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

// AddSecrets registers additional literal secrets (length >= 4), sorted longest-first.
func (r *SecretRedactor) AddSecrets(secrets ...string) {
	seen := make(map[string]struct{}, len(r.literals)+len(secrets))
	for _, s := range r.literals {
		seen[s] = struct{}{}
	}
	for _, raw := range secrets {
		s := strings.TrimSpace(raw)
		if len(s) < 4 {
			continue
		}
		if _, exists := seen[s]; !exists {
			seen[s] = struct{}{}
			r.literals = append(r.literals, s)
		}
	}
	sort.Slice(r.literals, func(i, j int) bool {
		if len(r.literals[i]) != len(r.literals[j]) {
			return len(r.literals[i]) > len(r.literals[j])
		}
		return r.literals[i] < r.literals[j]
	})
}

// ScrubText redacts all known literal secrets and secret patterns from text.
func (r *SecretRedactor) ScrubText(text string) string {
	if text == "" {
		return ""
	}
	out := text
	if r != nil {
		for _, lit := range r.literals {
			out = strings.ReplaceAll(out, lit, RedactedPlaceholder)
		}
	}
	out = rePEMBlock.ReplaceAllString(out, "[REDACTED_PRIVATE_KEY]")
	out = reURLCreds.ReplaceAllString(out, "${1}[REDACTED]@")
	out = reAuthHdr.ReplaceAllString(out, "${1} "+RedactedPlaceholder)
	out = reGitHub.ReplaceAllString(out, RedactedPlaceholder)
	out = reGitLab.ReplaceAllString(out, RedactedPlaceholder)
	out = reSK.ReplaceAllString(out, RedactedPlaceholder)
	out = reHF.ReplaceAllString(out, RedactedPlaceholder)
	out = reGroq.ReplaceAllString(out, RedactedPlaceholder)
	out = reGoogle.ReplaceAllString(out, RedactedPlaceholder)
	out = reSlack.ReplaceAllString(out, RedactedPlaceholder)
	out = reAWS.ReplaceAllString(out, RedactedPlaceholder)
	out = reJWT.ReplaceAllString(out, RedactedPlaceholder)
	out = reKVSecret.ReplaceAllString(out, "${1}${2}"+RedactedPlaceholder)
	return out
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
