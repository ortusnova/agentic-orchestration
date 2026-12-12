package acpgateway

import (
	"encoding/base64"
	"net/http"
	"regexp"
	"strings"
	"unicode/utf8"
)

const (
	// DefaultMaxHandoffPromptBytes bounds compact transcript handoff prompts
	// accepted from acp-broker when switching or falling back across adapters.
	DefaultMaxHandoffPromptBytes = 32 << 10
)

var (
	handoffBearerRe = regexp.MustCompile(`(?i)\b(bearer|basic)\s+[^\s"',;]+`)
	handoffKVAuthRe = regexp.MustCompile(`(?i)\b(authorization|x-api-key|api[_-]?key|access[_-]?token|refresh[_-]?token|id[_-]?token|sandbox[_-]?token|client_secret|password)\s*([:=])\s*("[^"]*"|'[^']*'|[^\s,;]+)`)
	handoffTokenRe  = regexp.MustCompile(`\b(ya29\.[A-Za-z0-9._-]+|AIza[A-Za-z0-9_-]{20,}|sk-[A-Za-z0-9_-]{16,}|gh[ps]_[A-Za-z0-9]{20,})\b`)
)

func redactHandoffSecrets(s string) string {
	s = handoffBearerRe.ReplaceAllString(s, "$1 [REDACTED]")
	s = handoffKVAuthRe.ReplaceAllString(s, "$1$2[REDACTED]")
	s = handoffTokenRe.ReplaceAllString(s, "[REDACTED]")
	return s
}

// CompactHandoffPrompt trims, redacts any secret-shaped tokens while
// preserving Markdown structure/newlines, and bounds a transcript handoff
// prompt from acp-broker so switching between acp-sub and pi-http against the
// same live sandbox stays compact and safe.
func CompactHandoffPrompt(raw string, maxBytes int) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	redacted := redactHandoffSecrets(trimmed)
	if maxBytes <= 0 {
		maxBytes = DefaultMaxHandoffPromptBytes
	}
	if len(redacted) <= maxBytes {
		return redacted
	}
	const marker = "\n...[handoff truncated]...\n"
	if maxBytes <= len(marker)+16 {
		return truncateUTF8(redacted, maxBytes)
	}
	// Preserve both the header/prior decisions prefix and the most recent tail.
	keepHead := (maxBytes - len(marker)) / 2
	keepTail := maxBytes - len(marker) - keepHead
	head := truncateUTF8(redacted, keepHead)
	tail := truncateTailUTF8(redacted, keepTail)
	return head + marker + tail
}

func truncateUTF8(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	i := maxBytes
	for i > 0 && !utf8.RuneStart(s[i]) {
		i--
	}
	return s[:i]
}

func truncateTailUTF8(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	i := len(s) - maxBytes
	for i < len(s) && !utf8.RuneStart(s[i]) {
		i++
	}
	return s[i:]
}

func parseHandoffPromptFromRequest(r *http.Request) (string, error) {
	if b64 := strings.TrimSpace(r.Header.Get(HeaderHandoffPromptB64)); b64 != "" {
		dec, err := base64.StdEncoding.DecodeString(b64)
		if err != nil {
			return "", err
		}
		return CompactHandoffPrompt(string(dec), DefaultMaxHandoffPromptBytes), nil
	}
	if raw := strings.TrimSpace(r.Header.Get(HeaderHandoffPrompt)); raw != "" {
		return CompactHandoffPrompt(raw, DefaultMaxHandoffPromptBytes), nil
	}
	return "", nil
}

func parseKeepSandboxFromRequest(r *http.Request) bool {
	for _, raw := range []string{
		strings.TrimSpace(r.Header.Get(HeaderKeepSandbox)),
		strings.TrimSpace(r.URL.Query().Get("keep_sandbox")),
	} {
		if strings.EqualFold(raw, "true") || raw == "1" {
			return true
		}
	}
	return false
}
