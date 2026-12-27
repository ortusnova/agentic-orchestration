package secret

import (
	"fmt"
	"log/slog"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"sync"
	"unicode"
)

const (
	// DefaultMinLiteralLen is the shortest literal accepted by Redactor.Add.
	DefaultMinLiteralLen = 3

	// DefaultMinEnvLen is the shortest value accepted by Redactor.AddSource and
	// Redactor.AddEnviron so short non-sensitive values do not mask ordinary text.
	DefaultMinEnvLen = 8
)

var secretEnvSuffixes = []string{
	"KEY", "APIKEY", "TOKEN", "SECRET", "PASSWORD", "PASSWD", "PASS", "PAT",
	"CREDENTIAL", "CREDENTIALS", "AUTH", "AUTHORIZATION", "COOKIE", "COOKIE2",
}

type patternRule struct {
	re *regexp.Regexp
	// replace transforms a match; returns replacement string and true if a
	// redaction actually occurred (false when the match is already redacted).
	replace func(match string) (string, bool)
}

var canonicalPatterns = []patternRule{
	{
		re: regexp.MustCompile(`(?s)-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?-----END [A-Z0-9 ]*PRIVATE KEY-----`),
		replace: func(_ string) (string, bool) {
			return Redacted, true
		},
	},
	{
		re: regexp.MustCompile(`(://)[^:@/\s]+:[^@/\s]+@`),
		replace: func(match string) (string, bool) {
			if match == "://"+Redacted+"@" {
				return match, false
			}
			return "://" + Redacted + "@", true
		},
	},
	{
		re: regexp.MustCompile(`(?i)\b(Bearer|Basic)(\s+)(\[REDACTED\]|[^\s"',;}\]]+)`),
		replace: func(match string) (string, bool) {
			idx := strings.IndexFunc(match, unicode.IsSpace)
			if idx < 0 {
				return match, false
			}
			scheme := match[:idx]
			rest := match[idx:]
			trimmed := strings.TrimLeftFunc(rest, unicode.IsSpace)
			sep := rest[:len(rest)-len(trimmed)]
			if trimmed == "" || strings.EqualFold(trimmed, Redacted) {
				return match, false
			}
			return scheme + sep + Redacted, true
		},
	},
	{
		re: regexp.MustCompile(`\b(?:gh[pousr]_[A-Za-z0-9_]{8,}|github_pat_[A-Za-z0-9_]{8,})\b`),
		replace: func(_ string) (string, bool) {
			return Redacted, true
		},
	},
	{
		re: regexp.MustCompile(`\b(?:sk-(?:ant-|proj-)?[A-Za-z0-9_-]{16,}|AIza[0-9A-Za-z_-]{20,}|AKIA[0-9A-Z]{16}|ya29\.[A-Za-z0-9._-]+|glpat-[A-Za-z0-9_-]{16,}|hf_[A-Za-z0-9]{16,}|gsk_[A-Za-z0-9]{16,}|xox[baprs]-[0-9A-Za-z-]{8,})\b`),
		replace: func(_ string) (string, bool) {
			return Redacted, true
		},
	},
	{
		re: regexp.MustCompile(`\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\b`),
		replace: func(_ string) (string, bool) {
			return Redacted, true
		},
	},
	{
		re: regexp.MustCompile(`(?i)\b(Token)(\s+)(\[REDACTED\]|[A-Za-z0-9._~+/=-]{6,})`),
		replace: func(match string) (string, bool) {
			idx := strings.IndexFunc(match, unicode.IsSpace)
			if idx < 0 {
				return match, false
			}
			scheme := match[:idx]
			rest := match[idx:]
			trimmed := strings.TrimLeftFunc(rest, unicode.IsSpace)
			sep := rest[:len(rest)-len(trimmed)]
			if trimmed == "" || strings.EqualFold(trimmed, Redacted) {
				return match, false
			}
			return scheme + sep + Redacted, true
		},
	},
	{
		re: regexp.MustCompile(`(?i)(\b(?:x-api-key|api[_-]?key|access[_-]?token|refresh[_-]?token|id[_-]?token|sandbox[_-]?token|client[_-]?secret|viewer[_-]?token|hatchet[_-]?token|operator[_-]?token|auth[_-]?token|session[_-]?token|private[_-]?key|authorization|dsn|password|passwd|secret|token)["']?\s*[:=]\s*["']?)(\[REDACTED\]|[^\s"',;}\]]{4,})`),
		replace: func(match string) (string, bool) {
			// Split at the first separator ('=' or ':') followed by optional whitespace and at most one opening quote.
			sepIdx := strings.IndexAny(match, ":=")
			if sepIdx < 0 {
				return match, false
			}
			key := strings.ToLower(strings.Trim(strings.TrimSpace(match[:sepIdx]), `"'`))
			rest := match[sepIdx+1:]
			trimmed := strings.TrimLeftFunc(rest, unicode.IsSpace)
			valStart := len(match) - len(trimmed)
			if valStart < len(match) && (match[valStart] == '"' || match[valStart] == '\'') {
				valStart++
			}
			val := match[valStart:]
			if val == "" || strings.EqualFold(val, Redacted) {
				return match, false
			}
			if key == "authorization" && (strings.EqualFold(val, "bearer") || strings.EqualFold(val, "basic") || strings.EqualFold(val, "token")) {
				return match, false
			}
			return match[:valStart] + Redacted, true
		},
	},
}

// Redactor scrubs registered literal secrets and canonical credential patterns
// (PEM private keys, URL userinfo, Bearer/Basic tokens, GitHub/API/AWS keys,
// JWTs, and key=value secret assignments) from strings and log attributes.
//
// Redactor is safe for concurrent use by multiple goroutines.
type Redactor struct {
	mu       sync.RWMutex
	literals []string
	warned   map[string]bool
	warnLog  *slog.Logger
}

// NewRedactor constructs a Redactor optionally seeded with exact literal secret
// strings.
func NewRedactor(literals ...string) *Redactor {
	r := &Redactor{}
	r.Add(literals...)
	return r
}

// SetWarnLogger configures the logger used by AddSource/AddEnviron when a
// non-blank secret is shorter than DefaultMinEnvLen. When nil, slog.Default()
// is used.
func (r *Redactor) SetWarnLogger(log *slog.Logger) {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.warnLog = log
	r.mu.Unlock()
}

// Add registers explicit literal secrets to scrub. Empty values, values shorter
// than DefaultMinLiteralLen, and substrings of Redacted are ignored.
func (r *Redactor) Add(literals ...string) {
	if r == nil || len(literals) == 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.addLocked(literals, DefaultMinLiteralLen)
}

// AddSecret registers one or more Secret values with the redactor.
func (r *Redactor) AddSecret(secrets ...Secret) {
	if r == nil || len(secrets) == 0 {
		return
	}
	raw := make([]string, 0, len(secrets))
	for _, s := range secrets {
		if !s.IsEmpty() {
			raw = append(raw, s.Expose())
		}
	}
	r.Add(raw...)
}

// AddSource registers a named secret value (such as an environment variable or
// header file). Each line is registered, and any space-delimited suffix (such
// as the token inside "Bearer <token>") is registered independently. Values
// shorter than DefaultMinEnvLen are left unmasked and trigger a single warning
// per source name.
func (r *Redactor) AddSource(source, value string) {
	if r == nil {
		return
	}
	var pieces []string
	for line := range strings.SplitSeq(value, "\n") {
		line = strings.TrimSuffix(line, "\r")
		pieces = append(pieces, line)
		if _, rest, ok := strings.Cut(line, " "); ok {
			if rest = strings.TrimLeft(rest, " "); rest != "" {
				pieces = append(pieces, rest)
			}
		}
	}
	hasContent := strings.IndexFunc(value, func(ru rune) bool { return !unicode.IsSpace(ru) }) >= 0
	r.registerSource(source, pieces, hasContent)
}

// AddEnviron registers values from NAME=value entries whose names indicate a
// credential (per IsSecretEnvName) as well as any URL userinfo credentials
// found in other entries.
func (r *Redactor) AddEnviron(environ []string) {
	if r == nil {
		return
	}
	for _, entry := range environ {
		name, value, ok := strings.Cut(entry, "=")
		if !ok {
			continue
		}
		if IsSecretEnvName(name) {
			r.AddSource(name, value)
			continue
		}
		if userinfo := URLUserinfo(value); userinfo != "" {
			pieces := []string{userinfo}
			if _, password, ok := strings.Cut(userinfo, ":"); ok {
				pieces = append(pieces, password)
			}
			r.registerSource(name, pieces, true)
		}
	}
}

func (r *Redactor) registerSource(source string, pieces []string, hasContent bool) {
	r.mu.Lock()
	kept := r.addLocked(pieces, DefaultMinEnvLen)
	warn := false
	var log *slog.Logger
	if !kept && hasContent {
		if r.warned == nil {
			r.warned = make(map[string]bool)
		}
		if !r.warned[source] {
			r.warned[source] = true
			warn = true
			log = r.warnLog
		}
	}
	r.mu.Unlock()
	if warn {
		if log == nil {
			log = slog.Default()
		}
		log.Warn("secret value too short to mask", slog.String("name", source), slog.Int("min_bytes", DefaultMinEnvLen))
	}
}

func (r *Redactor) addLocked(candidates []string, minLen int) bool {
	kept := false
	added := false
	for _, raw := range candidates {
		if len(raw) < minLen || strings.Contains(Redacted, raw) {
			continue
		}
		kept = true
		if !slices.Contains(r.literals, raw) {
			r.literals = append(r.literals, raw)
			added = true
		}
		if trimmed := strings.TrimSpace(raw); trimmed != raw && len(trimmed) >= minLen && !strings.Contains(Redacted, trimmed) {
			if !slices.Contains(r.literals, trimmed) {
				r.literals = append(r.literals, trimmed)
				added = true
			}
		}
	}
	if added {
		slices.SortFunc(r.literals, func(a, b string) int {
			if len(a) != len(b) {
				return len(b) - len(a)
			}
			return strings.Compare(a, b)
		})
	}
	return kept
}

func (r *Redactor) snapshotLiterals() []string {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.literals) == 0 {
		return nil
	}
	return slices.Clone(r.literals)
}

// Scrub replaces all registered literal secrets and canonical credential
// patterns in s with Redacted.
func (r *Redactor) Scrub(s string) string {
	out, _ := r.ScrubWithCount(s)
	return out
}

// ScrubWithCount behaves like Scrub and also returns the total number of
// redacted occurrences.
func (r *Redactor) ScrubWithCount(s string) (string, int) {
	if s == "" {
		return "", 0
	}
	total := 0
	out := s

	if lits := r.snapshotLiterals(); len(lits) > 0 {
		spans := matchSpans(out, lits)
		if len(spans) > 0 {
			out = replaceSpans(out, spans)
			total += len(spans)
		}
	}

	out, regexCount := scrubPatterns(out)
	total += regexCount
	return out, total
}

// ScrubTruncated scrubs s when s was truncated from a longer stream. In
// addition to replacing full matches and canonical patterns, it drops the
// longest trailing suffix of s that is a proper prefix of any registered
// literal secret so a partial secret cut at the boundary cannot leak.
func (r *Redactor) ScrubTruncated(s string) string {
	if s == "" {
		return ""
	}
	lits := r.snapshotLiterals()
	out := s
	if len(lits) > 0 {
		cut := 0
		for _, v := range lits {
			for n := min(len(v)-1, len(out)); n > cut; n-- {
				if strings.HasSuffix(out, v[:n]) {
					cut = n
					break
				}
			}
		}
		end := len(out) - cut
		var kept []span
		for _, sp := range matchSpans(out, lits) {
			if sp.start >= end {
				break
			}
			kept = append(kept, sp)
			end = max(end, sp.end)
		}
		out = replaceSpans(out[:end], kept)
	}
	out, _ = scrubPatterns(out)
	return out
}

// ScrubError returns the scrubbed error message, or "" when err is nil.
func (r *Redactor) ScrubError(err error) string {
	if err == nil {
		return ""
	}
	return r.Scrub(err.Error())
}

// ReplaceAttr is a slog.HandlerOptions.ReplaceAttr function that scrubs all
// registered secrets and canonical credential patterns from log attributes.
func (r *Redactor) ReplaceAttr(_ []string, a slog.Attr) slog.Attr {
	switch a.Key {
	case slog.TimeKey, slog.LevelKey, slog.SourceKey:
		return a
	}
	v := a.Value.Resolve()
	var text string
	switch v.Kind() {
	case slog.KindString:
		text = v.String()
	case slog.KindAny:
		switch x := v.Any().(type) {
		case error:
			text = x.Error()
		case fmt.Stringer:
			text = x.String()
		default:
			text = fmt.Sprint(x)
		}
	default:
		return a
	}
	if scrubbed := r.Scrub(text); scrubbed != text {
		return slog.String(a.Key, scrubbed)
	}
	return a
}

// Scrub performs stateless redaction of canonical credential patterns plus any
// optional one-off literal secrets.
func Scrub(s string, literals ...string) string {
	if s == "" {
		return ""
	}
	if len(literals) == 0 {
		out, _ := scrubPatterns(s)
		return out
	}
	return NewRedactor(literals...).Scrub(s)
}

// IsSecretEnvName reports whether an environment variable name denotes a
// credential based on its final "_"/"-" separated segment or _CONNECTION_STRING
// suffix.
func IsSecretEnvName(name string) bool {
	upper := strings.ToUpper(name)
	if strings.HasSuffix(strings.ReplaceAll(upper, "-", "_"), "_CONNECTION_STRING") {
		return true
	}
	parts := strings.FieldsFunc(upper, func(r rune) bool { return r == '_' || r == '-' })
	return len(parts) > 0 && slices.Contains(secretEnvSuffixes, parts[len(parts)-1])
}

// URLUserinfo returns the raw "user:password" userinfo portion of raw if it is
// a URL containing userinfo, or "" otherwise.
func URLUserinfo(raw string) string {
	_, rest, ok := strings.Cut(raw, "://")
	if !ok {
		return ""
	}
	authority := rest
	if i := strings.IndexAny(rest, "/?#"); i >= 0 {
		authority = rest[:i]
	}
	at := strings.LastIndex(authority, "@")
	if at <= 0 {
		return ""
	}
	return authority[:at]
}

// RedactURL returns raw with any URL userinfo password redacted (and falls back
// to canonical pattern scrubbing if raw cannot be parsed as a URL).
func RedactURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return Scrub(raw)
	}
	return u.Redacted()
}

type span struct{ start, end int }

func matchSpans(s string, vals []string) []span {
	var found []span
	for _, v := range vals {
		if v == "" || len(v) > len(s) {
			continue
		}
		for from := 0; from <= len(s)-len(v); {
			i := strings.Index(s[from:], v)
			if i < 0 {
				break
			}
			found = append(found, span{from + i, from + i + len(v)})
			from += i + 1
		}
	}
	if len(found) == 0 {
		return nil
	}
	slices.SortFunc(found, func(a, b span) int {
		if a.start != b.start {
			return a.start - b.start
		}
		return a.end - b.end
	})
	var merged []span
	for _, sp := range found {
		if n := len(merged); n > 0 && sp.start <= merged[n-1].end {
			merged[n-1].end = max(merged[n-1].end, sp.end)
			continue
		}
		merged = append(merged, sp)
	}
	return merged
}

func replaceSpans(s string, spans []span) string {
	if len(spans) == 0 {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	last := 0
	for _, sp := range spans {
		b.WriteString(s[last:sp.start])
		b.WriteString(Redacted)
		last = sp.end
	}
	b.WriteString(s[last:])
	return b.String()
}

func scrubPatterns(s string) (string, int) {
	out := s
	total := 0
	for _, rule := range canonicalPatterns {
		out = rule.re.ReplaceAllStringFunc(out, func(m string) string {
			repl, changed := rule.replace(m)
			if changed {
				total++
			}
			return repl
		})
	}
	return out, total
}
