package support

import (
	"crypto/sha256"
	"encoding/hex"
	"regexp"
	"slices"
	"strings"
	"unicode"
)

// RedactionReport summarizes PII and credential tokens stripped from logs,
// telemetry attributes, and diagnostic workspace artifacts without storing the
// redacted values.
type RedactionReport struct {
	TotalCount   int            `json:"total_count"`
	CountsByKind map[string]int `json:"counts_by_kind,omitempty"`
}

// Kinds returns the sorted list of PII/secret kinds detected and redacted.
func (r RedactionReport) Kinds() []string {
	if len(r.CountsByKind) == 0 {
		return nil
	}
	out := make([]string, 0, len(r.CountsByKind))
	for k, n := range r.CountsByKind {
		if n > 0 {
			out = append(out, k)
		}
	}
	slices.Sort(out)
	return out
}

func (r *RedactionReport) add(kind string, count int) {
	if count <= 0 {
		return
	}
	if r.CountsByKind == nil {
		r.CountsByKind = make(map[string]int)
	}
	r.CountsByKind[kind] += count
	r.TotalCount += count
}

func (r *RedactionReport) merge(other RedactionReport) {
	for k, n := range other.CountsByKind {
		r.add(k, n)
	}
}

var (
	piiBearerRE   = regexp.MustCompile(`(?i)\b(bearer|basic)\s+[A-Za-z0-9._+/=-]{8,}`)
	piiURLCredRE  = regexp.MustCompile(`(://)[^:@/\s]+:[^@/\s]+@`)
	piiAPIKeyRE   = regexp.MustCompile(`\b(?:sk-[A-Za-z0-9_-]{16,}|gh[pousr]_[A-Za-z0-9_]{12,}|github_pat_[A-Za-z0-9_]{16,}|AKIA[0-9A-Z]{16})\b`)
	piiEmailRE    = regexp.MustCompile(`(?i)\b[a-z0-9._%+\-]+@[a-z0-9.\-]+\.[a-z]{2,}\b`)
	piiSSNRE      = regexp.MustCompile(`\b\d{3}-\d{2}-\d{4}\b`)
	piiCardCandRE = regexp.MustCompile(`\b(?:\d[ -]?){13,19}\b`)
	piiPhoneRE    = regexp.MustCompile(`(?:\+\d{1,3}[\s.-]?)?(?:\(\d{3}\)|\b\d{3})[\s.-]\d{3}[\s.-]\d{4}\b`)
)

// RedactPII scrubs common customer PII (emails, SSNs, Luhn-valid payment card
// numbers, phone numbers) and credentials (bearer/basic tokens, API keys, URL
// userinfo) from text intended for logs, telemetry, or diagnostics.
func RedactPII(input string) (string, RedactionReport) {
	var rep RedactionReport
	if input == "" {
		return "", rep
	}

	s := strings.ToValidUTF8(input, "\uFFFD")

	// 1. Credentials / secrets first so URL userinfo doesn't look like emails.
	s = piiURLCredRE.ReplaceAllStringFunc(s, func(_ string) string {
		rep.add("secret", 1)
		return "://[redacted:secret]@"
	})
	s = piiBearerRE.ReplaceAllStringFunc(s, func(m string) string {
		rep.add("secret", 1)
		scheme := m
		if idx := strings.IndexFunc(m, unicode.IsSpace); idx >= 0 {
			scheme = m[:idx]
		}
		return scheme + " [redacted:secret]"
	})
	s = piiAPIKeyRE.ReplaceAllStringFunc(s, func(_ string) string {
		rep.add("secret", 1)
		return "[redacted:secret]"
	})

	// 2. Email addresses.
	s = piiEmailRE.ReplaceAllStringFunc(s, func(_ string) string {
		rep.add("email", 1)
		return "[redacted:email]"
	})

	// 3. Social Security Numbers.
	s = piiSSNRE.ReplaceAllStringFunc(s, func(_ string) string {
		rep.add("ssn", 1)
		return "[redacted:ssn]"
	})

	// 4. Payment card numbers (Luhn-verified 13-19 digit PANs).
	s = piiCardCandRE.ReplaceAllStringFunc(s, func(m string) string {
		if !isLuhnCardNumber(m) {
			return m
		}
		rep.add("card", 1)
		return "[redacted:card]"
	})

	// 5. Phone numbers.
	s = piiPhoneRE.ReplaceAllStringFunc(s, func(_ string) string {
		rep.add("phone", 1)
		return "[redacted:phone]"
	})

	// 6. Strip non-printable control characters.
	s = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) && r != '\n' && r != '\t' {
			return ' '
		}
		return r
	}, s)

	return s, rep
}

// RedactTicket produces a deep copy of ticket with all customer PII and secret
// tokens redacted so it is safe to log or persist to diagnostic artifacts.
func RedactTicket(ticket Ticket) (Ticket, RedactionReport) {
	out := ticket.Normalize()
	var rep RedactionReport

	if strings.TrimSpace(out.CustomerName) != "" {
		out.CustomerName = "[redacted:name]"
		rep.add("name", 1)
	}
	if strings.TrimSpace(out.CustomerEmail) != "" {
		out.CustomerEmail = "[redacted:email]"
		rep.add("email", 1)
	}
	if strings.TrimSpace(out.CustomerPhone) != "" {
		out.CustomerPhone = "[redacted:phone]"
		rep.add("phone", 1)
	}

	var subRep RedactionReport
	if out.CustomerID != "" {
		out.CustomerID, subRep = RedactPII(out.CustomerID)
		rep.merge(subRep)
	}
	if out.ExternalRef != "" {
		out.ExternalRef, subRep = RedactPII(out.ExternalRef)
		rep.merge(subRep)
	}

	out.Subject, subRep = RedactPII(out.Subject)
	rep.merge(subRep)

	out.Body, subRep = RedactPII(out.Body)
	rep.merge(subRep)

	if len(out.Messages) > 0 {
		msgs := make([]ThreadMessage, len(out.Messages))
		for i, m := range out.Messages {
			m.Body, subRep = RedactPII(m.Body)
			rep.merge(subRep)
			if m.AuthorRef != "" {
				m.AuthorRef, subRep = RedactPII(m.AuthorRef)
				rep.merge(subRep)
			}
			msgs[i] = m
		}
		out.Messages = msgs
	}

	if len(out.Metadata) > 0 {
		cleanMeta := make(map[string]string, len(out.Metadata))
		for k, v := range out.Metadata {
			redactedVal, mRep := RedactPII(v)
			rep.merge(mRep)
			cleanMeta[k] = redactedVal
		}
		out.Metadata = cleanMeta
	}

	return out, rep
}

// HashCustomerRef returns a deterministic, non-reversible opaque reference for
// customer correlation in logs and telemetry without exposing raw PII.
func HashCustomerRef(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(s))
	return "cust-" + hex.EncodeToString(sum[:6])
}

func isLuhnCardNumber(candidate string) bool {
	var digits [19]int
	n := 0
	for i := range len(candidate) {
		c := candidate[i]
		if c >= '0' && c <= '9' {
			if n >= len(digits) {
				return false
			}
			digits[n] = int(c - '0')
			n++
		} else if c != ' ' && c != '-' {
			return false
		}
	}
	if n < 13 || n > 19 {
		return false
	}
	sum := 0
	double := false
	for i := n - 1; i >= 0; i-- {
		d := digits[i]
		if double {
			d *= 2
			if d > 9 {
				d -= 9
			}
		}
		sum += d
		double = !double
	}
	return sum%10 == 0
}
