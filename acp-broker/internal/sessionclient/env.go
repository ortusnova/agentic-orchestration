package sessionclient

import "strings"

// Neutral session environment variables passed to acp-broker by worker-daemon
// and ao-control. Legacy SORTIE_* names remain accepted as fallbacks during
// migration until Step C4/D1 retires them.
const (
	EnvControlURL     = "AO_CONTROL_URL"
	EnvSessionID      = "AO_SESSION_ID"
	EnvWorkstreamID   = "AO_WORKSTREAM_ID"
	EnvSessionPurpose = "AO_SESSION_PURPOSE"
	EnvSessionToken   = "AO_SESSION_TOKEN" //nolint:gosec // a variable name, not a credential
	EnvControlToken   = "AO_CONTROL_TOKEN" //nolint:gosec // a variable name, not a credential
	EnvRule           = "AO_RULE"
	EnvChainID        = "AO_CHAIN_ID"
	EnvAttempt        = "AO_ATTEMPT"
	EnvDispatchID     = "AO_DISPATCH_ID"

	// Neutral SESSION_* aliases accepted as secondary fallbacks.
	EnvSessionAPIURLAlias    = "SESSION_API_URL"
	EnvSessionIDAlias        = "SESSION_ID"
	EnvWorkstreamIDAlias     = "SESSION_WORKSTREAM_ID"
	EnvSessionPurposeAlias   = "SESSION_PURPOSE"
	EnvSessionTokenAlias     = "SESSION_TOKEN" //nolint:gosec // a variable name, not a credential
	EnvRuleAlias             = "SESSION_RULE"
	EnvChainIDAlias          = "SESSION_CHAIN_ID"
	EnvAttemptAlias          = "SESSION_ATTEMPT"
	EnvDispatchIDAlias       = "SESSION_DISPATCH_ID"
	EnvLegacyAPIURL          = "SORTIE_API_URL"
	EnvLegacyIssueIdentifier = "SORTIE_ISSUE_IDENTIFIER"
	EnvLegacySessionPurpose  = "SORTIE_SESSION_PURPOSE"
	EnvLegacySessionToken    = "SORTIE_SESSION_TOKEN" //nolint:gosec // a variable name, not a credential
	EnvLegacyRule            = "SORTIE_RULE"
	EnvLegacyChainID         = "SORTIE_CHAIN_ID"
	EnvLegacyAttempt         = "SORTIE_ATTEMPT"
	EnvLegacyDispatchID      = "SORTIE_DISPATCH_ID"
)

// Values of EnvSessionPurpose.
const (
	PurposeWork            = "work"
	PurposeInteractive     = "interactive"
	PurposeCredentialCheck = "credential-check" //nolint:gosec // a purpose label, not a credential
)

// Session is what the broker learns about its supervised session from the
// environment.
type Session struct {
	APIURL       string
	SessionID    string
	Identifier   string
	WorkstreamID string
	Purpose      string
	Token        string
	Rule         string
	ChainID      string
	Attempt      string
	DispatchID   string
}

// SessionFromEnv reads the session environment through getenv, preferring
// neutral AO_* variables, then SESSION_* aliases, then legacy SORTIE_* names.
func SessionFromEnv(getenv func(string) string) Session {
	id := firstTrimmed(getenv, EnvSessionID, EnvSessionIDAlias, EnvLegacyIssueIdentifier)
	token := firstTrimmed(getenv, EnvSessionToken, EnvControlToken, EnvSessionTokenAlias, EnvLegacySessionToken)
	return Session{
		APIURL:       firstTrimmed(getenv, EnvControlURL, EnvSessionAPIURLAlias, EnvLegacyAPIURL),
		SessionID:    id,
		Identifier:   id,
		WorkstreamID: firstTrimmed(getenv, EnvWorkstreamID, EnvWorkstreamIDAlias),
		Purpose:      firstTrimmed(getenv, EnvSessionPurpose, EnvSessionPurposeAlias, EnvLegacySessionPurpose),
		Token:        token,
		Rule:         firstRaw(getenv, EnvRule, EnvRuleAlias, EnvLegacyRule),
		ChainID:      firstRaw(getenv, EnvChainID, EnvChainIDAlias, EnvLegacyChainID),
		Attempt:      firstRaw(getenv, EnvAttempt, EnvAttemptAlias, EnvLegacyAttempt),
		DispatchID:   firstTrimmed(getenv, EnvDispatchID, EnvDispatchIDAlias, EnvLegacyDispatchID),
	}
}

func firstTrimmed(getenv func(string) string, keys ...string) string {
	for _, k := range keys {
		if v := strings.TrimSpace(getenv(k)); v != "" {
			return v
		}
	}
	return ""
}

func firstRaw(getenv func(string) string, keys ...string) string {
	for _, k := range keys {
		if v := getenv(k); v != "" {
			return v
		}
	}
	return ""
}

// CredentialCheck reports whether the broker was launched solely to verify
// the agent's credential without registering viewers or telemetry.
func (s Session) CredentialCheck() bool { return s.Purpose == PurposeCredentialCheck }

// Supervised reports whether the broker can report escalations and live viewer
// metadata to ao-control: it runs a work or interactive session and every
// required coordinate is present.
func (s Session) Supervised() bool {
	if s.APIURL == "" || s.SessionID == "" || s.Token == "" {
		return false
	}
	return s.Purpose == PurposeWork || s.Purpose == PurposeInteractive
}

// Config returns the client configuration for the session.
func (s Session) Config() Config {
	return Config{
		BaseURL:      s.APIURL,
		SessionID:    s.SessionID,
		WorkstreamID: s.WorkstreamID,
		Token:        s.Token,
	}
}

// strippedTokenVars lists control and session token environment variables that
// must never be inherited by child agent processes.
func isStrippedTokenVar(name string) bool {
	switch name {
	case EnvSessionToken, EnvControlToken, EnvSessionTokenAlias, EnvLegacySessionToken:
		return true
	default:
		return false
	}
}

// AgentEnv returns environ with all control and session token variables
// stripped so the child agent process launched by acp-broker never inherits
// supervisor credentials. Every other entry is preserved as is.
func AgentEnv(environ []string) []string {
	out := make([]string, 0, len(environ))
	for _, entry := range environ {
		if name, _, _ := strings.Cut(entry, "="); isStrippedTokenVar(name) {
			continue
		}
		out = append(out, entry)
	}
	return out
}
