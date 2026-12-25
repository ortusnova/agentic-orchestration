package sessionclient

import "strings"

// Neutral session environment variables passed to acp-broker by worker-daemon
// and ao-control.
//
// Two legacy SORTIE_* fallbacks (SORTIE_RULE and SORTIE_DISPATCH_ID) remain
// accepted until coordinated cross-component renames retire them in
// deploy/pack/agent-acp and worker-daemon/internal/daemon/sandbox_tunnel.go.
const (
	EnvControlURL          = "AO_CONTROL_URL"
	EnvSessionID           = "AO_SESSION_ID"
	EnvWorkstreamID        = "AO_WORKSTREAM_ID"
	EnvJobID               = "AO_JOB_ID"
	EnvDeployEnv           = "AO_DEPLOY_ENV"
	EnvTenantID            = "AO_TENANT_ID"
	EnvTraceParent         = "TRACEPARENT"
	EnvTraceParentAlias    = "AO_TRACEPARENT"
	EnvOTLPBearerToken     = "AO_OTLP_BEARER_TOKEN"      //nolint:gosec // a variable name, not a credential
	EnvOTLPBearerTokenFile = "AO_OTLP_BEARER_TOKEN_FILE" //nolint:gosec // a variable name, not a credential
	EnvSessionPurpose      = "AO_SESSION_PURPOSE"
	EnvSessionToken        = "AO_SESSION_TOKEN" //nolint:gosec // a variable name, not a credential
	EnvControlToken        = "AO_CONTROL_TOKEN" //nolint:gosec // a variable name, not a credential
	EnvRule                = "AO_RULE"
	EnvChainID             = "AO_CHAIN_ID"
	EnvAttempt             = "AO_ATTEMPT"
	EnvDispatchID          = "AO_DISPATCH_ID"

	// Neutral SESSION_* aliases accepted as secondary fallbacks.
	EnvSessionAPIURLAlias  = "SESSION_API_URL"
	EnvSessionIDAlias      = "SESSION_ID"
	EnvWorkstreamIDAlias   = "SESSION_WORKSTREAM_ID"
	EnvJobIDAlias          = "SESSION_JOB_ID"
	EnvDeployEnvAlias      = "DEPLOY_ENV"
	EnvTenantIDAlias       = "TENANT_ID"
	EnvSessionPurposeAlias = "SESSION_PURPOSE"
	EnvSessionTokenAlias   = "SESSION_TOKEN" //nolint:gosec // a variable name, not a credential
	EnvRuleAlias           = "SESSION_RULE"
	EnvChainIDAlias        = "SESSION_CHAIN_ID"
	EnvAttemptAlias        = "SESSION_ATTEMPT"
	EnvDispatchIDAlias     = "SESSION_DISPATCH_ID"

	// Legacy fallbacks still produced or consumed externally; keep until
	// deploy/pack/agent-acp and worker-daemon complete their rename.
	EnvLegacyRule       = "SORTIE_RULE"
	EnvLegacyDispatchID = "SORTIE_DISPATCH_ID"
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
	JobID        string
	DeployEnv    string
	TenantID     string
	TraceParent  string
	Purpose      string
	Token        string
	Rule         string
	ChainID      string
	Attempt      string
	DispatchID   string
}

// SessionFromEnv reads the session environment through getenv, preferring
// neutral AO_* variables, then SESSION_* aliases, and finally the remaining
// cross-component legacy fallbacks (SORTIE_RULE, SORTIE_DISPATCH_ID).
func SessionFromEnv(getenv func(string) string) Session {
	id := firstTrimmed(getenv, EnvSessionID, EnvSessionIDAlias)
	token := firstTrimmed(getenv, EnvSessionToken, EnvControlToken, EnvSessionTokenAlias)
	return Session{
		APIURL:       firstTrimmed(getenv, EnvControlURL, EnvSessionAPIURLAlias),
		SessionID:    id,
		Identifier:   id,
		WorkstreamID: firstTrimmed(getenv, EnvWorkstreamID, EnvWorkstreamIDAlias),
		JobID:        firstTrimmed(getenv, EnvJobID, EnvJobIDAlias),
		DeployEnv:    firstTrimmed(getenv, EnvDeployEnv, EnvDeployEnvAlias),
		TenantID:     firstTrimmed(getenv, EnvTenantID, EnvTenantIDAlias),
		TraceParent:  firstTrimmed(getenv, EnvTraceParent, EnvTraceParentAlias),
		Purpose:      firstTrimmed(getenv, EnvSessionPurpose, EnvSessionPurposeAlias),
		Token:        token,
		Rule:         firstRaw(getenv, EnvRule, EnvRuleAlias, EnvLegacyRule),
		ChainID:      firstRaw(getenv, EnvChainID, EnvChainIDAlias),
		Attempt:      firstRaw(getenv, EnvAttempt, EnvAttemptAlias),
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
	case EnvSessionToken, EnvControlToken, EnvSessionTokenAlias, EnvOTLPBearerToken, EnvOTLPBearerTokenFile:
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
