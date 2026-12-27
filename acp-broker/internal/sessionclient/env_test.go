package sessionclient

import (
	"slices"
	"testing"
)

func envOf(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func TestSessionFromEnv_NeutralAndLegacyFallbacks(t *testing.T) {
	t.Parallel()

	fullNeutral := map[string]string{
		EnvControlURL:     "https://control.example",
		EnvSessionID:      "sess-42",
		EnvWorkstreamID:   "ws-42",
		EnvSessionPurpose: PurposeWork,
		EnvSessionToken:   "tok-neutral-secret",
		EnvRule:           "implement",
		EnvChainID:        "chain-1",
		EnvAttempt:        "2",
		EnvDispatchID:     "disp-1",
	}
	tests := []struct {
		name           string
		drop           string
		purpose        string
		wantSupervised bool
		wantCheck      bool
	}{
		{name: "supervised work session", wantSupervised: true},
		{name: "supervised interactive session", purpose: PurposeInteractive, wantSupervised: true},
		{name: "standalone: no control url", drop: EnvControlURL},
		{name: "no session id", drop: EnvSessionID},
		{name: "no token", drop: EnvSessionToken},
		{name: "no purpose", drop: EnvSessionPurpose},
		{name: "credential check", purpose: PurposeCredentialCheck, wantCheck: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			env := map[string]string{}
			for k, v := range fullNeutral {
				if k != tt.drop {
					env[k] = v
				}
			}
			if tt.purpose != "" {
				env[EnvSessionPurpose] = tt.purpose
			}
			s := SessionFromEnv(envOf(env))
			if s.Supervised() != tt.wantSupervised || s.CredentialCheck() != tt.wantCheck {
				t.Errorf("Supervised=%v CredentialCheck=%v, want %v %v", s.Supervised(), s.CredentialCheck(), tt.wantSupervised, tt.wantCheck)
			}
			if tt.wantSupervised {
				cfg := s.Config()
				if cfg.SessionID != "sess-42" || cfg.WorkstreamID != "ws-42" || cfg.BaseURL != "https://control.example" || cfg.Token.Expose() != "tok-neutral-secret" {
					t.Errorf("unexpected Config: %+v", cfg)
				}
				if s.Identifier != "sess-42" || s.Rule != "implement" || s.ChainID != "chain-1" || s.Attempt != "2" || s.DispatchID != "disp-1" {
					t.Errorf("unexpected Session labels: %+v", s)
				}
			}
		})
	}

	// Neutral AO_* variables take precedence over SESSION_* aliases and remaining
	// cross-component legacy fallbacks.
	precedence := SessionFromEnv(envOf(map[string]string{
		EnvControlURL:          "https://ao-control.example",
		EnvSessionAPIURLAlias:  "http://alias.example",
		EnvSessionID:           "ao-sess-1",
		EnvSessionIDAlias:      "alias-sess-1",
		EnvSessionPurpose:      PurposeInteractive,
		EnvSessionPurposeAlias: PurposeWork,
		EnvSessionToken:        "ao-token-1234",
		EnvSessionTokenAlias:   "alias-token-1234",
		EnvRule:                "review",
		EnvLegacyRule:          "legacy-rule",
		EnvDispatchID:          "disp-ao",
		EnvLegacyDispatchID:    "disp-legacy",
	}))
	if precedence.APIURL != "https://ao-control.example" || precedence.SessionID != "ao-sess-1" ||
		precedence.Purpose != PurposeInteractive || precedence.Token.Expose() != "ao-token-1234" ||
		precedence.Rule != "review" || precedence.DispatchID != "disp-ao" {
		t.Errorf("neutral AO_* vars should win over aliases and fallbacks: %+v", precedence)
	}

	// SESSION_* aliases and remaining cross-component legacy fallbacks
	// (SORTIE_RULE, SORTIE_DISPATCH_ID) continue working until retired.
	fallback := SessionFromEnv(envOf(map[string]string{
		EnvSessionAPIURLAlias:  "http://127.0.0.1:7678",
		EnvSessionIDAlias:      "LIVE-1",
		EnvSessionPurposeAlias: PurposeWork,
		EnvSessionTokenAlias:   "_tok-alias-1234",
		EnvLegacyRule:          "implement",
		EnvChainIDAlias:        "c-42",
		EnvLegacyDispatchID:    "D1",
		EnvAttemptAlias:        "3",
	}))
	if !fallback.Supervised() || fallback.SessionID != "LIVE-1" || fallback.Identifier != "LIVE-1" ||
		fallback.Rule != "implement" || fallback.ChainID != "c-42" || fallback.DispatchID != "D1" || fallback.Attempt != "3" {
		t.Errorf("alias/legacy fallback failed: %+v", fallback)
	}
}

func TestAgentEnv_StripsAllControlAndSessionTokens(t *testing.T) {
	t.Parallel()

	in := []string{
		"PATH=/bin",
		"AO_SESSION_TOKEN=secret-1",
		"AO_CONTROL_TOKEN=secret-2",
		"SESSION_TOKEN=secret-3",
		"AO_OTLP_BEARER_TOKEN=secret-4",
		"AO_OTLP_BEARER_TOKEN_FILE=/run/secrets/otlp-token",
		"AO_SESSION_ID=sess-99",
		"AO_SESSION_TOKEN_X=keep",
		"SESSION_TOKEN_X=keep",
		"EMPTY=",
	}
	got := AgentEnv(in)
	want := []string{
		"PATH=/bin",
		"AO_SESSION_ID=sess-99",
		"AO_SESSION_TOKEN_X=keep",
		"SESSION_TOKEN_X=keep",
		"EMPTY=",
	}
	if !slices.Equal(got, want) {
		t.Errorf("AgentEnv() = %v, want %v", got, want)
	}
}
