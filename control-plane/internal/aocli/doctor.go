package aocli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

type doctorCheckResult struct {
	Name        string         `json:"name"`
	Status      string         `json:"status"` // pass | warn | fail | skip
	Detail      string         `json:"detail"`
	Remediation string         `json:"remediation,omitempty"`
	Meta        map[string]any `json:"meta,omitempty"`
}

func runDoctorCmd(ctx context.Context, args []string, g *globalFlags, opts Options) int {
	fs := flag.NewFlagSet("ao doctor", flag.ContinueOnError)
	fs.SetOutput(opts.Stderr)
	g.register(fs)

	var (
		proxyURL      string
		requireProxy  bool
		skipTelemetry bool
		skipMCP       bool
		skipSessions  bool
	)
	fs.StringVar(&proxyURL, "proxy-url", firstNonEmpty(opts.Env("AO_TELEMETRY_PROXY_URL"), "http://"+defaultTelemetryListenAddr), "local ao telemetry-proxy URL to probe")
	fs.BoolVar(&requireProxy, "require-proxy", false, "fail if the local ao telemetry-proxy is not running")
	fs.BoolVar(&skipTelemetry, "no-telemetry-probe", false, "skip live OTLP trace probe to /api/v1/telemetry/otlp/v1/traces")
	fs.BoolVar(&skipMCP, "no-mcp-probe", false, "skip live /mcp/remote initialize/tools probe")
	fs.BoolVar(&skipSessions, "no-sessions-probe", false, "skip live /api/v1/models and /api/v1/sessions probe")

	if err := parseFlagsInterspersed(fs, args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fs.Usage()
			return ExitOK
		}
		return ExitUsage
	}

	// Fall back to ControlPlaneURL stored in credentials.json if --url / AO_URL unset.
	savedURL := g.URL
	if resolveBaseURL(g, opts.Env) == "" {
		credsPath := resolveCredentialsPath(opts.Env, g.CredentialsFile)
		if stored, ok := LoadCredentials(credsPath); ok && strings.TrimSpace(stored.ControlPlaneURL) != "" {
			g.URL = strings.TrimRight(strings.TrimSpace(stored.ControlPlaneURL), "/")
		}
	}
	defer func() { g.URL = savedURL }()

	client, _, rc := newClientFromFlags(g, opts)
	if rc != ExitOK {
		return rc
	}

	checks := make([]doctorCheckResult, 0, 7)

	// 1. Control plane reachability & auth mode.
	authMode, err := client.AuthMode(ctx)
	if err != nil {
		checks = append(checks, doctorCheckResult{
			Name:        "control_plane",
			Status:      "fail",
			Detail:      err.Error(),
			Remediation: "Verify --url / AO_URL, WireGuard/network connectivity, and TLS trust.",
		})
	} else {
		checks = append(checks, doctorCheckResult{
			Name:   "control_plane",
			Status: "pass",
			Detail: fmt.Sprintf("reachable (%s, mode=%s)", client.BaseURL(), stringField(authMode, "mode", "unknown")),
		})
	}

	// 2. Identity & RBAC (/api/me).
	meDoc, meErr := client.Me(ctx)
	if meErr != nil {
		checks = append(checks, doctorCheckResult{
			Name:        "identity",
			Status:      "fail",
			Detail:      meErr.Error(),
			Remediation: fmt.Sprintf("Run `ao --url %s login` to authenticate.", client.BaseURL()),
		})
	} else {
		who := firstNonEmpty(stringField(meDoc, "username", ""), stringField(meDoc, "email", ""), stringField(meDoc, "id", "operator"))
		tid := stringField(meDoc, "tenant_id", "default")
		roles := extractAnyStringSlice(meDoc["roles"])
		checks = append(checks, doctorCheckResult{
			Name:   "identity",
			Status: "pass",
			Detail: fmt.Sprintf("signed in as %s (tenant=%s, roles=%s)", who, tid, strings.Join(roles, ",")),
			Meta: map[string]any{
				"principal": who,
				"tenant_id": tid,
				"roles":     roles,
			},
		})
	}

	// 3. Onboarding readiness (/api/v1/onboarding/status — optional on older control planes).
	if meErr == nil {
		onbDoc, onbErr := client.OnboardingStatus(ctx)
		if onbErr != nil {
			var cpErr *ControlPlaneError
			if errors.As(onbErr, &cpErr) && cpErr.Status == http.StatusNotFound {
				checks = append(checks, doctorCheckResult{
					Name:   "onboarding",
					Status: "skip",
					Detail: "control plane does not expose /api/v1/onboarding/status yet",
				})
			} else {
				checks = append(checks, doctorCheckResult{
					Name:   "onboarding",
					Status: "warn",
					Detail: onbErr.Error(),
				})
			}
		} else {
			ready, _ := onbDoc["ready"].(bool)
			status := "pass"
			rem := ""
			if !ready {
				status = "warn"
				rem = "Run `ao onboard status` or `ao onboard bootstrap` to finish tenant/repo setup."
			}
			checks = append(checks, doctorCheckResult{
				Name:        "onboarding",
				Status:      status,
				Detail:      fmt.Sprintf("ready=%v (projects=%v, repos=%v, workclasses=%v)", ready, onbDoc["projects_count"], onbDoc["repositories_count"], onbDoc["workclasses_count"]),
				Remediation: rem,
				Meta:        onbDoc,
			})
		}
	}

	// 4. OTLP telemetry relay probe (/api/v1/telemetry/otlp/v1/traces).
	if skipTelemetry {
		checks = append(checks, doctorCheckResult{Name: "telemetry_relay", Status: "skip", Detail: "skipped via --no-telemetry-probe"})
	} else if meErr != nil {
		checks = append(checks, doctorCheckResult{Name: "telemetry_relay", Status: "skip", Detail: "skipped until identity check passes"})
	} else {
		relayed, relayDetail, relayErr := probeTelemetryRelay(ctx, client, opts.Now())
		if relayErr != nil {
			checks = append(checks, doctorCheckResult{
				Name:        "telemetry_relay",
				Status:      "fail",
				Detail:      relayErr.Error(),
				Remediation: "Upgrade ao-control to enable operator OTLP relay on /api/v1/telemetry/otlp/v1/{traces,metrics,logs}.",
			})
		} else if !relayed {
			checks = append(checks, doctorCheckResult{
				Name:        "telemetry_relay",
				Status:      "warn",
				Detail:      relayDetail + " (accepted, upstream OTLP collector not configured on server)",
				Remediation: "Configure -otlp-endpoint on ao-control to forward spans to OpenObserve.",
			})
		} else {
			checks = append(checks, doctorCheckResult{
				Name:   "telemetry_relay",
				Status: "pass",
				Detail: relayDetail,
			})
		}
	}

	// 5. Local telemetry proxy health (/healthz on loopback).
	if strings.TrimSpace(proxyURL) != "" {
		proxyDoc, proxyErr := probeLocalTelemetryProxy(ctx, client.httpClient, proxyURL)
		if proxyErr != nil {
			st := "warn"
			if requireProxy {
				st = "fail"
			}
			checks = append(checks, doctorCheckResult{
				Name:        "local_telemetry_proxy",
				Status:      st,
				Detail:      fmt.Sprintf("not reachable at %s (%v)", proxyURL, proxyErr),
				Remediation: fmt.Sprintf("Start `ao --url %s telemetry-proxy` (or enable the ao-telemetry-proxy user service).", client.BaseURL()),
			})
		} else {
			checks = append(checks, doctorCheckResult{
				Name:   "local_telemetry_proxy",
				Status: "pass",
				Detail: fmt.Sprintf("running at %s (forwarded=%v, queued=%v, dropped=%v)",
					strings.TrimRight(proxyURL, "/"), proxyDoc["forwarded"], proxyDoc["queued"], proxyDoc["dropped"]),
				Meta: proxyDoc,
			})
		}
	}

	// 6. Mode 2: Remote subagent MCP (/mcp/remote).
	if skipMCP {
		checks = append(checks, doctorCheckResult{Name: "remote_mcp", Status: "skip", Detail: "skipped via --no-mcp-probe"})
	} else if meErr != nil {
		checks = append(checks, doctorCheckResult{Name: "remote_mcp", Status: "skip", Detail: "skipped until identity check passes"})
	} else {
		tools, mcpErr := probeRemoteMCP(ctx, client)
		if mcpErr != nil {
			checks = append(checks, doctorCheckResult{
				Name:        "remote_mcp",
				Status:      "fail",
				Detail:      mcpErr.Error(),
				Remediation: "Check ao-control /mcp/remote route and operator role permissions.",
			})
		} else {
			checks = append(checks, doctorCheckResult{
				Name:   "remote_mcp",
				Status: "pass",
				Detail: fmt.Sprintf("/mcp/remote ready (%d tools: %s)", len(tools), strings.Join(tools, ", ")),
			})
		}
	}

	// 7. Mode 3: Interactive sessions & models (/api/v1/models, /api/v1/sessions).
	if skipSessions {
		checks = append(checks, doctorCheckResult{Name: "interactive_sessions", Status: "skip", Detail: "skipped via --no-sessions-probe"})
	} else if meErr != nil {
		checks = append(checks, doctorCheckResult{Name: "interactive_sessions", Status: "skip", Detail: "skipped until identity check passes"})
	} else {
		sessDoc, sessErr := client.ListSessions(ctx, "", "", false)
		modelsDoc, modErr := client.ListModels(ctx, "")
		if sessErr != nil {
			checks = append(checks, doctorCheckResult{
				Name:        "interactive_sessions",
				Status:      "fail",
				Detail:      sessErr.Error(),
				Remediation: "Verify interactive session manager and files-policy.json on ao-control.",
			})
		} else {
			sessionsCount := len(toMapSlice(sessDoc["sessions"]))
			modelsCount := 0
			if modErr == nil {
				modelsCount = len(toMapSlice(modelsDoc["models"]))
			}
			checks = append(checks, doctorCheckResult{
				Name:   "interactive_sessions",
				Status: "pass",
				Detail: fmt.Sprintf("/api/v1/sessions ready (%d active/saved sessions, %d models)", sessionsCount, modelsCount),
			})
		}
	}

	overallOK := true
	for _, c := range checks {
		if c.Status == "fail" {
			overallOK = false
			break
		}
	}

	if g.JSON {
		_ = writeJSON(opts.Stdout, map[string]any{
			"ok":     overallOK,
			"url":    client.BaseURL(),
			"checks": checks,
		})
	} else {
		rows := make([][]string, 0, len(checks))
		for _, c := range checks {
			detail := c.Detail
			if c.Remediation != "" {
				detail += " -> " + c.Remediation
			}
			rows = append(rows, []string{strings.ToUpper(c.Status), c.Name, detail})
		}
		_, _ = fmt.Fprintln(opts.Stdout, FormatTable([]string{"STATUS", "CHECK", "DETAIL"}, rows))
	}

	if !overallOK {
		return ExitError
	}
	return ExitOK
}

func probeTelemetryRelay(ctx context.Context, client *ControlPlaneClient, now time.Time) (bool, string, error) {
	nowNano := fmt.Sprintf("%d", now.UTC().UnixNano())
	payload := map[string]any{
		"resourceSpans": []map[string]any{
			{
				"resource": map[string]any{
					"attributes": []map[string]any{
						{"key": "service.name", "value": map[string]any{"stringValue": "ao-cli"}},
						{"key": "agent.harness", "value": map[string]any{"stringValue": "ao-cli"}},
						{"key": "ao.execution_mode", "value": map[string]any{"stringValue": "direct"}},
					},
				},
				"scopeSpans": []map[string]any{
					{
						"scope": map[string]any{"name": "ao.doctor"},
						"spans": []map[string]any{
							{
								"traceId":           "0102030405060708090a0b0c0d0e0f10",
								"spanId":            "0102030405060708",
								"name":              "ao.doctor.probe",
								"kind":              1,
								"startTimeUnixNano": nowNano,
								"endTimeUnixNano":   nowNano,
							},
						},
					},
				},
			},
		},
	}
	res, err := client.doJSON(ctx, http.MethodPost, "/api/v1/telemetry/otlp/v1/traces", nil, payload)
	if err != nil {
		return false, "", err
	}
	relayed, _ := res["relayed"].(bool)
	tid := stringField(res, "tenant_id", "-")
	return relayed, fmt.Sprintf("POST /api/v1/telemetry/otlp/v1/traces accepted (tenant=%s, relayed=%v)", tid, relayed), nil
}

func probeLocalTelemetryProxy(ctx context.Context, hc *http.Client, baseURL string) (map[string]any, error) {
	u := strings.TrimRight(strings.TrimSpace(baseURL), "/") + "/healthz"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := hc.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, err
	}
	return doc, nil
}

func probeRemoteMCP(ctx context.Context, client *ControlPlaneClient) ([]string, error) {
	reqBody, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/list",
		"params":  map[string]any{},
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, client.BaseURL()+"/mcp/remote", bytes.NewReader(reqBody))
	if err != nil {
		return nil, err
	}
	client.applyHeaders(req, "application/json")
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, err
	}
	if err := client.checkResponseError(resp.StatusCode, raw); err != nil {
		return nil, err
	}
	var rpc struct {
		Result struct {
			Tools []struct {
				Name string `json:"name"`
			} `json:"tools"`
		} `json:"result"`
		Error *struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(raw, &rpc); err != nil {
		return nil, fmt.Errorf("invalid JSON-RPC response from /mcp/remote: %w", err)
	}
	if rpc.Error != nil {
		return nil, errors.New(rpc.Error.Message)
	}
	names := make([]string, 0, len(rpc.Result.Tools))
	for _, t := range rpc.Result.Tools {
		if t.Name != "" {
			names = append(names, t.Name)
		}
	}
	return names, nil
}

func extractAnyStringSlice(v any) []string {
	raw, ok := v.([]any)
	if !ok {
		return nil
	}
	out := make([]string, 0, len(raw))
	for _, item := range raw {
		if s, ok := item.(string); ok && strings.TrimSpace(s) != "" {
			out = append(out, strings.TrimSpace(s))
		}
	}
	return out
}
