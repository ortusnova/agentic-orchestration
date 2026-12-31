package aocli

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

func writeJSON(w io.Writer, v any) error {
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(w, string(raw))
	return err
}

func writeCompactJSON(w io.Writer, v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(w, string(raw))
	return err
}

func toMapSlice(v any) []map[string]any {
	raw, ok := v.([]any)
	if !ok {
		return nil
	}
	out := make([]map[string]any, 0, len(raw))
	for _, item := range raw {
		if m, ok := item.(map[string]any); ok {
			out = append(out, m)
		}
	}
	return out
}

func readTrimmedFile(path string, getenv func(string) string) (string, error) {
	expanded := ExpandHome(path, getenv)
	// #nosec G304 -- operator-supplied secret/token file path
	data, err := os.ReadFile(filepath.Clean(expanded))
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(data)), nil
}

// ---------------------------------------------------------------------------
// ao login
// ---------------------------------------------------------------------------

func runLoginCmd(ctx context.Context, args []string, g *globalFlags, opts Options) int {
	fs := flag.NewFlagSet("ao login", flag.ContinueOnError)
	fs.SetOutput(opts.Stderr)
	g.register(fs)

	var (
		issuer       string
		clientID     string
		clientSecret string
		scopes       string
		redirectURI  string
		flow         string
		deviceFlag   bool
		manualCode   string
		manualState  string
		statusOnly   bool
	)
	fs.StringVar(&issuer, "issuer", "", "OIDC issuer URL (default: $AO_OIDC_ISSUER or discovered via --url /api/auth/mode)")
	fs.StringVar(&clientID, "client-id", "", "OIDC client ID (default: $AO_OIDC_CLIENT_ID or ao-cli)")
	fs.StringVar(&clientSecret, "client-secret", "", "optional OIDC client secret (default: $AO_OIDC_CLIENT_SECRET)")
	fs.StringVar(&scopes, "scopes", "", "OIDC scopes (default: 'openid profile email groups')")
	fs.StringVar(&redirectURI, "redirect-uri", "", "explicit PKCE redirect URI (default: ephemeral loopback)")
	fs.StringVar(&flow, "flow", "device", "OIDC login flow (device or pkce)")
	fs.BoolVar(&deviceFlag, "device", false, "shorthand for --flow device")
	fs.StringVar(&manualCode, "code", "", "manual authorization code for headless PKCE exchange")
	fs.StringVar(&manualState, "state", "", "manual state matching --code")
	fs.BoolVar(&statusOnly, "status", false, "show stored login status without re-authenticating")

	if err := parseFlagsInterspersed(fs, args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fs.Usage()
			return ExitOK
		}
		return ExitUsage
	}

	cfg, _, _, rc := loadClientConfigOrReport(g, opts)
	if rc != ExitOK {
		return rc
	}
	credsPath := resolveCredentialsPathWithConfig(opts.Env, g.CredentialsFile, cfg)

	if statusOnly {
		creds, _ := LoadCredentials(credsPath)
		summary := creds.SafeSummaryAt(credsPath, opts.Now())
		if g.JSON {
			_ = writeJSON(opts.Stdout, summary)
		} else if auth, _ := summary["authenticated"].(bool); auth {
			who := stringField(summary, "username", stringField(summary, "sub", "user"))
			_, _ = fmt.Fprintf(opts.Stdout, "Signed in as %s (issuer=%s, flow=%s)\n",
				who, stringField(summary, "issuer", "-"), stringField(summary, "flow", "-"))
		} else if expired, _ := summary["expired"].(bool); expired {
			_, _ = fmt.Fprintln(opts.Stdout, "Session expired. Run `ao login` to sign in again.")
		} else {
			_, _ = fmt.Fprintln(opts.Stdout, "Not signed in.")
		}
		return ExitOK
	}

	controlPlaneURL := resolveBaseURLWithConfig(g, opts.Env, cfg)
	issuer = strings.TrimRight(strings.TrimSpace(firstNonEmpty(issuer, opts.Env("AO_OIDC_ISSUER"))), "/")
	clientID = strings.TrimSpace(firstNonEmpty(clientID, opts.Env("AO_OIDC_CLIENT_ID")))
	clientSecret = strings.TrimSpace(firstNonEmpty(clientSecret, opts.Env("AO_OIDC_CLIENT_SECRET")))
	scopes = strings.TrimSpace(firstNonEmpty(scopes, opts.Env("AO_OIDC_SCOPES")))
	rolesClaim := strings.TrimSpace(opts.Env("AO_OIDC_ROLES_CLAIM"))
	orgIDClaim := strings.TrimSpace(opts.Env("AO_OIDC_ORG_ID_CLAIM"))

	selectedFlow := strings.ToLower(strings.TrimSpace(flow))
	if deviceFlag {
		selectedFlow = "device"
	}
	if manualCode != "" && !deviceFlag {
		selectedFlow = "pkce"
	}
	if selectedFlow != "device" && selectedFlow != "pkce" {
		_, _ = fmt.Fprintf(opts.Stderr, "ao: invalid --flow %q: expected device or pkce\n", flow)
		return ExitUsage
	}

	// If --issuer, --client-id, or --scopes was omitted and --url is set,
	// discover OIDC metadata from GET {url}/api/auth/mode (both nested "oidc"
	// and legacy top-level keys).
	if (issuer == "" || clientID == "" || scopes == "" || rolesClaim == "" || orgIDClaim == "") && controlPlaneURL != "" {
		if cpClient, err := NewControlPlaneClient(ClientConfig{
			BaseURL:    controlPlaneURL,
			Timeout:    resolveTimeoutWithConfig(g, cfg),
			HTTPClient: opts.HTTPClient,
		}); err == nil {
			if modeDoc, err := cpClient.AuthMode(ctx); err == nil {
				discovered := discoverOIDCFromAuthMode(modeDoc, selectedFlow)
				if issuer == "" && discovered.issuer != "" {
					issuer = discovered.issuer
				}
				if clientID == "" && discovered.clientID != "" {
					clientID = discovered.clientID
				}
				if scopes == "" && discovered.scopes != "" {
					scopes = discovered.scopes
				}
				if rolesClaim == "" && discovered.rolesClaim != "" {
					rolesClaim = discovered.rolesClaim
				}
				if orgIDClaim == "" && discovered.orgIDClaim != "" {
					orgIDClaim = discovered.orgIDClaim
				}
			}
		}
	}
	if scopes == "" {
		scopes = "openid profile email groups"
	}

	// Support saving an explicit bearer token (--token / AO_TOKEN) when no OIDC
	// issuer is configured.
	explicitToken := strings.TrimSpace(firstNonEmpty(g.Token, opts.Env("AO_TOKEN"), opts.Env("AO_API_TOKEN")))
	if issuer == "" && explicitToken != "" {
		nowSec := float64(opts.Now().Unix())
		creds := Credentials{
			Flow:            "token",
			AccessToken:     explicitToken,
			TokenType:       "Bearer",
			Username:        "token-operator",
			Groups:          []string{},
			SavedAt:         nowSec,
			ControlPlaneURL: controlPlaneURL,
		}
		if err := SaveCredentials(credsPath, creds); err != nil {
			_, _ = fmt.Fprintf(opts.Stderr, "ao: failed to save credentials: %v\n", err)
			return ExitError
		}
		summary := map[string]any{
			"signed_in":        true,
			"flow":             "token",
			"credentials_file": credsPath,
			"url":              controlPlaneURL,
		}
		if g.JSON {
			_ = writeJSON(opts.Stdout, summary)
		} else {
			_, _ = fmt.Fprintf(opts.Stdout, "Saved operator token credentials (saved to %s).\n", credsPath)
		}
		return ExitOK
	}

	if issuer == "" {
		_, _ = fmt.Fprintln(opts.Stderr, "ao: --issuer (or AO_OIDC_ISSUER), --url with OIDC enabled, or --token is required for `ao login`")
		return ExitUsage
	}
	if clientID == "" {
		clientID = "ao-cli"
	}

	loginOpts := LoginOptions{
		Issuer:            issuer,
		ClientID:          clientID,
		ClientSecret:      secret.New(clientSecret),
		Scopes:            scopes,
		RolesClaim:        rolesClaim,
		OrgIDClaim:        orgIDClaim,
		RedirectURI:       redirectURI,
		CredentialsPath:   credsPath,
		ControlPlaneURL:   controlPlaneURL,
		ManualCode:        manualCode,
		ManualState:       manualState,
		HTTPClient:        opts.HTTPClient,
		Now:               opts.Now,
		Sleep:             opts.Sleep,
		AuthorizeCallback: opts.AuthorizeCallback,
		Stderr:            opts.Stderr,
	}

	var (
		creds Credentials
		err   error
	)
	if selectedFlow == "device" {
		creds, err = RunOIDCDeviceLogin(ctx, loginOpts)
	} else {
		creds, err = RunOIDCPKCELogin(ctx, loginOpts)
	}
	if err != nil {
		if errors.Is(err, context.Canceled) {
			_, _ = fmt.Fprintln(opts.Stderr, "ao: interrupted")
			return ExitInterrupted
		}
		_, _ = fmt.Fprintf(opts.Stderr, "ao: login failed: %v\n", err)
		return ExitAuth
	}

	summary := map[string]any{
		"signed_in":        true,
		"flow":             creds.Flow,
		"issuer":           creds.Issuer,
		"sub":              creds.Sub,
		"username":         creds.Username,
		"email":            creds.Email,
		"groups":           creds.Groups,
		"expires_at":       creds.ExpiresAt,
		"credentials_file": credsPath,
	}
	if creds.OrgID != "" {
		summary["org_id"] = creds.OrgID
	}
	if g.JSON {
		_ = writeJSON(opts.Stdout, summary)
	} else {
		who := firstNonEmpty(creds.Username, creds.Sub, "operator")
		_, _ = fmt.Fprintf(opts.Stdout, "Signed in as %s via %s flow (saved to %s).\n", who, creds.Flow, credsPath)
	}
	return ExitOK
}

type discoveredOIDCMode struct {
	issuer     string
	clientID   string
	scopes     string
	rolesClaim string
	orgIDClaim string
}

// discoverOIDCFromAuthMode extracts the OIDC issuer, client ID, scopes, and
// optional claim names from GET /api/auth/mode, supporting ao-control's nested
// "oidc" object (preferring device_client_id / device_scopes for RFC 8628
// device flow and client_id / scopes for PKCE) while remaining
// backwards-compatible with flat top-level keys.
func discoverOIDCFromAuthMode(modeDoc map[string]any, selectedFlow string) discoveredOIDCMode {
	if modeDoc == nil {
		return discoveredOIDCMode{}
	}
	oidcDoc, _ := modeDoc["oidc"].(map[string]any)
	issuer := strings.TrimRight(strings.TrimSpace(firstNonEmpty(
		stringField(oidcDoc, "issuer", ""),
		stringField(modeDoc, "oidc_issuer", ""),
		stringField(modeDoc, "issuer", ""),
	)), "/")
	var clientID string
	var scopes string
	if selectedFlow == "pkce" {
		clientID = strings.TrimSpace(firstNonEmpty(
			stringField(oidcDoc, "client_id", ""),
			stringField(oidcDoc, "device_client_id", ""),
			stringField(modeDoc, "oidc_client_id", ""),
			stringField(modeDoc, "client_id", ""),
			stringField(modeDoc, "oidc_device_client_id", ""),
			stringField(modeDoc, "device_client_id", ""),
		))
		scopes = firstNonEmpty(
			joinStringListField(oidcDoc, "scopes"),
			joinStringListField(oidcDoc, "device_scopes"),
		)
	} else {
		clientID = strings.TrimSpace(firstNonEmpty(
			stringField(oidcDoc, "device_client_id", ""),
			stringField(oidcDoc, "client_id", ""),
			stringField(modeDoc, "oidc_device_client_id", ""),
			stringField(modeDoc, "device_client_id", ""),
			stringField(modeDoc, "oidc_client_id", ""),
			stringField(modeDoc, "client_id", ""),
		))
		scopes = firstNonEmpty(
			joinStringListField(oidcDoc, "device_scopes"),
			joinStringListField(oidcDoc, "scopes"),
		)
	}
	return discoveredOIDCMode{
		issuer:     issuer,
		clientID:   clientID,
		scopes:     scopes,
		rolesClaim: strings.TrimSpace(stringField(oidcDoc, "roles_claim", "")),
		orgIDClaim: strings.TrimSpace(stringField(oidcDoc, "org_id_claim", "")),
	}
}

func joinStringListField(m map[string]any, key string) string {
	if m == nil {
		return ""
	}
	raw, ok := m[key]
	if !ok || raw == nil {
		return ""
	}
	switch v := raw.(type) {
	case string:
		return strings.TrimSpace(v)
	case []any:
		var parts []string
		for _, item := range v {
			if s, ok := item.(string); ok {
				if trimmed := strings.TrimSpace(s); trimmed != "" {
					parts = append(parts, trimmed)
				}
			}
		}
		return strings.Join(parts, " ")
	case []string:
		var parts []string
		for _, s := range v {
			if trimmed := strings.TrimSpace(s); trimmed != "" {
				parts = append(parts, trimmed)
			}
		}
		return strings.Join(parts, " ")
	default:
		return ""
	}
}

// ---------------------------------------------------------------------------
// ao goal
// ---------------------------------------------------------------------------

func runGoalCmd(ctx context.Context, args []string, g *globalFlags, opts Options) int {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" {
		_, _ = fmt.Fprintln(opts.Stderr, "usage: ao goal {list,add,pause,resume,reprioritize} [flags]")
		if len(args) == 0 {
			return ExitUsage
		}
		return ExitOK
	}
	action := args[0]
	rest := args[1:]

	switch action {
	case "list":
		fs := flag.NewFlagSet("ao goal list", flag.ContinueOnError)
		fs.SetOutput(opts.Stderr)
		g.register(fs)
		var status string
		fs.StringVar(&status, "status", "", "filter by status (active, paused, completed, cancelled)")
		if err := parseFlagsInterspersed(fs, rest); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				fs.Usage()
				return ExitOK
			}
			return ExitUsage
		}
		if status != "" && !slices.Contains([]string{"active", "paused", "completed", "cancelled"}, status) {
			_, _ = fmt.Fprintf(opts.Stderr, "ao: invalid --status %q\n", status)
			return ExitUsage
		}
		client, project, code := newClientFromFlags(ctx, g, opts)
		if code != ExitOK {
			return code
		}
		data, err := client.ListGoals(ctx, status, project)
		if err != nil {
			return handleClientError(err, opts.Stderr)
		}
		goals := toMapSlice(data["goals"])
		if goals == nil {
			goals = []map[string]any{}
		}
		if g.JSON {
			_ = writeJSON(opts.Stdout, map[string]any{"goals": goals, "total": len(goals)})
		} else {
			_, _ = fmt.Fprintln(opts.Stdout, FormatGoalsTable(goals))
		}
		return ExitOK

	case "add":
		fs := flag.NewFlagSet("ao goal add", flag.ContinueOnError)
		fs.SetOutput(opts.Stderr)
		g.register(fs)
		var (
			description string
			priority    int
			tags        stringSliceFlag
		)
		fs.StringVar(&description, "description", "", "detailed goal description")
		fs.IntVar(&priority, "priority", 50, "numeric priority (lower = higher urgency, default 50)")
		fs.Var(&tags, "tag", "tag for the goal (repeatable)")
		if err := parseFlagsInterspersed(fs, rest); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				fs.Usage()
				return ExitOK
			}
			return ExitUsage
		}
		if fs.NArg() < 1 {
			_, _ = fmt.Fprintln(opts.Stderr, "ao: goal add requires a title")
			return ExitUsage
		}
		title := fs.Arg(0)
		client, project, code := newClientFromFlags(ctx, g, opts)
		if code != ExitOK {
			return code
		}
		data, err := client.AddGoal(ctx, title, description, priority, project, tags)
		if err != nil {
			return handleClientError(err, opts.Stderr)
		}
		goal, _ := data["goal"].(map[string]any)
		if goal == nil {
			goal = data
		}
		if g.JSON {
			_ = writeJSON(opts.Stdout, goal)
		} else {
			_, _ = fmt.Fprintf(opts.Stdout, "Added goal %s (priority=%v): %s\n",
				stringField(goal, "id", "-"), goal["priority"], stringField(goal, "title", title))
		}
		return ExitOK

	case "pause", "resume":
		fs := flag.NewFlagSet("ao goal "+action, flag.ContinueOnError)
		fs.SetOutput(opts.Stderr)
		g.register(fs)
		var reason string
		fs.StringVar(&reason, "reason", "", "reason for "+action)
		if err := parseFlagsInterspersed(fs, rest); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				fs.Usage()
				return ExitOK
			}
			return ExitUsage
		}
		if fs.NArg() < 1 {
			_, _ = fmt.Fprintf(opts.Stderr, "ao: goal %s requires a goal_id\n", action)
			return ExitUsage
		}
		goalID := fs.Arg(0)
		client, _, code := newClientFromFlags(ctx, g, opts)
		if code != ExitOK {
			return code
		}
		var (
			data map[string]any
			err  error
		)
		if action == "pause" {
			data, err = client.PauseGoal(ctx, goalID, reason)
		} else {
			data, err = client.ResumeGoal(ctx, goalID, reason)
		}
		if err != nil {
			return handleClientError(err, opts.Stderr)
		}
		goal, _ := data["goal"].(map[string]any)
		if goal == nil {
			goal = data
		}
		if g.JSON {
			_ = writeJSON(opts.Stdout, goal)
		} else {
			verb := "Paused"
			if action == "resume" {
				verb = "Resumed"
			}
			_, _ = fmt.Fprintf(opts.Stdout, "%s goal %s: %s\n", verb, stringField(goal, "id", goalID), stringField(goal, "title", ""))
		}
		return ExitOK

	case "reprioritize":
		fs := flag.NewFlagSet("ao goal reprioritize", flag.ContinueOnError)
		fs.SetOutput(opts.Stderr)
		g.register(fs)
		var (
			prioOpt optionalIntFlag
			reason  string
		)
		fs.Var(&prioOpt, "priority", "new numeric priority")
		fs.Var(&prioOpt, "p", "new numeric priority")
		fs.StringVar(&reason, "reason", "", "reason for reprioritizing")
		if err := parseFlagsInterspersed(fs, rest); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				fs.Usage()
				return ExitOK
			}
			return ExitUsage
		}
		if fs.NArg() < 1 {
			_, _ = fmt.Fprintln(opts.Stderr, "ao: goal reprioritize requires a goal_id")
			return ExitUsage
		}
		goalID := fs.Arg(0)
		var priority int
		switch {
		case prioOpt.set:
			priority = prioOpt.val
		case fs.NArg() >= 2:
			v, err := strconv.Atoi(fs.Arg(1))
			if err != nil {
				_, _ = fmt.Fprintf(opts.Stderr, "ao: invalid priority %q\n", fs.Arg(1))
				return ExitUsage
			}
			priority = v
		default:
			_, _ = fmt.Fprintln(opts.Stderr, "ao: reprioritize requires a numeric priority (positional or --priority)")
			return ExitUsage
		}
		client, _, code := newClientFromFlags(ctx, g, opts)
		if code != ExitOK {
			return code
		}
		data, err := client.ReprioritizeGoal(ctx, goalID, priority, reason)
		if err != nil {
			return handleClientError(err, opts.Stderr)
		}
		goal, _ := data["goal"].(map[string]any)
		if goal == nil {
			goal = data
		}
		if g.JSON {
			_ = writeJSON(opts.Stdout, goal)
		} else {
			_, _ = fmt.Fprintf(opts.Stdout, "Reprioritized goal %s -> priority %v\n",
				stringField(goal, "id", goalID), goal["priority"])
		}
		return ExitOK

	default:
		_, _ = fmt.Fprintf(opts.Stderr, "ao: unsupported goal action %q\n", action)
		return ExitUsage
	}
}

// ---------------------------------------------------------------------------
// ao inbox, ao spec-prs, ao usage
// ---------------------------------------------------------------------------

func runInboxCmd(ctx context.Context, args []string, g *globalFlags, opts Options) int {
	fs := flag.NewFlagSet("ao inbox", flag.ContinueOnError)
	fs.SetOutput(opts.Stderr)
	g.register(fs)
	var (
		kind            string
		category        string
		severity        string
		includeResolved bool
	)
	fs.StringVar(&kind, "kind", "", "filter by attention item kind")
	fs.StringVar(&category, "category", "", "filter by category (runtime or backlog)")
	fs.StringVar(&severity, "severity", "", "filter by severity (critical, high, medium, low)")
	fs.BoolVar(&includeResolved, "all", false, "include already resolved items")
	if err := parseFlagsInterspersed(fs, args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fs.Usage()
			return ExitOK
		}
		return ExitUsage
	}
	if kind != "" && !slices.Contains(validInboxKinds, kind) {
		_, _ = fmt.Fprintf(opts.Stderr, "ao: invalid --kind %q\n", kind)
		return ExitUsage
	}
	if category != "" && category != "runtime" && category != "backlog" {
		_, _ = fmt.Fprintf(opts.Stderr, "ao: invalid --category %q\n", category)
		return ExitUsage
	}
	if severity != "" && !slices.Contains([]string{"critical", "high", "medium", "low"}, severity) {
		_, _ = fmt.Fprintf(opts.Stderr, "ao: invalid --severity %q\n", severity)
		return ExitUsage
	}

	client, project, code := newClientFromFlags(ctx, g, opts)
	if code != ExitOK {
		return code
	}
	data, err := client.ListInbox(ctx, kind, category, severity, project, includeResolved)
	if err != nil {
		return handleClientError(err, opts.Stderr)
	}
	items := RankInboxItems(toMapSlice(data["items"]))
	if items == nil {
		items = []map[string]any{}
	}
	counts, _ := data["counts"].(map[string]any)
	if counts == nil {
		counts = map[string]any{"total": len(items)}
	}
	if g.JSON {
		_ = writeJSON(opts.Stdout, map[string]any{"items": items, "counts": counts})
	} else {
		_, _ = fmt.Fprintln(opts.Stdout, FormatInboxTable(items))
	}
	return ExitOK
}

func runSpecPRsCmd(ctx context.Context, args []string, g *globalFlags, opts Options) int {
	fs := flag.NewFlagSet("ao spec-prs", flag.ContinueOnError)
	fs.SetOutput(opts.Stderr)
	g.register(fs)
	var limit int
	fs.IntVar(&limit, "limit", 30, "maximum PRs to fetch (default 30)")
	if err := parseFlagsInterspersed(fs, args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fs.Usage()
			return ExitOK
		}
		return ExitUsage
	}
	client, project, code := newClientFromFlags(ctx, g, opts)
	if code != ExitOK {
		return code
	}
	doc, err := client.ListSpecPRs(ctx, project, limit)
	if err != nil {
		return handleClientError(err, opts.Stderr)
	}
	if g.JSON {
		_ = writeJSON(opts.Stdout, doc)
		return ExitOK
	}
	pulls := toMapSlice(doc["pulls"])
	repo := stringField(doc, "repository", "(unconfigured)")
	if len(pulls) == 0 {
		_, _ = fmt.Fprintf(opts.Stdout, "No open spec PRs in %s.\n", repo)
		return ExitOK
	}
	_, _ = fmt.Fprintf(opts.Stdout, "Open spec PRs (%s):\n", repo)
	for _, pr := range pulls {
		var changeNames []string
		if rawCh, ok := pr["changes"].([]any); ok {
			for _, c := range rawCh {
				if s, ok := c.(string); ok {
					changeNames = append(changeNames, s)
				}
			}
		}
		changes := "-"
		if len(changeNames) > 0 {
			changes = strings.Join(changeNames, ", ")
		}
		draft := ""
		if d, _ := pr["draft"].(bool); d {
			draft = " [draft]"
		}
		_, _ = fmt.Fprintf(opts.Stdout, "  #%v%s  %s  (changes: %s)\n", pr["number"], draft, stringField(pr, "title", "-"), changes)
		if u := stringField(pr, "url", ""); u != "" {
			_, _ = fmt.Fprintf(opts.Stdout, "      url:     %s\n", u)
		}
		if cmd := stringField(pr, "approve_command", ""); cmd != "" {
			_, _ = fmt.Fprintf(opts.Stdout, "      approve: %s\n", cmd)
		}
	}
	return ExitOK
}

func runUsageCmd(ctx context.Context, args []string, g *globalFlags, opts Options) int {
	fs := flag.NewFlagSet("ao usage", flag.ContinueOnError)
	fs.SetOutput(opts.Stderr)
	g.register(fs)
	var (
		job          string
		workstreamID string
	)
	fs.StringVar(&job, "job", "", "filter usage to a specific job identifier")
	fs.StringVar(&workstreamID, "workstream", "", "filter usage to a specific workstream")
	if err := parseFlagsInterspersed(fs, args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fs.Usage()
			return ExitOK
		}
		return ExitUsage
	}
	client, project, code := newClientFromFlags(ctx, g, opts)
	if code != ExitOK {
		return code
	}
	raw, err := client.EgressUsage(ctx, project, job, workstreamID)
	if err != nil {
		return handleClientError(err, opts.Stderr)
	}
	norm := NormalizeUsageReport(raw)
	if g.JSON {
		_ = writeJSON(opts.Stdout, norm)
	} else {
		_, _ = fmt.Fprintln(opts.Stdout, FormatUsageReport(norm))
	}
	return ExitOK
}

// ---------------------------------------------------------------------------
// ao approve / ao reject (HITL gates AND RBAC stories)
// ---------------------------------------------------------------------------

func runDecisionCmd(ctx context.Context, decision string, args []string, g *globalFlags, opts Options) int {
	fs := flag.NewFlagSet("ao "+decision, flag.ContinueOnError)
	fs.SetOutput(opts.Stderr)
	g.register(fs)
	var (
		reason   string
		comment  string
		storyOpt bool
		gateOpt  bool
	)
	fs.StringVar(&reason, "reason", "", "audit reason for the decision")
	fs.StringVar(&comment, "comment", "", "optional operator comment")
	fs.BoolVar(&storyOpt, "story", false, "target RBAC story approval API (POST /api/v1/stories/{id}/"+decision+")")
	fs.BoolVar(&gateOpt, "gate", false, "target HITL gate decision API (POST /api/ao/gates/{id}/decision)")
	if err := parseFlagsInterspersed(fs, args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fs.Usage()
			return ExitOK
		}
		return ExitUsage
	}
	if storyOpt && gateOpt {
		_, _ = fmt.Fprintln(opts.Stderr, "ao: cannot combine --story and --gate")
		return ExitUsage
	}
	if fs.NArg() < 1 {
		_, _ = fmt.Fprintf(opts.Stderr, "ao: %s requires a gate or story identifier\n", decision)
		return ExitUsage
	}
	targetID := fs.Arg(0)

	client, _, code := newClientFromFlags(ctx, g, opts)
	if code != ExitOK {
		return code
	}

	var (
		result  map[string]any
		err     error
		isStory = storyOpt
	)
	if storyOpt {
		result, err = client.DecideStory(ctx, targetID, decision, reason, comment)
	} else {
		result, err = client.DecideGate(ctx, targetID, decision, reason, comment)
		if err != nil && !gateOpt {
			var cpErr *ControlPlaneError
			if errors.As(err, &cpErr) && cpErr.Status == http.StatusNotFound {
				// Auto-fallback to RBAC story approvals when no HITL gate matches.
				storyRes, storyErr := client.DecideStory(ctx, targetID, decision, reason, comment)
				if storyErr == nil {
					result = storyRes
					err = nil
					isStory = true
				} else {
					if _, ok := errors.AsType[*AuthError](storyErr); ok {
						err = storyErr
					}
				}
			}
		}
	}

	if err != nil {
		if handoff, ok := errors.AsType[*SignedDecisionHandoff](err); ok {
			gid := firstNonEmpty(handoff.GateID, targetID)
			dec := firstNonEmpty(handoff.Decision, decision)
			payload := map[string]any{
				"status":   "handoff_required",
				"gate_id":  gid,
				"decision": dec,
				"message":  handoff.Message,
				"command":  handoff.Command,
			}
			if g.JSON {
				_ = writeJSON(opts.Stdout, payload)
			} else {
				_, _ = fmt.Fprintf(opts.Stdout, "Signed-decision handoff required for %s:\n  %s\n  Run locally: %s\n",
					gid, handoff.Message, handoff.Command)
			}
			return ExitOK
		}
		return handleClientError(err, opts.Stderr)
	}

	if g.JSON {
		_ = writeJSON(opts.Stdout, result)
		return ExitOK
	}
	actor, _ := result["actor"].(map[string]any)
	actorLabel := firstNonEmpty(
		stringField(actor, "name", ""),
		stringField(actor, "key", ""),
		stringField(result, "principal", ""),
		"operator",
	)
	if isStory {
		sid := stringField(result, "story_id", stringField(result, "id", targetID))
		_, _ = fmt.Fprintf(opts.Stdout, "Story %s %sd by %s.\n", sid, decision, actorLabel)
		return ExitOK
	}
	auditPart := ""
	if aid, ok := result["audit_id"]; ok && aid != nil {
		auditPart = fmt.Sprintf(" (audit #%v)", aid)
	}
	_, _ = fmt.Fprintf(opts.Stdout, "Gate %s %sd by %s%s.\n",
		stringField(result, "gate_id", targetID), decision, actorLabel, auditPart)
	return ExitOK
}

// ---------------------------------------------------------------------------
// ao attach (workstream OR session SSE + interactive steer)
// ---------------------------------------------------------------------------

func runAttachCmd(ctx context.Context, args []string, g *globalFlags, opts Options) int {
	fs := flag.NewFlagSet("ao attach", flag.ContinueOnError)
	fs.SetOutput(opts.Stderr)
	g.register(fs)
	var (
		steer       string
		promptText  string
		interrupt   bool
		lastEventID string
		readOnly    bool
		noFollow    bool
		sessionMode bool
	)
	fs.StringVar(&steer, "steer", "", "send a steering message to the session")
	fs.StringVar(&promptText, "prompt", "", "send a prompt message to the session")
	fs.BoolVar(&interrupt, "interrupt", false, "send an interrupt command and exit")
	fs.StringVar(&lastEventID, "last-event-id", "", "resume SSE stream from this Last-Event-ID")
	fs.BoolVar(&readOnly, "read-only", false, "stream events without accepting stdin steering")
	fs.BoolVar(&noFollow, "no-follow", false, "do not follow SSE events after sending a command")
	fs.BoolVar(&sessionMode, "session", false, "attach to an interactive session (/api/v1/sessions/{id}) instead of a workstream")
	if err := parseFlagsInterspersed(fs, args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fs.Usage()
			return ExitOK
		}
		return ExitUsage
	}
	if fs.NArg() < 1 {
		_, _ = fmt.Fprintln(opts.Stderr, "ao: attach requires a workstream_id or session_id")
		return ExitUsage
	}
	targetID := fs.Arg(0)

	client, project, code := newClientFromFlags(ctx, g, opts)
	if code != ExitOK {
		return code
	}

	sendCmd := func(cctx context.Context, cmd map[string]any) (map[string]any, error) {
		if sessionMode {
			return client.SendSessionCommand(cctx, targetID, cmd)
		}
		return client.SendWorkstreamCommand(cctx, targetID, cmd, project)
	}

	if interrupt {
		resp, err := sendCmd(ctx, map[string]any{"op": "interrupt"})
		if err != nil {
			return handleClientError(err, opts.Stderr)
		}
		if g.JSON {
			_ = writeJSON(opts.Stdout, map[string]any{"workstream_id": targetID, "op": "interrupt", "response": resp})
		} else {
			_, _ = fmt.Fprintf(opts.Stdout, "Sent interrupt to %s.\n", targetID)
		}
		return ExitOK
	}

	if promptText != "" {
		resp, err := sendCmd(ctx, map[string]any{"op": "prompt", "text": promptText})
		if err != nil {
			return handleClientError(err, opts.Stderr)
		}
		if noFollow {
			if g.JSON {
				_ = writeJSON(opts.Stdout, map[string]any{"workstream_id": targetID, "op": "prompt", "response": resp})
			} else {
				_, _ = fmt.Fprintf(opts.Stdout, "Sent prompt to %s.\n", targetID)
			}
			return ExitOK
		}
	}

	if steer != "" {
		resp, err := sendCmd(ctx, map[string]any{"op": "steer", "text": steer})
		if err != nil {
			return handleClientError(err, opts.Stderr)
		}
		if noFollow {
			if g.JSON {
				_ = writeJSON(opts.Stdout, map[string]any{"workstream_id": targetID, "op": "steer", "response": resp})
			} else {
				_, _ = fmt.Fprintf(opts.Stdout, "Sent steer to %s.\n", targetID)
			}
			return ExitOK
		}
	}

	streamCtx, cancelStream := context.WithCancel(ctx)
	defer cancelStream()

	var (
		inputErrMu sync.Mutex
		inputErr   error
		inputDone  chan struct{}
	)

	if !readOnly && opts.Stdin != nil && shouldReadAttachStdin(opts) {
		inputDone = make(chan struct{})
		go func() {
			defer close(inputDone)
			br := bufio.NewReader(opts.Stdin)
			for {
				line, err := br.ReadString('\n')
				if line != "" {
					action, cmd, ok := ParseAttachInput(line)
					if ok {
						if action == "detach" {
							cancelStream()
							return
						}
						if cmd != nil {
							if _, serr := sendCmd(streamCtx, cmd); serr != nil {
								if !errors.Is(serr, context.Canceled) {
									inputErrMu.Lock()
									inputErr = serr
									inputErrMu.Unlock()
									cancelStream()
								}
								return
							}
							if !g.JSON {
								_, _ = fmt.Fprintf(opts.Stderr, "[ao] sent %v to %s\n", cmd["op"], targetID)
							}
						}
					}
				}
				if err != nil {
					return
				}
				if streamCtx.Err() != nil {
					return
				}
			}
		}()
	}

	handleEvent := func(ev SSEEvent) error {
		if g.JSON {
			var idVal any
			if ev.ID != "" {
				idVal = ev.ID
			}
			_ = writeCompactJSON(opts.Stdout, map[string]any{"id": idVal, "event": ev.Event, "data": ev.Data})
		} else {
			_, _ = fmt.Fprintln(opts.Stdout, FormatSSEEvent(ev))
		}
		if ev.Event == "ended" {
			return ErrStopStream
		}
		return nil
	}

	var streamErr error
	if sessionMode {
		streamErr = client.StreamSessionEvents(streamCtx, targetID, lastEventID, !noFollow, handleEvent)
	} else {
		streamErr = client.StreamWorkstreamEvents(streamCtx, targetID, lastEventID, project, handleEvent)
	}

	if inputDone != nil && opts.ExplicitStdin && ctx.Err() == nil {
		<-inputDone
	}
	cancelStream()

	inputErrMu.Lock()
	iErr := inputErr
	inputErrMu.Unlock()
	if iErr != nil {
		return handleClientError(iErr, opts.Stderr)
	}

	if errors.Is(ctx.Err(), context.Canceled) {
		if !readOnly {
			intCtx, intCancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
			defer intCancel()
			if _, err := sendCmd(intCtx, map[string]any{"op": "interrupt"}); err != nil {
				_, _ = fmt.Fprintf(opts.Stderr, "[ao] detached (interrupt failed: %v)\n", err)
			} else {
				_, _ = fmt.Fprintf(opts.Stderr, "[ao] sent interrupt to %s; detached\n", targetID)
			}
		} else {
			_, _ = fmt.Fprintf(opts.Stderr, "[ao] detached from %s\n", targetID)
		}
		return ExitInterrupted
	}

	if streamErr != nil && !errors.Is(streamErr, context.Canceled) {
		return handleClientError(streamErr, opts.Stderr)
	}
	return ExitOK
}

func shouldReadAttachStdin(opts Options) bool {
	if opts.ExplicitStdin {
		return true
	}
	if f, ok := opts.Stdin.(*os.File); ok {
		if info, err := f.Stat(); err == nil {
			return (info.Mode() & os.ModeCharDevice) != 0
		}
	}
	return false
}

// ---------------------------------------------------------------------------
// ao session
// ---------------------------------------------------------------------------

func runSessionCmd(ctx context.Context, args []string, g *globalFlags, opts Options) int {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" {
		_, _ = fmt.Fprintln(opts.Stderr, "usage: ao session {create,list,get,checkpoint,diff,apply,stop,delete,grant,attach,models} [flags]")
		if len(args) == 0 {
			return ExitUsage
		}
		return ExitOK
	}
	action := args[0]
	rest := args[1:]

	switch action {
	case "create", "new", "start":
		fs := flag.NewFlagSet("ao session create", flag.ContinueOnError)
		fs.SetOutput(opts.Stderr)
		g.register(fs)
		var (
			profile      string
			workspaceURI string
			localDir     string
			bindings     stringSliceFlag
			model        string
			nested       *bool
			idleTimeout  optionalIntFlag
			scopes       stringSliceFlag
		)
		fs.StringVar(&profile, "profile", "standard", "session profile name (default: standard)")
		fs.StringVar(&workspaceURI, "workspace", "", "primary workspace URI (git://, scratch://, or files://)")
		fs.StringVar(&localDir, "local", "", "pack and seed a local Host-RO directory into the sandbox (Tier 1 snapshot)")
		fs.Var(&bindings, "binding", "workspace binding URI[:MODE[:MOUNT]] (repeatable)")
		fs.StringVar(&model, "model", "", "initial model identifier")
		fs.Var(&boolTargetFlag{target: &nested, value: true}, "nested", "request nested smolvm sandbox")
		fs.Var(&boolTargetFlag{target: &nested, value: false}, "no-nested", "force non-nested gVisor warm pool")
		fs.Var(&idleTimeout, "idle-timeout", "idle hibernation timeout in seconds")
		fs.Var(&scopes, "scope", "requested external scope (repeatable)")
		if err := parseFlagsInterspersed(fs, rest); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				fs.Usage()
				return ExitOK
			}
			return ExitUsage
		}
		var parsedBindings []map[string]any
		for _, b := range bindings {
			pb, err := ParseBindingArg(b)
			if err != nil {
				_, _ = fmt.Fprintf(opts.Stderr, "ao: %v\n", err)
				return ExitUsage
			}
			parsedBindings = append(parsedBindings, pb)
		}
		client, _, code := newClientFromFlags(ctx, g, opts)
		if code != ExitOK {
			return code
		}
		req := CreateSessionRequest{
			Profile:         profile,
			WorkspaceURI:    workspaceURI,
			Bindings:        parsedBindings,
			Model:           model,
			Nested:          nested,
			RequestedScopes: scopes,
		}
		if strings.TrimSpace(localDir) != "" {
			synced, serr := client.SyncLocalWorkspaceSnapshot(ctx, localDir)
			if serr != nil {
				return handleClientError(serr, opts.Stderr)
			}
			if req.WorkspaceURI == "" {
				req.WorkspaceURI = synced.WorkspaceURI
			}
			req.SeedCheckpointRef = synced.SnapshotRef
			req.Metadata = map[string]any{
				"local_workspace_path": synced.RootDir,
				"workspace_tier":       "remote-snapshot",
			}
		}
		if idleTimeout.set {
			v := idleTimeout.val
			req.IdleTimeoutSeconds = &v
		}
		data, err := client.CreateSession(ctx, req)
		if err != nil {
			return handleClientError(err, opts.Stderr)
		}
		if g.JSON {
			_ = writeJSON(opts.Stdout, data)
		} else {
			s, _ := data["session"].(map[string]any)
			if s == nil {
				s = data
			}
			_, _ = fmt.Fprintf(opts.Stdout, "Created session %s (profile=%s, backend=%s, status=%s, workspace=%s)\n",
				stringField(s, "id", "-"), stringField(s, "profile", "-"), stringField(s, "backend", "-"),
				stringField(s, "status", "-"), stringField(s, "workspace_uri", "-"))
		}
		return ExitOK

	case "list", "ls":
		fs := flag.NewFlagSet("ao session list", flag.ContinueOnError)
		fs.SetOutput(opts.Stderr)
		g.register(fs)
		var (
			status     string
			profile    string
			includeAll bool
		)
		fs.StringVar(&status, "status", "", "filter by status")
		fs.StringVar(&profile, "profile", "", "filter by profile")
		fs.BoolVar(&includeAll, "all", false, "include all users' sessions (approver only)")
		if err := parseFlagsInterspersed(fs, rest); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				fs.Usage()
				return ExitOK
			}
			return ExitUsage
		}
		client, _, code := newClientFromFlags(ctx, g, opts)
		if code != ExitOK {
			return code
		}
		data, err := client.ListSessions(ctx, status, profile, includeAll)
		if err != nil {
			return handleClientError(err, opts.Stderr)
		}
		if g.JSON {
			_ = writeJSON(opts.Stdout, data)
		} else {
			_, _ = fmt.Fprintln(opts.Stdout, FormatSessionsTable(toMapSlice(data["sessions"])))
		}
		return ExitOK

	case "get", "show", "inspect":
		fs := flag.NewFlagSet("ao session get", flag.ContinueOnError)
		fs.SetOutput(opts.Stderr)
		g.register(fs)
		if err := parseFlagsInterspersed(fs, rest); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				fs.Usage()
				return ExitOK
			}
			return ExitUsage
		}
		if fs.NArg() < 1 {
			_, _ = fmt.Fprintln(opts.Stderr, "ao: session get requires a session_id")
			return ExitUsage
		}
		client, _, code := newClientFromFlags(ctx, g, opts)
		if code != ExitOK {
			return code
		}
		data, err := client.GetSession(ctx, fs.Arg(0))
		if err != nil {
			return handleClientError(err, opts.Stderr)
		}
		if g.JSON {
			_ = writeJSON(opts.Stdout, data)
		} else {
			s, _ := data["session"].(map[string]any)
			if s == nil {
				s = data
			}
			_, _ = fmt.Fprintf(opts.Stdout, "Session %s: status=%s profile=%s backend=%s model=%s workspace=%s\n",
				stringField(s, "id", "-"), stringField(s, "status", "-"), stringField(s, "profile", "-"),
				stringField(s, "backend", "-"), stringField(s, "model", "-"), stringField(s, "workspace_uri", "-"))
		}
		return ExitOK

	case "checkpoint":
		fs := flag.NewFlagSet("ao session checkpoint", flag.ContinueOnError)
		fs.SetOutput(opts.Stderr)
		g.register(fs)
		var hibernate bool
		fs.BoolVar(&hibernate, "hibernate", false, "hibernate the sandbox after checkpointing")
		if err := parseFlagsInterspersed(fs, rest); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				fs.Usage()
				return ExitOK
			}
			return ExitUsage
		}
		if fs.NArg() < 1 {
			_, _ = fmt.Fprintln(opts.Stderr, "ao: session checkpoint requires a session_id")
			return ExitUsage
		}
		sid := fs.Arg(0)
		client, _, code := newClientFromFlags(ctx, g, opts)
		if code != ExitOK {
			return code
		}
		data, err := client.CheckpointSession(ctx, sid, hibernate)
		if err != nil {
			return handleClientError(err, opts.Stderr)
		}
		if g.JSON {
			_ = writeJSON(opts.Stdout, data)
		} else {
			state := "checkpointed"
			if hib, _ := data["hibernated"].(bool); hib {
				state = "hibernated"
			}
			_, _ = fmt.Fprintf(opts.Stdout, "Session %s %s (checkpoint=%s).\n", sid, state, stringField(data, "checkpoint_ref", "-"))
		}
		return ExitOK

	case "stop":
		fs := flag.NewFlagSet("ao session stop", flag.ContinueOnError)
		fs.SetOutput(opts.Stderr)
		g.register(fs)
		var reason string
		fs.StringVar(&reason, "reason", "", "reason for stopping")
		if err := parseFlagsInterspersed(fs, rest); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				fs.Usage()
				return ExitOK
			}
			return ExitUsage
		}
		if fs.NArg() < 1 {
			_, _ = fmt.Fprintln(opts.Stderr, "ao: session stop requires a session_id")
			return ExitUsage
		}
		sid := fs.Arg(0)
		client, _, code := newClientFromFlags(ctx, g, opts)
		if code != ExitOK {
			return code
		}
		data, err := client.StopSession(ctx, sid, reason)
		if err != nil {
			return handleClientError(err, opts.Stderr)
		}
		if g.JSON {
			_ = writeJSON(opts.Stdout, data)
		} else {
			_, _ = fmt.Fprintf(opts.Stdout, "Stopped session %s.\n", sid)
		}
		return ExitOK

	case "delete", "rm":
		fs := flag.NewFlagSet("ao session delete", flag.ContinueOnError)
		fs.SetOutput(opts.Stderr)
		g.register(fs)
		if err := parseFlagsInterspersed(fs, rest); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				fs.Usage()
				return ExitOK
			}
			return ExitUsage
		}
		if fs.NArg() < 1 {
			_, _ = fmt.Fprintln(opts.Stderr, "ao: session delete requires a session_id")
			return ExitUsage
		}
		sid := fs.Arg(0)
		client, _, code := newClientFromFlags(ctx, g, opts)
		if code != ExitOK {
			return code
		}
		data, err := client.DeleteSession(ctx, sid)
		if err != nil {
			return handleClientError(err, opts.Stderr)
		}
		if g.JSON {
			_ = writeJSON(opts.Stdout, data)
		} else {
			_, _ = fmt.Fprintf(opts.Stdout, "Deleted session %s.\n", sid)
		}
		return ExitOK

	case "grant":
		fs := flag.NewFlagSet("ao session grant", flag.ContinueOnError)
		fs.SetOutput(opts.Stderr)
		g.register(fs)
		var (
			kind   string
			target string
			ttl    int
			reason string
		)
		fs.StringVar(&kind, "kind", "scope", "grant kind (scope, path, permission)")
		fs.StringVar(&target, "target", "", "scope name or protected path to grant (required)")
		fs.IntVar(&ttl, "ttl", 900, "grant lifetime in seconds (default: 900)")
		fs.StringVar(&reason, "reason", "", "audit reason for the grant")
		if err := parseFlagsInterspersed(fs, rest); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				fs.Usage()
				return ExitOK
			}
			return ExitUsage
		}
		if fs.NArg() < 1 {
			_, _ = fmt.Fprintln(opts.Stderr, "ao: session grant requires a session_id")
			return ExitUsage
		}
		if target == "" {
			_, _ = fmt.Fprintln(opts.Stderr, "ao: session grant requires --target")
			return ExitUsage
		}
		if !slices.Contains([]string{"scope", "path", "permission"}, kind) {
			_, _ = fmt.Fprintf(opts.Stderr, "ao: invalid --kind %q\n", kind)
			return ExitUsage
		}
		sid := fs.Arg(0)
		client, _, code := newClientFromFlags(ctx, g, opts)
		if code != ExitOK {
			return code
		}
		data, err := client.GrantSession(ctx, sid, kind, target, ttl, reason)
		if err != nil {
			return handleClientError(err, opts.Stderr)
		}
		if g.JSON {
			_ = writeJSON(opts.Stdout, data)
		} else {
			gr, _ := data["grant"].(map[string]any)
			_, _ = fmt.Fprintf(opts.Stdout, "Granted %s %q on %s (id=%s).\n",
				stringField(gr, "grant_kind", kind), stringField(gr, "target", target), sid, stringField(gr, "id", "-"))
		}
		return ExitOK

	case "attach":
		fs := flag.NewFlagSet("ao session attach", flag.ContinueOnError)
		fs.SetOutput(opts.Stderr)
		g.register(fs)
		var (
			promptText  string
			steer       string
			interrupt   bool
			lastEventID string
			noFollow    bool
		)
		fs.StringVar(&promptText, "prompt", "", "send a human prompt directly")
		fs.StringVar(&steer, "steer", "", "send a steer message")
		fs.BoolVar(&interrupt, "interrupt", false, "cancel the active turn")
		fs.StringVar(&lastEventID, "last-event-id", "", "resume SSE events after sequence id")
		fs.BoolVar(&noFollow, "no-follow", false, "replay existing events without following live updates")
		if err := parseFlagsInterspersed(fs, rest); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				fs.Usage()
				return ExitOK
			}
			return ExitUsage
		}
		if fs.NArg() < 1 {
			_, _ = fmt.Fprintln(opts.Stderr, "ao: session attach requires a session_id")
			return ExitUsage
		}
		sid := fs.Arg(0)
		client, _, code := newClientFromFlags(ctx, g, opts)
		if code != ExitOK {
			return code
		}
		if interrupt {
			resp, err := client.SendSessionCommand(ctx, sid, map[string]any{"op": "interrupt"})
			if err != nil {
				return handleClientError(err, opts.Stderr)
			}
			if g.JSON {
				_ = writeJSON(opts.Stdout, resp)
			} else {
				_, _ = fmt.Fprintf(opts.Stdout, "Cancelled turn on %s.\n", sid)
			}
			return ExitOK
		}
		if promptText != "" {
			resp, err := client.SendSessionCommand(ctx, sid, map[string]any{"op": "prompt", "text": promptText})
			if err != nil {
				return handleClientError(err, opts.Stderr)
			}
			if g.JSON {
				_ = writeJSON(opts.Stdout, resp)
			} else {
				_, _ = fmt.Fprintf(opts.Stdout, "Prompt completed on %s.\n", sid)
			}
			if noFollow {
				return ExitOK
			}
		}
		if steer != "" {
			resp, err := client.SendSessionCommand(ctx, sid, map[string]any{"op": "steer", "text": steer})
			if err != nil {
				return handleClientError(err, opts.Stderr)
			}
			if noFollow {
				if g.JSON {
					_ = writeJSON(opts.Stdout, resp)
				} else {
					_, _ = fmt.Fprintf(opts.Stdout, "Sent steer to %s.\n", sid)
				}
				return ExitOK
			}
		}
		err := client.StreamSessionEvents(ctx, sid, lastEventID, !noFollow, func(ev SSEEvent) error {
			if g.JSON {
				var idVal any
				if ev.ID != "" {
					idVal = ev.ID
				}
				_ = writeCompactJSON(opts.Stdout, map[string]any{"id": idVal, "event": ev.Event, "data": ev.Data})
			} else {
				_, _ = fmt.Fprintln(opts.Stdout, FormatSSEEvent(ev))
			}
			if ev.Event == "ended" {
				return ErrStopStream
			}
			return nil
		})
		if err != nil && !errors.Is(err, context.Canceled) {
			return handleClientError(err, opts.Stderr)
		}
		if errors.Is(ctx.Err(), context.Canceled) {
			return ExitInterrupted
		}
		return ExitOK

	case "models":
		fs := flag.NewFlagSet("ao session models", flag.ContinueOnError)
		fs.SetOutput(opts.Stderr)
		g.register(fs)
		var profile string
		fs.StringVar(&profile, "profile", "", "optional session profile filter")
		if err := parseFlagsInterspersed(fs, rest); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				fs.Usage()
				return ExitOK
			}
			return ExitUsage
		}
		client, _, code := newClientFromFlags(ctx, g, opts)
		if code != ExitOK {
			return code
		}
		data, err := client.ListModels(ctx, profile)
		if err != nil {
			return handleClientError(err, opts.Stderr)
		}
		if g.JSON {
			_ = writeJSON(opts.Stdout, data)
		} else {
			models := toMapSlice(data["models"])
			if len(models) == 0 {
				_, _ = fmt.Fprintln(opts.Stdout, "No models available.")
			} else {
				rows := make([][]string, 0, len(models))
				for _, m := range models {
					rows = append(rows, []string{
						stringField(m, "id", "-"),
						stringField(m, "provider", "-"),
						stringField(m, "scope", "-"),
						stringField(m, "billing_mode", "-"),
					})
				}
				_, _ = fmt.Fprintln(opts.Stdout, FormatTable([]string{"MODEL", "PROVIDER", "SCOPE", "BILLING"}, rows))
			}
		}
		return ExitOK

	case "diff", "apply":
		isApply := action == "apply"
		fs := flag.NewFlagSet("ao session "+action, flag.ContinueOnError)
		fs.SetOutput(opts.Stderr)
		g.register(fs)
		var (
			dir          string
			statOnly     bool
			noCheckpoint bool
			yes          bool
		)
		fs.StringVar(&dir, "dir", "", "host workspace directory to compare/apply against (defaults to session local_workspace_path or cwd)")
		fs.BoolVar(&noCheckpoint, "no-checkpoint", false, "use the session's existing checkpoint_ref without triggering a fresh checkpoint")
		if isApply {
			fs.BoolVar(&yes, "yes", false, "apply changes without interactive confirmation")
		} else {
			fs.BoolVar(&statOnly, "stat", false, "show only changed file paths without line diffs")
		}
		if err := parseFlagsInterspersed(fs, rest); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				fs.Usage()
				return ExitOK
			}
			return ExitUsage
		}
		if fs.NArg() < 1 {
			_, _ = fmt.Fprintf(opts.Stderr, "ao: session %s requires a session_id\n", action)
			return ExitUsage
		}
		sid := fs.Arg(0)
		client, _, code := newClientFromFlags(ctx, g, opts)
		if code != ExitOK {
			return code
		}
		sessResp, err := client.GetSession(ctx, sid)
		if err != nil {
			return handleClientError(err, opts.Stderr)
		}
		sessMap, _ := sessResp["session"].(map[string]any)
		if sessMap == nil {
			sessMap = sessResp
		}
		// Fail closed: never trust server-returned metadata.local_workspace_path
		// as a host write/delete target when --dir is omitted; default strictly
		// to the current working directory.
		if strings.TrimSpace(dir) == "" {
			dir = "."
		}
		ckptRef := stringField(sessMap, "checkpoint_ref", "")
		if !noCheckpoint {
			ckptResp, cerr := client.CheckpointSession(ctx, sid, false)
			if cerr != nil {
				return handleClientError(cerr, opts.Stderr)
			}
			if ref := stringField(ckptResp, "checkpoint_ref", ""); ref != "" {
				ckptRef = ref
			}
		}
		if ckptRef == "" {
			_, _ = fmt.Fprintf(opts.Stderr, "ao: session %s has no checkpoint_ref to %s\n", sid, action)
			return ExitError
		}
		var maxCompBytes, maxUncompBytes int64
		if cfgLoaded, _, _, cfgRC := loadClientConfigOrReport(g, opts); cfgRC == ExitOK {
			if wsCfg, werr := ResolveWorkspaceConfig("", 0, 0, "", opts.Env, cfgLoaded); werr == nil {
				var caps WorkspaceCapabilities
				if fetched, cerr := client.GetWorkspaceCapabilities(ctx, wsCfg.HostID); cerr == nil {
					caps = fetched
				}
				maxUncompBytes, maxCompBytes = resolveEffectiveTier1Limits(wsCfg, caps)
			}
		}
		archive, err := client.DownloadWorkspaceSnapshot(ctx, ckptRef, maxCompBytes)
		if err != nil {
			return handleClientError(err, opts.Stderr)
		}
		diff, err := DiffWorkspaceSnapshotWithLimit(ctx, dir, archive, maxUncompBytes)
		if err != nil {
			_, _ = fmt.Fprintf(opts.Stderr, "ao: compute workspace diff: %v\n", err)
			return ExitError
		}
		if !isApply {
			if g.JSON {
				entries := make([]map[string]any, 0, len(diff.Entries))
				for _, e := range diff.Entries {
					entries = append(entries, map[string]any{
						"path":   e.Path,
						"status": e.Status,
					})
				}
				if werr := writeJSON(opts.Stdout, map[string]any{
					"session_id":     sid,
					"checkpoint_ref": ckptRef,
					"host_dir":       diff.HostDir,
					"changes":        entries,
				}); werr != nil {
					_, _ = fmt.Fprintf(opts.Stderr, "ao: write diff output: %v\n", werr)
					return ExitError
				}
			} else {
				_, _ = io.WriteString(opts.Stdout, FormatWorkspaceDiff(diff, statOnly))
			}
			return ExitOK
		}
		if len(diff.Entries) == 0 {
			if g.JSON {
				if werr := writeJSON(opts.Stdout, map[string]any{"session_id": sid, "checkpoint_ref": ckptRef, "applied": 0}); werr != nil {
					_, _ = fmt.Fprintf(opts.Stderr, "ao: write apply output: %v\n", werr)
					return ExitError
				}
			} else {
				_, _ = fmt.Fprintln(opts.Stdout, "No changes to apply.")
			}
			return ExitOK
		}
		if !yes {
			_, _ = io.WriteString(opts.Stderr, FormatWorkspaceDiff(diff, true))
			_, _ = fmt.Fprintf(opts.Stderr, "Apply %d change(s) to %s? [y/N]: ", len(diff.Entries), diff.HostDir)
			br := bufio.NewReader(opts.Stdin)
			ans, rerr := br.ReadString('\n')
			if rerr != nil && !errors.Is(rerr, io.EOF) {
				_, _ = fmt.Fprintf(opts.Stderr, "ao: read confirmation: %v\n", rerr)
				return ExitError
			}
			ans = strings.ToLower(strings.TrimSpace(ans))
			if ans != "y" && ans != "yes" {
				_, _ = fmt.Fprintln(opts.Stderr, "Aborted.")
				return ExitOK
			}
		}
		added, modified, deleted, err := ApplyWorkspaceDiff(diff)
		if err != nil {
			_, _ = fmt.Fprintf(opts.Stderr, "ao: apply workspace diff: %v\n", err)
			return ExitError
		}
		if g.JSON {
			if werr := writeJSON(opts.Stdout, map[string]any{
				"session_id":     sid,
				"checkpoint_ref": ckptRef,
				"host_dir":       diff.HostDir,
				"added":          added,
				"modified":       modified,
				"deleted":        deleted,
			}); werr != nil {
				_, _ = fmt.Fprintf(opts.Stderr, "ao: write apply summary: %v\n", werr)
				return ExitError
			}
		} else {
			_, _ = fmt.Fprintf(opts.Stdout, "Applied changes to %s (added=%d, modified=%d, deleted=%d).\n", diff.HostDir, added, modified, deleted)
		}
		return ExitOK

	default:
		_, _ = fmt.Fprintf(opts.Stderr, "ao: unsupported session action %q\n", action)
		return ExitUsage
	}
}

// ---------------------------------------------------------------------------
// ao auth
// ---------------------------------------------------------------------------

func runAuthCmd(ctx context.Context, args []string, g *globalFlags, opts Options) int {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" {
		_, _ = fmt.Fprintln(opts.Stderr, "usage: ao auth {connect,revoke,status} [flags]")
		if len(args) == 0 {
			return ExitUsage
		}
		return ExitOK
	}
	action := args[0]
	rest := args[1:]

	switch action {
	case "connect":
		fs := flag.NewFlagSet("ao auth connect", flag.ContinueOnError)
		fs.SetOutput(opts.Stderr)
		g.register(fs)
		var (
			credential      string
			credentialFile  string
			credentialDir   string
			account         string
			optInAutonomous bool
			scopes          stringSliceFlag
		)
		fs.StringVar(&credential, "credential", "", "provider credential/token (prefer --credential-file)")
		fs.StringVar(&credentialFile, "credential-file", "", "file holding the provider credential")
		fs.StringVar(&credentialDir, "dir", "", "directory of credential files (e.g. ~/.gemini/antigravity) to bundle into OpenBao custody")
		fs.StringVar(&account, "account", "", "optional account label")
		fs.BoolVar(&optInAutonomous, "opt-in-autonomous", false, "opt in to delegated autonomous use")
		fs.Var(&scopes, "scope", "scope tag (repeatable)")
		if err := parseFlagsInterspersed(fs, rest); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				fs.Usage()
				return ExitOK
			}
			return ExitUsage
		}
		if fs.NArg() < 1 {
			_, _ = fmt.Fprintln(opts.Stderr, "ao: auth connect requires a provider name")
			return ExitUsage
		}
		provider := strings.ToLower(strings.TrimSpace(fs.Arg(0)))
		cfg, _, _, cfgRC := loadClientConfigOrReport(g, opts)
		if cfgRC != ExitOK {
			return cfgRC
		}
		provCfg := lookupAuthProviderConfig(cfg, provider)
		if strings.TrimSpace(account) == "" && strings.TrimSpace(provCfg.Account) != "" {
			account = strings.TrimSpace(provCfg.Account)
		}
		if !optInAutonomous && provCfg.OptInAutonomous {
			optInAutonomous = true
		}
		if len(scopes) == 0 && len(provCfg.Scopes) > 0 {
			scopes = append(scopes, provCfg.Scopes...)
		}
		if strings.TrimSpace(credentialFile) == "" && strings.TrimSpace(provCfg.CredentialFile) != "" {
			credentialFile = strings.TrimSpace(provCfg.CredentialFile)
		}
		if strings.TrimSpace(credentialDir) == "" && strings.TrimSpace(provCfg.CredentialDir) != "" {
			credentialDir = strings.TrimSpace(provCfg.CredentialDir)
		}

		cred, credSource, err := resolveAuthConnectCredential(ctx, provider, credential, credentialFile, provCfg, opts)
		if err != nil {
			_, _ = fmt.Fprintf(opts.Stderr, "ao: %v\n", err)
			return ExitUsage
		}
		var files map[string]string
		if strings.TrimSpace(credentialDir) != "" {
			var dirErr error
			files, dirErr = loadCredentialFilesDir(credentialDir, opts.Env)
			if dirErr != nil {
				_, _ = fmt.Fprintf(opts.Stderr, "ao: cannot read credential directory %s: %v\n", credentialDir, dirErr)
				return ExitUsage
			}
		}
		if cred == "" && len(files) == 0 {
			_, _ = fmt.Fprintf(opts.Stderr, "ao: no credential found for %s (set auth_providers.%s in %s, export the provider token env var, or run interactively to enter it)\n",
				provider, provider, DefaultConfigPath(opts.Env))
			return ExitUsage
		}
		if credSource != "" && !g.JSON {
			_, _ = fmt.Fprintf(opts.Stderr, "ao: using %s credential from %s\n", provider, credSource)
		}
		client, _, code := newClientFromFlags(ctx, g, opts)
		if code != ExitOK {
			return code
		}
		data, err := client.ConnectAuthProviderWithFiles(ctx, provider, cred, account, optInAutonomous, scopes, files, nil)
		if err != nil {
			return handleClientError(err, opts.Stderr)
		}
		if g.JSON {
			_ = writeJSON(opts.Stdout, data)
		} else {
			conn, _ := data["connection"].(map[string]any)
			_, _ = fmt.Fprintf(opts.Stdout, "Connected provider %s (status=%s).\n",
				stringField(conn, "provider", provider), stringField(conn, "status", "connected"))
		}
		return ExitOK

	case "revoke":
		fs := flag.NewFlagSet("ao auth revoke", flag.ContinueOnError)
		fs.SetOutput(opts.Stderr)
		g.register(fs)
		if err := parseFlagsInterspersed(fs, rest); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				fs.Usage()
				return ExitOK
			}
			return ExitUsage
		}
		if fs.NArg() < 1 {
			_, _ = fmt.Fprintln(opts.Stderr, "ao: auth revoke requires a provider name")
			return ExitUsage
		}
		provider := fs.Arg(0)
		client, _, code := newClientFromFlags(ctx, g, opts)
		if code != ExitOK {
			return code
		}
		data, err := client.RevokeAuthProvider(ctx, provider)
		if err != nil {
			return handleClientError(err, opts.Stderr)
		}
		if g.JSON {
			_ = writeJSON(opts.Stdout, data)
		} else {
			_, _ = fmt.Fprintf(opts.Stdout, "Revoked provider %s.\n", provider)
		}
		return ExitOK

	case "status", "list":
		fs := flag.NewFlagSet("ao auth status", flag.ContinueOnError)
		fs.SetOutput(opts.Stderr)
		g.register(fs)
		var includeRevoked bool
		fs.BoolVar(&includeRevoked, "all", false, "include revoked connections")
		if err := parseFlagsInterspersed(fs, rest); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				fs.Usage()
				return ExitOK
			}
			return ExitUsage
		}
		client, _, code := newClientFromFlags(ctx, g, opts)
		if code != ExitOK {
			return code
		}
		data, err := client.ListAuthProviders(ctx, includeRevoked)
		if err != nil {
			return handleClientError(err, opts.Stderr)
		}
		if g.JSON {
			_ = writeJSON(opts.Stdout, data)
		} else {
			provs := toMapSlice(data["providers"])
			if len(provs) == 0 {
				_, _ = fmt.Fprintln(opts.Stdout, "No connected providers.")
			} else {
				rows := make([][]string, 0, len(provs))
				for _, p := range provs {
					auto := "no"
					if optIn, _ := p["opt_in_autonomous"].(bool); optIn {
						auto = "yes"
					}
					rows = append(rows, []string{
						stringField(p, "provider", "-"),
						stringField(p, "status", "-"),
						stringField(p, "account", "-"),
						auto,
					})
				}
				_, _ = fmt.Fprintln(opts.Stdout, FormatTable([]string{"PROVIDER", "STATUS", "ACCOUNT", "AUTONOMOUS"}, rows))
			}
		}
		return ExitOK

	default:
		_, _ = fmt.Fprintf(opts.Stderr, "ao: unsupported auth action %q\n", action)
		return ExitUsage
	}
}

// ---------------------------------------------------------------------------
// ao acp-proxy & ao mcp-serve
// ---------------------------------------------------------------------------

func runACPProxyCmd(ctx context.Context, args []string, g *globalFlags, opts Options) int {
	fs := flag.NewFlagSet("ao acp-proxy", flag.ContinueOnError)
	fs.SetOutput(opts.Stderr)
	g.register(fs)
	var (
		wsURLFlag            string
		forgeAccessFlag      string
		forgeRepoFlags       stringSliceFlag
		workspaceTierFlag    string
		tier1MaxUncompMBFlag int64
		tier1MaxCompMBFlag   int64
		workspaceHostIDFlag  string
	)
	fs.StringVar(&wsURLFlag, "ws-url", "", "explicit ws(s)://.../api/v1/acp URL (default: derived from --url)")
	fs.StringVar(&forgeAccessFlag, "forge-access", "", "zero-credential GitHub egress mode for auto-detected origin repo (off, read, write; default: config.yml forge_access or off)")
	fs.Var(&forgeRepoFlags, "forge-repo", "grant zero-credential GitHub egress to owner/repo[:read|write] (repeatable)")
	fs.StringVar(&workspaceTierFlag, "workspace-tier", "", "workspace tier selection: auto, remote, or local (default: config.yml workspace.tier or auto)")
	fs.Int64Var(&tier1MaxUncompMBFlag, "tier1-max-uncompressed-mb", 0, "override Tier 1 uncompressed snapshot cutoff in MiB (0 = server/config default)")
	fs.Int64Var(&tier1MaxCompMBFlag, "tier1-max-compressed-mb", 0, "override Tier 1 compressed snapshot cutoff in MiB (0 = server/config default)")
	fs.StringVar(&workspaceHostIDFlag, "host-id", "", "local workstation host_id for Tier 2 local smolvm CoW affinity (default: config.yml or hostname)")
	if err := parseFlagsInterspersed(fs, args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fs.Usage()
			return ExitOK
		}
		return ExitUsage
	}

	cfg, _, _, rc := loadClientConfigOrReport(g, opts)
	if rc != ExitOK {
		return rc
	}
	auth, rc := resolveClientAuth(ctx, g, opts)
	if rc != ExitOK {
		return rc
	}
	token, cookie, extraHeaders := auth.Token, auth.Cookie, auth.Headers

	rawTarget := strings.TrimSpace(firstNonEmpty(
		wsURLFlag,
		opts.Env("AO_ACP_WS_URL"),
		resolveBaseURLWithConfig(g, opts.Env, cfg),
	))
	if rawTarget == "" {
		_, _ = fmt.Fprintln(opts.Stderr, "ao: --ws-url or control_plane_url in ~/.config/ao/config.yml (or AO_URL / --url) is required for `ao acp-proxy`")
		return ExitUsage
	}
	wsURL, err := DeriveACPWSURL(rawTarget)
	if err != nil {
		_, _ = fmt.Fprintf(opts.Stderr, "ao: %v\n", err)
		return ExitUsage
	}

	hdrs := http.Header{}
	for k, v := range extraHeaders {
		hdrs.Set(k, v)
	}
	if token != "" {
		hdrs.Set("Authorization", "Bearer "+token)
	}
	if cookie != "" {
		hdrs.Add("Cookie", "workbench_session="+cookie)
	}

	forgeAccess, err := resolveForgeAccess(forgeAccessFlag, opts.Env, cfg)
	if err != nil {
		_, _ = fmt.Fprintf(opts.Stderr, "ao: %v\n", err)
		return ExitUsage
	}
	explicitForgeRepos, err := ParseForgeRepoFlags(forgeRepoFlags, forgeAccess)
	if err != nil {
		_, _ = fmt.Fprintf(opts.Stderr, "ao: %v\n", err)
		return ExitUsage
	}
	wsCfg, err := ResolveWorkspaceConfig(workspaceTierFlag, tier1MaxUncompMBFlag, tier1MaxCompMBFlag, workspaceHostIDFlag, opts.Env, cfg)
	if err != nil {
		_, _ = fmt.Fprintf(opts.Stderr, "ao: %v\n", err)
		return ExitUsage
	}

	var frameTransformer func(ctx context.Context, line string) (string, error)
	if httpBase := deriveHTTPBaseURL(resolveBaseURLWithConfig(g, opts.Env, cfg), wsURL); httpBase != "" {
		if snapClient, cerr := NewControlPlaneClient(ClientConfig{
			BaseURL: httpBase,
			Token:   secret.New(token),
			Cookie:  cookie,
			Headers: extraHeaders,
			Timeout: max(resolveTimeoutWithConfig(g, cfg), 60*time.Second),
		}); cerr == nil {
			frameTransformer = newACPProxyLocalWorkspaceTransformerWithOptions(snapClient, forgeAccess, explicitForgeRepos, wsCfg)
		}
	}

	err = RunACPProxy(ctx, ACPProxyOptions{
		WSURL:                wsURL,
		Headers:              hdrs,
		Secrets:              []string{token, cookie},
		Timeout:              resolveTimeoutWithConfig(g, cfg),
		DrainTimeout:         opts.DrainTimeout,
		Stdin:                opts.Stdin,
		Stdout:               opts.Stdout,
		TransformClientFrame: frameTransformer,
	})
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return ExitInterrupted
		}
		var statusErr *WSStatusError
		if errors.As(err, &statusErr) && (statusErr.StatusCode == http.StatusUnauthorized || statusErr.StatusCode == http.StatusForbidden) {
			_, _ = fmt.Fprintf(opts.Stderr, "ao: acp-proxy connection failed: %s\n", Redact(err.Error(), token, cookie))
			return ExitAuth
		}
		_, _ = fmt.Fprintf(opts.Stderr, "ao: acp-proxy connection failed: %s\n", Redact(err.Error(), token, cookie))
		return ExitError
	}
	return ExitOK
}

func runMCPServeCmd(ctx context.Context, args []string, g *globalFlags, opts Options) int {
	fs := flag.NewFlagSet("ao mcp-serve", flag.ContinueOnError)
	fs.SetOutput(opts.Stderr)
	g.register(fs)
	var (
		transport    string
		workbenchURL string
	)
	fs.StringVar(&transport, "transport", "stdio", "MCP transport mode (stdio)")
	fs.StringVar(&workbenchURL, "workbench-url", "", "alias for --url (compatibility with workbench mcp-serve)")
	if err := parseFlagsInterspersed(fs, args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fs.Usage()
			return ExitOK
		}
		return ExitUsage
	}
	if strings.ToLower(strings.TrimSpace(transport)) != "stdio" {
		_, _ = fmt.Fprintf(opts.Stderr, "ao: mcp-serve only supports --transport stdio (got %q)\n", transport)
		return ExitUsage
	}

	cfg, _, _, rc := loadClientConfigOrReport(g, opts)
	if rc != ExitOK {
		return rc
	}

	targetURL := strings.TrimSpace(firstNonEmpty(
		workbenchURL,
		resolveBaseURLWithConfig(g, opts.Env, cfg),
	))
	if targetURL == "" {
		_, _ = fmt.Fprintln(opts.Stderr, "ao: mcp-serve requires control_plane_url in ~/.config/ao/config.yml (or AO_URL / --url)")
		return ExitUsage
	}

	auth, rc := resolveClientAuth(ctx, g, opts)
	if rc != ExitOK {
		return rc
	}
	token, cookie, extraHeaders := auth.Token, auth.Cookie, auth.Headers

	flagCopy := *g
	flagCopy.Headers = append([]string(nil), g.Headers...)
	var authMu sync.Mutex
	resolveAuth := func(rctx context.Context) (resolvedClientAuth, error) {
		authMu.Lock()
		defer authMu.Unlock()
		res, code := resolveClientAuth(rctx, &flagCopy, opts)
		if code != ExitOK {
			return resolvedClientAuth{}, errors.New("failed to resolve client auth")
		}
		return res, nil
	}

	timeout := resolveTimeoutWithConfig(g, cfg)
	if !g.TimeoutSet && cfg.TimeoutSeconds <= 0 {
		timeout = 30 * time.Second
	}

	err := RunMCPStdioBridge(ctx, MCPBridgeOptions{
		URL:         targetURL,
		Token:       secret.New(token),
		Cookie:      cookie,
		Headers:     extraHeaders,
		ResolveAuth: resolveAuth,
		Timeout:     timeout,
		HTTPClient:  opts.HTTPClient,
		Stdin:       opts.Stdin,
		Stdout:      opts.Stdout,
	})
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return ExitInterrupted
		}
		_, _ = fmt.Fprintf(opts.Stderr, "ao: mcp-serve: %s\n", Redact(err.Error(), token, cookie))
		return ExitError
	}
	return ExitOK
}
