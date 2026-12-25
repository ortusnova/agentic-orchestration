package aocli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
)

// ---------------------------------------------------------------------------
// ao logout
// ---------------------------------------------------------------------------

func runLogoutCmd(ctx context.Context, args []string, g *globalFlags, opts Options) int {
	fs := flag.NewFlagSet("ao logout", flag.ContinueOnError)
	fs.SetOutput(opts.Stderr)
	g.register(fs)

	if err := parseFlagsInterspersed(fs, args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fs.Usage()
			return ExitOK
		}
		return ExitUsage
	}

	credsPath := resolveCredentialsPath(opts.Env, g.CredentialsFile)
	stored, _ := LoadCredentials(credsPath)

	baseURL := resolveBaseURL(g, opts.Env)
	if baseURL == "" {
		baseURL = strings.TrimRight(strings.TrimSpace(stored.ControlPlaneURL), "/")
	}

	serverLoggedOut := false
	serverErr := ""
	if baseURL != "" {
		savedURL := g.URL
		g.URL = baseURL
		client, _, rc := newClientFromFlags(g, opts)
		g.URL = savedURL
		if rc == ExitOK && client != nil {
			if _, err := client.Logout(ctx); err != nil {
				serverErr = err.Error()
			} else {
				serverLoggedOut = true
			}
		}
	}

	removed, err := RemoveCredentials(credsPath)
	if err != nil {
		_, _ = fmt.Fprintf(opts.Stderr, "ao: failed to remove credentials %s: %v\n", credsPath, err)
		return ExitError
	}

	res := map[string]any{
		"logged_out":          true,
		"credentials_removed": removed,
		"credentials_file":    credsPath,
		"server_logged_out":   serverLoggedOut,
	}
	if serverErr != "" {
		res["server_warning"] = serverErr
	}

	if g.JSON {
		_ = writeJSON(opts.Stdout, res)
	} else {
		if removed {
			_, _ = fmt.Fprintf(opts.Stdout, "Signed out and removed credentials (%s).\n", credsPath)
		} else {
			_, _ = fmt.Fprintln(opts.Stdout, "Signed out (no local credentials file found).")
		}
		if serverErr != "" {
			_, _ = fmt.Fprintf(opts.Stderr, "ao: warning: remote /api/logout failed: %s\n", serverErr)
		}
	}
	return ExitOK
}

// ---------------------------------------------------------------------------
// ao workstream (list, get, create, cancel)
// ---------------------------------------------------------------------------

func runWorkstreamCmd(ctx context.Context, args []string, g *globalFlags, opts Options) int {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" {
		_, _ = fmt.Fprintln(opts.Stderr, "Usage: ao workstream <list|get|create|cancel> [flags] [args]")
		if len(args) > 0 {
			return ExitOK
		}
		return ExitUsage
	}
	sub := args[0]
	subArgs := args[1:]

	switch sub {
	case "list":
		fs := flag.NewFlagSet("ao workstream list", flag.ContinueOnError)
		fs.SetOutput(opts.Stderr)
		g.register(fs)
		var status string
		fs.StringVar(&status, "status", "", "filter by workstream status")
		if err := parseFlagsInterspersed(fs, subArgs); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				fs.Usage()
				return ExitOK
			}
			return ExitUsage
		}
		client, project, rc := newClientFromFlags(g, opts)
		if rc != ExitOK {
			return rc
		}
		res, err := client.ListWorkstreams(ctx, status, project)
		if err != nil {
			return handleClientError(err, opts.Stderr)
		}
		if g.JSON {
			_ = writeJSON(opts.Stdout, res)
			return ExitOK
		}
		items := toMapSlice(res["workstreams"])
		if len(items) == 0 {
			_, _ = fmt.Fprintln(opts.Stdout, "No workstreams found.")
			return ExitOK
		}
		for _, ws := range items {
			_, _ = fmt.Fprintf(opts.Stdout, "%s\t%s\t%s\t%s\n",
				stringField(ws, "id", "-"),
				stringField(ws, "status", "-"),
				stringField(ws, "workclass", "-"),
				stringField(ws, "title", stringField(ws, "summary", "-")),
			)
		}
		return ExitOK

	case "get":
		fs := flag.NewFlagSet("ao workstream get", flag.ContinueOnError)
		fs.SetOutput(opts.Stderr)
		g.register(fs)
		if err := parseFlagsInterspersed(fs, subArgs); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				fs.Usage()
				return ExitOK
			}
			return ExitUsage
		}
		if fs.NArg() < 1 {
			_, _ = fmt.Fprintln(opts.Stderr, "ao: workstream get requires <workstream-id>")
			return ExitUsage
		}
		client, _, rc := newClientFromFlags(g, opts)
		if rc != ExitOK {
			return rc
		}
		res, err := client.GetWorkstream(ctx, fs.Arg(0))
		if err != nil {
			return handleClientError(err, opts.Stderr)
		}
		_ = writeJSON(opts.Stdout, res)
		return ExitOK

	case "create":
		fs := flag.NewFlagSet("ao workstream create", flag.ContinueOnError)
		fs.SetOutput(opts.Stderr)
		g.register(fs)
		var (
			title       string
			description string
			workclass   string
			flow        string
			repo        string
			goalID      string
		)
		fs.StringVar(&title, "title", "", "workstream title (required)")
		fs.StringVar(&description, "description", "", "workstream description")
		fs.StringVar(&workclass, "workclass", "", "WorkClass ID")
		fs.StringVar(&flow, "flow", "", "WorkstreamFlow ID or slug")
		fs.StringVar(&repo, "repo", "", "target repository (owner/name)")
		fs.StringVar(&goalID, "goal-id", "", "optional parent goal ID")
		if err := parseFlagsInterspersed(fs, subArgs); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				fs.Usage()
				return ExitOK
			}
			return ExitUsage
		}
		if strings.TrimSpace(title) == "" && fs.NArg() > 0 {
			title = strings.Join(fs.Args(), " ")
		}
		if strings.TrimSpace(title) == "" {
			_, _ = fmt.Fprintln(opts.Stderr, "ao: workstream create requires --title")
			return ExitUsage
		}
		client, project, rc := newClientFromFlags(g, opts)
		if rc != ExitOK {
			return rc
		}
		payload := map[string]any{"title": strings.TrimSpace(title)}
		if description != "" {
			payload["description"] = description
		}
		if workclass != "" {
			payload["workclass"] = workclass
		}
		if flow != "" {
			payload["flow"] = flow
		}
		if repo != "" {
			payload["repo"] = repo
		}
		if project != "" {
			payload["project"] = project
		}
		if goalID != "" {
			payload["goal_id"] = goalID
		}
		res, err := client.CreateWorkstream(ctx, payload)
		if err != nil {
			return handleClientError(err, opts.Stderr)
		}
		if g.JSON {
			_ = writeJSON(opts.Stdout, res)
		} else {
			id := stringField(res, "id", "")
			if wsMap, ok := res["workstream"].(map[string]any); ok && id == "" {
				id = stringField(wsMap, "id", "-")
			}
			_, _ = fmt.Fprintf(opts.Stdout, "Created workstream %s\n", id)
		}
		return ExitOK

	case "cancel":
		fs := flag.NewFlagSet("ao workstream cancel", flag.ContinueOnError)
		fs.SetOutput(opts.Stderr)
		g.register(fs)
		var reason string
		fs.StringVar(&reason, "reason", "", "cancellation reason")
		if err := parseFlagsInterspersed(fs, subArgs); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				fs.Usage()
				return ExitOK
			}
			return ExitUsage
		}
		if fs.NArg() < 1 {
			_, _ = fmt.Fprintln(opts.Stderr, "ao: workstream cancel requires <workstream-id>")
			return ExitUsage
		}
		client, _, rc := newClientFromFlags(g, opts)
		if rc != ExitOK {
			return rc
		}
		res, err := client.CancelWorkstream(ctx, fs.Arg(0), reason)
		if err != nil {
			return handleClientError(err, opts.Stderr)
		}
		if g.JSON {
			_ = writeJSON(opts.Stdout, res)
		} else {
			_, _ = fmt.Fprintf(opts.Stdout, "Cancelled workstream %s\n", fs.Arg(0))
		}
		return ExitOK

	default:
		_, _ = fmt.Fprintf(opts.Stderr, "ao: unknown workstream subcommand %q (expected list, get, create, cancel)\n", sub)
		return ExitUsage
	}
}

// ---------------------------------------------------------------------------
// ao budget-override
// ---------------------------------------------------------------------------

func runBudgetOverrideCmd(ctx context.Context, args []string, g *globalFlags, opts Options) int {
	fs := flag.NewFlagSet("ao budget-override", flag.ContinueOnError)
	fs.SetOutput(opts.Stderr)
	g.register(fs)

	var (
		job          string
		workstreamID string
		principal    string
		sessionID    string
		addUSD       float64
		addTokens    int64
		resetRunaway bool
		operator     string
		reason       string
	)
	fs.StringVar(&job, "job", "", "target job ID")
	fs.StringVar(&workstreamID, "workstream", "", "target workstream ID")
	fs.StringVar(&principal, "principal", "", "target principal")
	fs.StringVar(&sessionID, "session", "", "target session ID")
	fs.Float64Var(&addUSD, "add-usd", 0, "additional USD budget headroom")
	fs.Int64Var(&addTokens, "add-tokens", 0, "additional token budget headroom")
	fs.BoolVar(&resetRunaway, "reset-runaway", false, "clear runaway loop lock")
	fs.StringVar(&operator, "operator", "", "operator identifier (optional; server uses authenticated principal)")
	fs.StringVar(&reason, "reason", "", "audit reason for the budget override (required)")

	if err := parseFlagsInterspersed(fs, args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fs.Usage()
			return ExitOK
		}
		return ExitUsage
	}

	specified := 0
	for _, s := range []string{strings.TrimSpace(job), strings.TrimSpace(workstreamID), strings.TrimSpace(principal), strings.TrimSpace(sessionID)} {
		if s != "" {
			specified++
		}
	}
	if specified != 1 {
		_, _ = fmt.Fprintln(opts.Stderr, "ao: budget-override requires exactly one of --job, --workstream, --principal, or --session")
		return ExitUsage
	}
	if strings.TrimSpace(reason) == "" {
		_, _ = fmt.Fprintln(opts.Stderr, "ao: budget-override requires --reason")
		return ExitUsage
	}
	if addUSD < 0 || addTokens < 0 || (addUSD == 0 && addTokens == 0 && !resetRunaway) {
		_, _ = fmt.Fprintln(opts.Stderr, "ao: budget-override requires positive --add-usd, --add-tokens, or --reset-runaway")
		return ExitUsage
	}

	client, project, rc := newClientFromFlags(g, opts)
	if rc != ExitOK {
		return rc
	}
	payload := map[string]any{
		"reason": strings.TrimSpace(reason),
	}
	if job != "" {
		payload["job"] = strings.TrimSpace(job)
	}
	if workstreamID != "" {
		payload["workstream_id"] = strings.TrimSpace(workstreamID)
	}
	if principal != "" {
		payload["principal"] = strings.TrimSpace(principal)
	}
	if sessionID != "" {
		payload["session_id"] = strings.TrimSpace(sessionID)
	}
	if addUSD > 0 {
		payload["add_usd"] = addUSD
	}
	if addTokens > 0 {
		payload["add_tokens"] = addTokens
	}
	if resetRunaway {
		payload["reset_runaway"] = true
	}
	if strings.TrimSpace(operator) != "" {
		payload["operator"] = strings.TrimSpace(operator)
	}

	res, err := client.ApplyBudgetOverride(ctx, project, payload)
	if err != nil {
		return handleClientError(err, opts.Stderr)
	}
	if g.JSON {
		_ = writeJSON(opts.Stdout, res)
	} else {
		_, _ = fmt.Fprintln(opts.Stdout, "Budget override applied.")
	}
	return ExitOK
}

// ---------------------------------------------------------------------------
// ao catalog <flows|workclasses|projects|repos|quotas> <list|get|create|delete>
// ---------------------------------------------------------------------------

func runCatalogCmd(ctx context.Context, args []string, g *globalFlags, opts Options) int {
	if len(args) < 2 || args[0] == "-h" || args[0] == "--help" {
		_, _ = fmt.Fprintln(opts.Stderr, "Usage: ao catalog <flows|workclasses|projects|repos|quotas> <list|get|create|delete> [flags] [args]")
		if len(args) > 0 && (args[0] == "-h" || args[0] == "--help") {
			return ExitOK
		}
		return ExitUsage
	}
	resource := args[0]
	action := args[1]
	subArgs := args[2:]

	if _, _, ok := catalogResourceEndpoints(resource); !ok {
		_, _ = fmt.Fprintf(opts.Stderr, "ao: unknown catalog resource %q (expected flows, workclasses, projects, repos, quotas)\n", resource)
		return ExitUsage
	}

	switch action {
	case "list":
		fs := flag.NewFlagSet("ao catalog "+resource+" list", flag.ContinueOnError)
		fs.SetOutput(opts.Stderr)
		g.register(fs)
		var projectID string
		fs.StringVar(&projectID, "project-id", "", "optional project_id filter (for repos)")
		if err := parseFlagsInterspersed(fs, subArgs); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				fs.Usage()
				return ExitOK
			}
			return ExitUsage
		}
		client, _, rc := newClientFromFlags(g, opts)
		if rc != ExitOK {
			return rc
		}
		q := url.Values{}
		if projectID != "" {
			q.Set("project_id", projectID)
		}
		res, err := client.ListCatalog(ctx, resource, q)
		if err != nil {
			return handleClientError(err, opts.Stderr)
		}
		_ = writeJSON(opts.Stdout, res)
		return ExitOK

	case "get":
		fs := flag.NewFlagSet("ao catalog "+resource+" get", flag.ContinueOnError)
		fs.SetOutput(opts.Stderr)
		g.register(fs)
		if err := parseFlagsInterspersed(fs, subArgs); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				fs.Usage()
				return ExitOK
			}
			return ExitUsage
		}
		if fs.NArg() < 1 {
			_, _ = fmt.Fprintf(opts.Stderr, "ao: catalog %s get requires <id>\n", resource)
			return ExitUsage
		}
		client, _, rc := newClientFromFlags(g, opts)
		if rc != ExitOK {
			return rc
		}
		res, err := client.GetCatalog(ctx, resource, fs.Arg(0))
		if err != nil {
			return handleClientError(err, opts.Stderr)
		}
		_ = writeJSON(opts.Stdout, res)
		return ExitOK

	case "create":
		fs := flag.NewFlagSet("ao catalog "+resource+" create", flag.ContinueOnError)
		fs.SetOutput(opts.Stderr)
		g.register(fs)
		var (
			rawData string
			file    string
		)
		fs.StringVar(&rawData, "data", "", "JSON object payload for catalog resource")
		fs.StringVar(&file, "file", "", "path to JSON file containing catalog resource payload")
		if err := parseFlagsInterspersed(fs, subArgs); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				fs.Usage()
				return ExitOK
			}
			return ExitUsage
		}
		var payloadBytes []byte
		switch {
		case strings.TrimSpace(rawData) != "":
			payloadBytes = []byte(rawData)
		case strings.TrimSpace(file) != "":
			var err error
			// #nosec G304 -- operator-supplied JSON file path
			payloadBytes, err = os.ReadFile(filepath.Clean(ExpandHome(file, opts.Env)))
			if err != nil {
				_, _ = fmt.Fprintf(opts.Stderr, "ao: cannot read %s: %v\n", file, err)
				return ExitUsage
			}
		default:
			_, _ = fmt.Fprintf(opts.Stderr, "ao: catalog %s create requires --data <json> or --file <path>\n", resource)
			return ExitUsage
		}
		var payload map[string]any
		if err := json.Unmarshal(payloadBytes, &payload); err != nil || payload == nil {
			_, _ = fmt.Fprintf(opts.Stderr, "ao: catalog %s create payload must be a valid JSON object\n", resource)
			return ExitUsage
		}
		client, _, rc := newClientFromFlags(g, opts)
		if rc != ExitOK {
			return rc
		}
		res, err := client.CreateCatalog(ctx, resource, payload)
		if err != nil {
			return handleClientError(err, opts.Stderr)
		}
		_ = writeJSON(opts.Stdout, res)
		return ExitOK

	case "delete":
		fs := flag.NewFlagSet("ao catalog "+resource+" delete", flag.ContinueOnError)
		fs.SetOutput(opts.Stderr)
		g.register(fs)
		if err := parseFlagsInterspersed(fs, subArgs); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				fs.Usage()
				return ExitOK
			}
			return ExitUsage
		}
		if fs.NArg() < 1 {
			_, _ = fmt.Fprintf(opts.Stderr, "ao: catalog %s delete requires <id>\n", resource)
			return ExitUsage
		}
		client, _, rc := newClientFromFlags(g, opts)
		if rc != ExitOK {
			return rc
		}
		res, err := client.DeleteCatalog(ctx, resource, fs.Arg(0))
		if err != nil {
			return handleClientError(err, opts.Stderr)
		}
		if g.JSON {
			_ = writeJSON(opts.Stdout, res)
		} else {
			_, _ = fmt.Fprintf(opts.Stdout, "Deleted %s %s\n", resource, fs.Arg(0))
		}
		return ExitOK

	default:
		_, _ = fmt.Fprintf(opts.Stderr, "ao: unknown catalog action %q (expected list, get, create, delete)\n", action)
		return ExitUsage
	}
}
