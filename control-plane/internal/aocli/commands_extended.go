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

	cfg, _, _, rc := loadClientConfigOrReport(g, opts)
	if rc != ExitOK {
		return rc
	}
	credsPath := resolveCredentialsPathWithConfig(opts.Env, g.CredentialsFile, cfg)
	baseURL := resolveBaseURLWithConfig(g, opts.Env, cfg)

	serverLoggedOut := false
	serverErr := ""
	if baseURL != "" {
		savedURL := g.URL
		g.URL = baseURL
		client, _, rc := newClientFromFlags(ctx, g, opts)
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
		var (
			status    string
			workclass string
			repo      string
			limit     int
			persisted bool
			planKey   string
			kind      string
		)
		fs.StringVar(&status, "status", "", "filter by workstream status")
		fs.StringVar(&workclass, "workclass", "", "filter remote tasks by WorkClass ID")
		fs.StringVar(&repo, "repo", "", "filter remote tasks by repository")
		fs.IntVar(&limit, "limit", 0, "maximum remote tasks to return")
		fs.BoolVar(&persisted, "persisted", false, "list all persisted ledger workstreams via GET /api/v1/workstreams")
		fs.StringVar(&planKey, "plan-key", "", "filter persisted workstreams by plan_key (requires --persisted)")
		fs.StringVar(&kind, "kind", "", "filter persisted workstreams by kind (requires --persisted)")
		if err := parseFlagsInterspersed(fs, subArgs); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				fs.Usage()
				return ExitOK
			}
			return ExitUsage
		}
		client, project, rc := newClientFromFlags(ctx, g, opts)
		if rc != ExitOK {
			return rc
		}
		var (
			res map[string]any
			err error
		)
		if persisted {
			q := url.Values{}
			if status != "" {
				q.Set("status", status)
			}
			if project != "" {
				q.Set("project", project)
			}
			if planKey != "" {
				q.Set("plan_key", planKey)
			}
			if kind != "" {
				q.Set("kind", kind)
			}
			res, err = client.ListPersistedWorkstreams(ctx, q)
		} else {
			q := url.Values{}
			if status != "" {
				q.Set("status", status)
			}
			if project != "" {
				q.Set("project", project)
			}
			if workclass != "" {
				q.Set("workclass", workclass)
			}
			if repo != "" {
				q.Set("repo", repo)
			}
			if limit > 0 {
				q.Set("limit", fmt.Sprintf("%d", limit))
			}
			res, err = client.ListRemoteTasks(ctx, q)
		}
		if err != nil {
			return handleClientError(err, opts.Stderr)
		}
		if g.JSON {
			_ = writeJSON(opts.Stdout, res)
			return ExitOK
		}
		if persisted {
			items := toMapSlice(res["workstreams"])
			if len(items) == 0 {
				_, _ = fmt.Fprintln(opts.Stdout, "No workstreams found.")
				return ExitOK
			}
			for _, ws := range items {
				meta, _ := ws["metadata"].(map[string]any)
				wcID := stringField(meta, "workclass_id", stringField(ws, "kind", "-"))
				title := stringField(meta, "title", stringField(ws, "repository", "-"))
				_, _ = fmt.Fprintf(opts.Stdout, "%s\t%s\t%s\t%s\n",
					stringField(ws, "id", "-"),
					stringField(ws, "status", "-"),
					wcID,
					title,
				)
			}
			return ExitOK
		}
		items := toMapSlice(res["tasks"])
		if len(items) == 0 {
			_, _ = fmt.Fprintln(opts.Stdout, "No workstreams found.")
			return ExitOK
		}
		for _, task := range items {
			id := stringField(task, "task_id", stringField(task, "workstream_id", "-"))
			_, _ = fmt.Fprintf(opts.Stdout, "%s\t%s\t%s\t%s\n",
				id,
				stringField(task, "status", "-"),
				stringField(task, "workclass_id", "-"),
				stringField(task, "title", "-"),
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
			_, _ = fmt.Fprintln(opts.Stderr, "ao: workstream get requires <task-id>")
			return ExitUsage
		}
		client, _, rc := newClientFromFlags(ctx, g, opts)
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
			title        string
			prompt       string
			description  string
			workclass    string
			workflowName string
			repo         string
			branch       string
			planKey      string
			deployEnv    string
		)
		fs.StringVar(&title, "title", "", "workstream task title")
		fs.StringVar(&prompt, "prompt", "", "workstream task prompt")
		fs.StringVar(&description, "description", "", "workstream description")
		fs.StringVar(&workclass, "workclass", "", "WorkClass ID")
		fs.StringVar(&workflowName, "workflow-name", "", "explicit workflow name bound to the WorkClass")
		fs.StringVar(&repo, "repo", "", "target repository (owner/name)")
		fs.StringVar(&branch, "branch", "", "target branch")
		fs.StringVar(&planKey, "plan-key", "", "optional plan key")
		fs.StringVar(&deployEnv, "deploy-env", "", "optional deploy environment")
		if err := parseFlagsInterspersed(fs, subArgs); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				fs.Usage()
				return ExitOK
			}
			return ExitUsage
		}
		if strings.TrimSpace(title) == "" && strings.TrimSpace(prompt) == "" && fs.NArg() > 0 {
			title = strings.Join(fs.Args(), " ")
		}
		if strings.TrimSpace(title) == "" && strings.TrimSpace(prompt) == "" {
			_, _ = fmt.Fprintln(opts.Stderr, "ao: workstream create requires --title or --prompt")
			return ExitUsage
		}
		client, project, rc := newClientFromFlags(ctx, g, opts)
		if rc != ExitOK {
			return rc
		}
		payload := map[string]any{}
		if strings.TrimSpace(title) != "" {
			payload["title"] = strings.TrimSpace(title)
		}
		if strings.TrimSpace(prompt) != "" {
			payload["prompt"] = strings.TrimSpace(prompt)
		}
		if description != "" {
			payload["description"] = description
		}
		if workclass != "" {
			payload["workclass"] = workclass
		}
		if workflowName != "" {
			payload["workflow_name"] = workflowName
		}
		if repo != "" {
			payload["repo"] = repo
		}
		if branch != "" {
			payload["branch"] = branch
		}
		if project != "" {
			payload["project"] = project
		}
		if planKey != "" {
			payload["plan_key"] = planKey
		}
		if deployEnv != "" {
			payload["deploy_env"] = deployEnv
		}
		res, err := client.CreateWorkstream(ctx, payload)
		if err != nil {
			return handleClientError(err, opts.Stderr)
		}
		if g.JSON {
			_ = writeJSON(opts.Stdout, res)
		} else {
			id := stringField(res, "task_id", stringField(res, "workstream_id", stringField(res, "id", "-")))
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
			_, _ = fmt.Fprintln(opts.Stderr, "ao: workstream cancel requires <task-id>")
			return ExitUsage
		}
		client, _, rc := newClientFromFlags(ctx, g, opts)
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
		addUSD       float64
		addTokens    int64
		resetRunaway bool
		reason       string
	)
	fs.StringVar(&job, "job", "", "target job ID")
	fs.StringVar(&workstreamID, "workstream", "", "target workstream ID")
	fs.Float64Var(&addUSD, "add-usd", 0, "additional USD budget headroom")
	fs.Int64Var(&addTokens, "add-tokens", 0, "additional token budget headroom")
	fs.BoolVar(&resetRunaway, "reset-runaway", false, "clear runaway loop lock")
	fs.StringVar(&reason, "reason", "", "audit reason for the budget override (required)")

	if err := parseFlagsInterspersed(fs, args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fs.Usage()
			return ExitOK
		}
		return ExitUsage
	}

	job = strings.TrimSpace(job)
	workstreamID = strings.TrimSpace(workstreamID)
	if (job == "" && workstreamID == "") || (job != "" && workstreamID != "") {
		_, _ = fmt.Fprintln(opts.Stderr, "ao: budget-override requires exactly one of --job or --workstream")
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

	client, project, rc := newClientFromFlags(ctx, g, opts)
	if rc != ExitOK {
		return rc
	}
	payload := map[string]any{
		"reason": strings.TrimSpace(reason),
	}
	if job != "" {
		payload["job"] = job
	}
	if workstreamID != "" {
		payload["workstream_id"] = workstreamID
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
// ao catalog <flows|workclasses|projects|repos|quotas> <list|get|create|set|update|delete>
// ---------------------------------------------------------------------------

func readCatalogJSONPayload(rawData, file, resource, action string, opts Options) (map[string]any, int) {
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
			return nil, ExitUsage
		}
	default:
		_, _ = fmt.Fprintf(opts.Stderr, "ao: catalog %s %s requires --data <json> or --file <path>\n", resource, action)
		return nil, ExitUsage
	}
	var payload map[string]any
	if err := json.Unmarshal(payloadBytes, &payload); err != nil || payload == nil {
		_, _ = fmt.Fprintf(opts.Stderr, "ao: catalog %s %s payload must be a valid JSON object\n", resource, action)
		return nil, ExitUsage
	}
	return payload, ExitOK
}

func runCatalogCmd(ctx context.Context, args []string, g *globalFlags, opts Options) int {
	if len(args) < 2 || args[0] == "-h" || args[0] == "--help" {
		_, _ = fmt.Fprintln(opts.Stderr, "Usage: ao catalog <flows|workclasses|projects|repos|quotas|provider-routes> <list|get|create|set|update|delete> [flags] [args]")
		if len(args) > 0 && (args[0] == "-h" || args[0] == "--help") {
			return ExitOK
		}
		return ExitUsage
	}
	resource := args[0]
	action := args[1]
	subArgs := args[2:]

	spec, ok := catalogResourceEndpoints(resource)
	if !ok {
		_, _ = fmt.Fprintf(opts.Stderr, "ao: unknown catalog resource %q (expected flows, workclasses, projects, repos, quotas, provider-routes)\n", resource)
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
		client, _, rc := newClientFromFlags(ctx, g, opts)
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
		if !spec.supportsGet {
			_, _ = fmt.Fprintf(opts.Stderr, "ao: catalog %s does not support action %q\n", resource, action)
			return ExitUsage
		}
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
		client, _, rc := newClientFromFlags(ctx, g, opts)
		if rc != ExitOK {
			return rc
		}
		res, err := client.GetCatalog(ctx, resource, fs.Arg(0))
		if err != nil {
			return handleClientError(err, opts.Stderr)
		}
		_ = writeJSON(opts.Stdout, res)
		return ExitOK

	case "create", "set":
		if action == "set" && spec.createMethod != "PUT" {
			_, _ = fmt.Fprintf(opts.Stderr, "ao: catalog %s does not support action %q (use create or update)\n", resource, action)
			return ExitUsage
		}
		fs := flag.NewFlagSet("ao catalog "+resource+" "+action, flag.ContinueOnError)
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
		payload, rc := readCatalogJSONPayload(rawData, file, resource, action, opts)
		if rc != ExitOK {
			return rc
		}
		client, _, rc := newClientFromFlags(ctx, g, opts)
		if rc != ExitOK {
			return rc
		}
		res, err := client.CreateCatalog(ctx, resource, payload)
		if err != nil {
			return handleClientError(err, opts.Stderr)
		}
		_ = writeJSON(opts.Stdout, res)
		return ExitOK

	case "update":
		if !spec.supportsPutID {
			_, _ = fmt.Fprintf(opts.Stderr, "ao: catalog %s does not support action %q\n", resource, action)
			return ExitUsage
		}
		fs := flag.NewFlagSet("ao catalog "+resource+" update", flag.ContinueOnError)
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
		if fs.NArg() < 1 {
			_, _ = fmt.Fprintf(opts.Stderr, "ao: catalog %s update requires <id>\n", resource)
			return ExitUsage
		}
		payload, rc := readCatalogJSONPayload(rawData, file, resource, action, opts)
		if rc != ExitOK {
			return rc
		}
		client, _, rc := newClientFromFlags(ctx, g, opts)
		if rc != ExitOK {
			return rc
		}
		res, err := client.UpdateCatalog(ctx, resource, fs.Arg(0), payload)
		if err != nil {
			return handleClientError(err, opts.Stderr)
		}
		_ = writeJSON(opts.Stdout, res)
		return ExitOK

	case "delete":
		if !spec.supportsDel {
			_, _ = fmt.Fprintf(opts.Stderr, "ao: catalog %s does not support action %q\n", resource, action)
			return ExitUsage
		}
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
		client, _, rc := newClientFromFlags(ctx, g, opts)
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
		_, _ = fmt.Fprintf(opts.Stderr, "ao: unknown catalog action %q (expected list, get, create, set, update, delete)\n", action)
		return ExitUsage
	}
}
