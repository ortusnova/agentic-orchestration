package aocli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"go.yaml.in/yaml/v4"
)

// ---------------------------------------------------------------------------
// ao tenant <list|create|members>
// ---------------------------------------------------------------------------

func runTenantCmd(ctx context.Context, args []string, g *globalFlags, opts Options) int {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" {
		_, _ = fmt.Fprintln(opts.Stderr, "Usage: ao tenant <list|create|members> [flags] [args]")
		if len(args) > 0 {
			return ExitOK
		}
		return ExitUsage
	}
	sub := args[0]
	subArgs := args[1:]

	switch sub {
	case "list", "ls":
		fs := flag.NewFlagSet("ao tenant list", flag.ContinueOnError)
		fs.SetOutput(opts.Stderr)
		g.register(fs)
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
		res, err := client.ListTenants(ctx)
		if err != nil {
			return handleClientError(err, opts.Stderr)
		}
		if g.JSON {
			_ = writeJSON(opts.Stdout, res)
			return ExitOK
		}
		items := toMapSlice(res["tenants"])
		if len(items) == 0 {
			_, _ = fmt.Fprintln(opts.Stdout, "No accessible tenants found.")
			return ExitOK
		}
		rows := make([][]string, 0, len(items))
		active := stringField(res, "active_tenant", "")
		for _, t := range items {
			id := stringField(t, "id", "-")
			marker := ""
			if id == active {
				marker = "*"
			}
			rows = append(rows, []string{
				id + marker,
				stringField(t, "slug", "-"),
				stringField(t, "name", "-"),
				stringField(t, "status", "-"),
			})
		}
		_, _ = fmt.Fprintln(opts.Stdout, FormatTable([]string{"ID", "SLUG", "NAME", "STATUS"}, rows))
		return ExitOK

	case "create", "upsert":
		fs := flag.NewFlagSet("ao tenant create", flag.ContinueOnError)
		fs.SetOutput(opts.Stderr)
		g.register(fs)
		var (
			id     string
			slug   string
			name   string
			status string
		)
		fs.StringVar(&id, "id", "", "tenant ID (required)")
		fs.StringVar(&slug, "slug", "", "tenant slug (defaults to --id)")
		fs.StringVar(&name, "name", "", "display name (defaults to --slug)")
		fs.StringVar(&status, "status", "active", "tenant status (active or suspended)")
		if err := parseFlagsInterspersed(fs, subArgs); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				fs.Usage()
				return ExitOK
			}
			return ExitUsage
		}
		if strings.TrimSpace(id) == "" && fs.NArg() > 0 {
			id = fs.Arg(0)
		}
		if strings.TrimSpace(id) == "" {
			_, _ = fmt.Fprintln(opts.Stderr, "ao: tenant create requires --id <tenant-id>")
			return ExitUsage
		}
		client, _, rc := newClientFromFlags(ctx, g, opts)
		if rc != ExitOK {
			return rc
		}
		payload := map[string]any{
			"id":     strings.TrimSpace(id),
			"slug":   strings.TrimSpace(slug),
			"name":   strings.TrimSpace(name),
			"status": strings.TrimSpace(status),
		}
		res, err := client.UpsertTenant(ctx, payload)
		if err != nil {
			return handleClientError(err, opts.Stderr)
		}
		if g.JSON {
			_ = writeJSON(opts.Stdout, res)
		} else {
			tObj, _ := res["tenant"].(map[string]any)
			_, _ = fmt.Fprintf(opts.Stdout, "Saved tenant %s (%s, status=%s)\n",
				stringField(tObj, "id", id), stringField(tObj, "name", "-"), stringField(tObj, "status", status))
		}
		return ExitOK

	case "members", "memberships":
		return runTenantMembersCmd(ctx, subArgs, g, opts)

	default:
		_, _ = fmt.Fprintf(opts.Stderr, "ao: unknown tenant subcommand %q (expected list, create, members)\n", sub)
		return ExitUsage
	}
}

func runTenantMembersCmd(ctx context.Context, args []string, g *globalFlags, opts Options) int {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" {
		_, _ = fmt.Fprintln(opts.Stderr, "Usage: ao tenant members <list|add|remove> <tenant-id> [flags]")
		if len(args) > 0 {
			return ExitOK
		}
		return ExitUsage
	}
	action := args[0]
	rest := args[1:]

	switch action {
	case "list", "ls":
		fs := flag.NewFlagSet("ao tenant members list", flag.ContinueOnError)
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
			_, _ = fmt.Fprintln(opts.Stderr, "ao: tenant members list requires <tenant-id>")
			return ExitUsage
		}
		client, _, rc := newClientFromFlags(ctx, g, opts)
		if rc != ExitOK {
			return rc
		}
		res, err := client.ListTenantMemberships(ctx, fs.Arg(0))
		if err != nil {
			return handleClientError(err, opts.Stderr)
		}
		if g.JSON {
			_ = writeJSON(opts.Stdout, res)
			return ExitOK
		}
		items := toMapSlice(res["memberships"])
		if len(items) == 0 {
			_, _ = fmt.Fprintln(opts.Stdout, "No memberships found.")
			return ExitOK
		}
		rows := make([][]string, 0, len(items))
		for _, m := range items {
			roles := extractAnyStringSlice(m["roles"])
			rows = append(rows, []string{
				stringField(m, "issuer", "-"),
				stringField(m, "subject", "-"),
				strings.Join(roles, ","),
			})
		}
		_, _ = fmt.Fprintln(opts.Stdout, FormatTable([]string{"ISSUER", "SUBJECT", "ROLES"}, rows))
		return ExitOK

	case "add", "set", "upsert":
		fs := flag.NewFlagSet("ao tenant members add", flag.ContinueOnError)
		fs.SetOutput(opts.Stderr)
		g.register(fs)
		var (
			issuer   string
			subject  string
			rolesCSV string
		)
		fs.StringVar(&issuer, "issuer", "", "OIDC issuer URL (required)")
		fs.StringVar(&subject, "subject", "", "OIDC subject ID (required)")
		fs.StringVar(&rolesCSV, "roles", "operator", "comma-separated roles (operator,planner,approver)")
		if err := parseFlagsInterspersed(fs, rest); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				fs.Usage()
				return ExitOK
			}
			return ExitUsage
		}
		if fs.NArg() < 1 {
			_, _ = fmt.Fprintln(opts.Stderr, "ao: tenant members add requires <tenant-id>")
			return ExitUsage
		}
		if strings.TrimSpace(issuer) == "" || strings.TrimSpace(subject) == "" {
			_, _ = fmt.Fprintln(opts.Stderr, "ao: tenant members add requires --issuer and --subject")
			return ExitUsage
		}
		var roles []string
		for part := range strings.SplitSeq(rolesCSV, ",") {
			if r := strings.TrimSpace(part); r != "" {
				roles = append(roles, r)
			}
		}
		client, _, rc := newClientFromFlags(ctx, g, opts)
		if rc != ExitOK {
			return rc
		}
		res, err := client.UpsertTenantMembership(ctx, fs.Arg(0), strings.TrimSpace(issuer), strings.TrimSpace(subject), roles)
		if err != nil {
			return handleClientError(err, opts.Stderr)
		}
		if g.JSON {
			_ = writeJSON(opts.Stdout, res)
		} else {
			_, _ = fmt.Fprintf(opts.Stdout, "Granted %s roles [%s] on tenant %s\n", subject, strings.Join(roles, ","), fs.Arg(0))
		}
		return ExitOK

	case "remove", "rm", "delete":
		fs := flag.NewFlagSet("ao tenant members remove", flag.ContinueOnError)
		fs.SetOutput(opts.Stderr)
		g.register(fs)
		var (
			issuer  string
			subject string
		)
		fs.StringVar(&issuer, "issuer", "", "OIDC issuer URL (required)")
		fs.StringVar(&subject, "subject", "", "OIDC subject ID (required)")
		if err := parseFlagsInterspersed(fs, rest); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				fs.Usage()
				return ExitOK
			}
			return ExitUsage
		}
		if fs.NArg() < 1 {
			_, _ = fmt.Fprintln(opts.Stderr, "ao: tenant members remove requires <tenant-id>")
			return ExitUsage
		}
		if strings.TrimSpace(issuer) == "" || strings.TrimSpace(subject) == "" {
			_, _ = fmt.Fprintln(opts.Stderr, "ao: tenant members remove requires --issuer and --subject")
			return ExitUsage
		}
		client, _, rc := newClientFromFlags(ctx, g, opts)
		if rc != ExitOK {
			return rc
		}
		res, err := client.DeleteTenantMembership(ctx, fs.Arg(0), strings.TrimSpace(issuer), strings.TrimSpace(subject))
		if err != nil {
			return handleClientError(err, opts.Stderr)
		}
		if g.JSON {
			_ = writeJSON(opts.Stdout, res)
		} else {
			_, _ = fmt.Fprintf(opts.Stdout, "Removed membership %s from tenant %s\n", subject, fs.Arg(0))
		}
		return ExitOK

	default:
		_, _ = fmt.Fprintf(opts.Stderr, "ao: unknown tenant members action %q (expected list, add, remove)\n", action)
		return ExitUsage
	}
}

// ---------------------------------------------------------------------------
// ao onboard <status|bootstrap>
// ---------------------------------------------------------------------------

func runOnboardCmd(ctx context.Context, args []string, g *globalFlags, opts Options) int {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" {
		_, _ = fmt.Fprintln(opts.Stderr, "Usage: ao onboard <status|bootstrap> [flags]")
		if len(args) > 0 {
			return ExitOK
		}
		return ExitUsage
	}
	sub := args[0]
	subArgs := args[1:]

	switch sub {
	case "status":
		fs := flag.NewFlagSet("ao onboard status", flag.ContinueOnError)
		fs.SetOutput(opts.Stderr)
		g.register(fs)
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
		res, err := client.OnboardingStatus(ctx)
		if err != nil {
			return handleClientError(err, opts.Stderr)
		}
		if g.JSON {
			_ = writeJSON(opts.Stdout, res)
			return ExitOK
		}
		steps := toMapSlice(res["steps"])
		rows := make([][]string, 0, len(steps))
		for _, s := range steps {
			rows = append(rows, []string{
				strings.ToUpper(stringField(s, "status", "-")),
				stringField(s, "id", "-"),
				stringField(s, "detail", "-"),
			})
		}
		ready, _ := res["ready"].(bool)
		_, _ = fmt.Fprintf(opts.Stdout, "Tenant: %s  Ready: %v\n", stringField(res, "tenant_id", "-"), ready)
		_, _ = fmt.Fprintln(opts.Stdout, FormatTable([]string{"STATUS", "STEP", "DETAIL"}, rows))
		return ExitOK

	case "bootstrap", "apply":
		fs := flag.NewFlagSet("ao onboard bootstrap", flag.ContinueOnError)
		fs.SetOutput(opts.Stderr)
		g.register(fs)
		var (
			file    string
			rawData string
		)
		fs.StringVar(&file, "file", "", "path to YAML or JSON onboarding manifest")
		fs.StringVar(&rawData, "data", "", "inline JSON onboarding payload")
		if err := parseFlagsInterspersed(fs, subArgs); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				fs.Usage()
				return ExitOK
			}
			return ExitUsage
		}
		payload, rc := loadOnboardingManifest(rawData, file, opts)
		if rc != ExitOK {
			return rc
		}
		client, _, rc := newClientFromFlags(ctx, g, opts)
		if rc != ExitOK {
			return rc
		}
		res, err := client.BootstrapOnboarding(ctx, payload)
		if err != nil {
			return handleClientError(err, opts.Stderr)
		}
		if g.JSON {
			_ = writeJSON(opts.Stdout, res)
			return ExitOK
		}
		st, _ := res["status"].(map[string]any)
		_, _ = fmt.Fprintf(opts.Stdout, "Bootstrapped tenant %s (ready=%v, projects=%v, repos=%v, memberships=%v)\n",
			stringField(res, "tenant_id", "-"),
			st["ready"],
			st["projects_count"],
			st["repositories_count"],
			st["memberships_count"],
		)
		return ExitOK

	default:
		_, _ = fmt.Fprintf(opts.Stderr, "ao: unknown onboard subcommand %q (expected status, bootstrap)\n", sub)
		return ExitUsage
	}
}

func loadOnboardingManifest(rawData, file string, opts Options) (map[string]any, int) {
	var raw []byte
	switch {
	case strings.TrimSpace(rawData) != "":
		raw = []byte(rawData)
	case strings.TrimSpace(file) != "":
		var err error
		// #nosec G304 -- operator-supplied manifest path
		raw, err = os.ReadFile(filepath.Clean(ExpandHome(file, opts.Env)))
		if err != nil {
			_, _ = fmt.Fprintf(opts.Stderr, "ao: cannot read %s: %v\n", file, err)
			return nil, ExitUsage
		}
	default:
		_, _ = fmt.Fprintln(opts.Stderr, "ao: onboard bootstrap requires --file <manifest.yaml|json> or --data <json>")
		return nil, ExitUsage
	}
	var payload map[string]any
	if err := json.Unmarshal(raw, &payload); err == nil && payload != nil {
		return payload, ExitOK
	}
	if err := yaml.Unmarshal(raw, &payload); err != nil || payload == nil {
		_, _ = fmt.Fprintf(opts.Stderr, "ao: onboarding manifest must be valid YAML or JSON object: %v\n", err)
		return nil, ExitUsage
	}
	return payload, ExitOK
}

// Client methods for tenant & onboarding APIs.

func (c *ControlPlaneClient) ListTenants(ctx context.Context) (map[string]any, error) {
	return c.doJSON(ctx, http.MethodGet, "/api/v1/tenants", nil, nil)
}

func (c *ControlPlaneClient) UpsertTenant(ctx context.Context, payload map[string]any) (map[string]any, error) {
	return c.doJSON(ctx, http.MethodPost, "/api/v1/tenants", nil, payload)
}

func (c *ControlPlaneClient) ListTenantMemberships(ctx context.Context, tenantID string) (map[string]any, error) {
	return c.doJSON(ctx, http.MethodGet, "/api/v1/tenants/"+url.PathEscape(tenantID)+"/memberships", nil, nil)
}

func (c *ControlPlaneClient) UpsertTenantMembership(ctx context.Context, tenantID, issuer, subject string, roles []string) (map[string]any, error) {
	return c.doJSON(ctx, http.MethodPost, "/api/v1/tenants/"+url.PathEscape(tenantID)+"/memberships", nil, map[string]any{
		"issuer":  issuer,
		"subject": subject,
		"roles":   roles,
	})
}

func (c *ControlPlaneClient) DeleteTenantMembership(ctx context.Context, tenantID, issuer, subject string) (map[string]any, error) {
	q := url.Values{}
	q.Set("issuer", issuer)
	q.Set("subject", subject)
	return c.doJSON(ctx, http.MethodDelete, "/api/v1/tenants/"+url.PathEscape(tenantID)+"/memberships", q, nil)
}

func (c *ControlPlaneClient) BootstrapOnboarding(ctx context.Context, payload map[string]any) (map[string]any, error) {
	return c.doJSON(ctx, http.MethodPost, "/api/v1/onboarding/bootstrap", nil, payload)
}
