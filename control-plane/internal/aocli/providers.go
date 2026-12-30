package aocli

import (
	"bufio"
	"context"
	"encoding/base64"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"unicode/utf8"
)

const (
	maxCredBundleFiles     = 64
	maxCredBundleFileBytes = 2 << 20
)

type supportedProviderDTO struct {
	ID              string
	Name            string
	Category        string
	Protocol        string
	BillingMode     string
	AuthKind        string
	APIKeyEnvVar    string
	DefaultBaseURL  string
	DefaultModel    string
	RequiresBaseURL bool
	SupportedScopes []string
	Description     string
	Ready           bool
}

func parseSupportedProviders(doc map[string]any) []supportedProviderDTO {
	rawList := toMapSlice(doc["providers"])
	out := make([]supportedProviderDTO, 0, len(rawList))
	for _, m := range rawList {
		reqBase, _ := m["requires_base_url"].(bool)
		ready, _ := m["ready"].(bool)
		out = append(out, supportedProviderDTO{
			ID:              stringField(m, "id", ""),
			Name:            stringField(m, "name", ""),
			Category:        stringField(m, "category", ""),
			Protocol:        stringField(m, "protocol", ""),
			BillingMode:     stringField(m, "billing_mode", "api"),
			AuthKind:        stringField(m, "auth_kind", "api_key"),
			APIKeyEnvVar:    stringField(m, "api_key_env_var", ""),
			DefaultBaseURL:  stringField(m, "default_base_url", ""),
			DefaultModel:    stringField(m, "default_model", ""),
			RequiresBaseURL: reqBase,
			SupportedScopes: extractAnyStringSlice(m["supported_scopes"]),
			Description:     stringField(m, "description", ""),
			Ready:           ready,
		})
	}
	return out
}

func useANSIColor(w io.Writer, getenv func(string) string) bool {
	if getenv != nil {
		if strings.TrimSpace(getenv("NO_COLOR")) != "" || strings.EqualFold(strings.TrimSpace(getenv("TERM")), "dumb") {
			return false
		}
	}
	f, ok := w.(*os.File)
	if !ok {
		return false
	}
	st, err := f.Stat()
	return err == nil && (st.Mode()&os.ModeCharDevice) != 0
}

func formatReadyCell(ready bool, color bool) string {
	if !ready {
		return "-"
	}
	if color {
		return "\x1b[32m✓\x1b[0m"
	}
	return "✓"
}

func providerIsReady(p supportedProviderDTO, getenv func(string) string) bool {
	if p.Ready {
		return true
	}
	if p.APIKeyEnvVar != "" && getenv != nil && strings.TrimSpace(getenv(p.APIKeyEnvVar)) != "" {
		return true
	}
	return false
}

func runProviderCmd(ctx context.Context, args []string, g *globalFlags, opts Options) int {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" {
		_, _ = fmt.Fprintln(opts.Stderr, "Usage: ao provider <list|setup> [flags]")
		if len(args) > 0 {
			return ExitOK
		}
		return ExitUsage
	}
	sub := args[0]
	rest := args[1:]
	switch sub {
	case "list", "ls":
		return runProviderListCmd(ctx, rest, g, opts)
	case "setup", "onboard", "add":
		return runProviderSetupCmd(ctx, rest, g, opts)
	default:
		_, _ = fmt.Fprintf(opts.Stderr, "ao: unknown provider subcommand %q (expected list or setup)\n", sub)
		return ExitUsage
	}
}

func runProviderListCmd(ctx context.Context, args []string, g *globalFlags, opts Options) int {
	fs := flag.NewFlagSet("ao provider list", flag.ContinueOnError)
	fs.SetOutput(opts.Stderr)
	g.register(fs)
	if err := parseFlagsInterspersed(fs, args); err != nil {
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
	res, err := client.ListSupportedProviders(ctx)
	if err != nil {
		return handleClientError(err, opts.Stderr)
	}
	providers := parseSupportedProviders(res)
	if g.JSON {
		if rawList, ok := res["providers"].([]any); ok {
			for i, item := range rawList {
				if m, ok := item.(map[string]any); ok && i < len(providers) && providerIsReady(providers[i], opts.Env) {
					m["ready"] = true
				}
			}
		}
		_ = writeJSON(opts.Stdout, res)
		return ExitOK
	}
	if len(providers) == 0 {
		_, _ = fmt.Fprintln(opts.Stdout, "No implemented providers advertised by control plane.")
		return ExitOK
	}
	color := useANSIColor(opts.Stdout, opts.Env)
	rows := make([][]string, 0, len(providers))
	for _, p := range providers {
		model := p.DefaultModel
		if model == "" {
			model = "-"
		}
		rows = append(rows, []string{
			p.Name,
			p.Category,
			model,
			formatReadyCell(providerIsReady(p, opts.Env), color),
		})
	}
	_, _ = fmt.Fprintln(opts.Stdout, FormatTable([]string{"NAME", "CATEGORY", "DEFAULT MODEL", "READY"}, rows))
	return ExitOK
}

func runProviderSetupCmd(ctx context.Context, args []string, g *globalFlags, opts Options) int {
	fs := flag.NewFlagSet("ao provider setup", flag.ContinueOnError)
	fs.SetOutput(opts.Stderr)
	g.register(fs)

	var (
		providerID  string
		alias       string
		model       string
		baseURL     string
		apiKeyFile  string
		credDir     string
		scope       string
		billingMode string
		account     string
		optInAuto   bool
		routeOnly   bool
	)
	fs.StringVar(&providerID, "provider", "", "implemented provider ID from 'ao provider list' (interactive wizard when omitted)")
	fs.StringVar(&alias, "alias", "", "logical model alias (e.g. build, local, default)")
	fs.StringVar(&model, "model", "", "upstream model ID")
	fs.StringVar(&baseURL, "base-url", "", "provider API base URL (required for custom-openai)")
	fs.StringVar(&apiKeyFile, "api-key-file", "", "path to file containing provider API key")
	fs.StringVar(&credDir, "cred-dir", "", "directory of OAuth/CLI credential files (for subscription providers like antigravity)")
	fs.StringVar(&scope, "scope", "", "credential scope: personal (per-user) or org (shared across tenant)")
	fs.StringVar(&billingMode, "billing-mode", "", "billing mode override (api|local|subscription)")
	fs.StringVar(&account, "account", "", "optional account label")
	fs.BoolVar(&optInAuto, "opt-in-autonomous", false, "opt in to autonomous delegation for subscription credentials")
	fs.BoolVar(&routeOnly, "route-only", false, "only create the provider route without uploading credentials")

	if err := parseFlagsInterspersed(fs, args); err != nil {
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
	supDoc, err := client.ListSupportedProviders(ctx)
	if err != nil {
		return handleClientError(err, opts.Stderr)
	}
	supported := parseSupportedProviders(supDoc)
	if len(supported) == 0 {
		_, _ = fmt.Fprintln(opts.Stderr, "ao: control plane advertised no supported providers")
		return ExitError
	}

	// Non-interactive single-provider path when --provider is supplied.
	if strings.TrimSpace(providerID) != "" {
		spec, ok := findSupportedProvider(supported, providerID)
		if !ok {
			_, _ = fmt.Fprintf(opts.Stderr, "ao: unsupported provider %q (run 'ao provider list' to see implemented providers)\n", providerID)
			return ExitUsage
		}
		return applyProviderSetup(ctx, client, spec, providerSetupInput{
			Alias:       alias,
			Model:       model,
			BaseURL:     baseURL,
			APIKeyFile:  apiKeyFile,
			CredDir:     credDir,
			Scope:       scope,
			BillingMode: billingMode,
			Account:     account,
			OptInAuto:   optInAuto,
			RouteOnly:   routeOnly,
		}, g, opts)
	}

	// Interactive Go onboarding wizard driven strictly by GET /api/v1/providers/supported.
	br := bufio.NewReader(opts.Stdin)
	stderrColor := useANSIColor(opts.Stderr, opts.Env)
	_, _ = fmt.Fprintln(opts.Stderr, "\n=== AO Provider Setup ===")
	providerChoices := make([]promptChoice, 0, len(supported))
	for _, p := range supported {
		var badges []string
		if providerIsReady(p, opts.Env) {
			badges = append(badges, "ready "+formatReadyCell(true, stderrColor))
		}
		if p.APIKeyEnvVar != "" && opts.Env != nil && strings.TrimSpace(opts.Env(p.APIKeyEnvVar)) != "" {
			badges = append(badges, "$"+p.APIKeyEnvVar+" detected")
		}
		desc := p.Name
		if p.Description != "" {
			desc += " — " + p.Description
		}
		if len(badges) > 0 {
			desc += " [" + strings.Join(badges, ", ") + "]"
		}
		providerChoices = append(providerChoices, promptChoice{
			Value:   p.ID,
			Desc:    desc,
			Aliases: []string{p.Name},
		})
	}
	selectedIDs, err := promptCheckbox(br, opts.Stdin, opts.Stderr, "Select providers to configure (Space to toggle, Enter to confirm):", providerChoices)
	if err != nil {
		if errors.Is(err, errPromptInterrupted) {
			return ExitError
		}
		_, _ = fmt.Fprintf(opts.Stderr, "ao: failed reading selection: %v\n", err)
		return ExitError
	}
	chosen := make([]supportedProviderDTO, 0, len(selectedIDs))
	for _, id := range selectedIDs {
		if spec, ok := findSupportedProvider(supported, id); ok {
			chosen = append(chosen, spec)
		}
	}
	if len(chosen) == 0 {
		_, _ = fmt.Fprintln(opts.Stdout, "No providers selected; keeping current configuration.")
		return ExitOK
	}

	configured := make([]map[string]any, 0, len(chosen))
	for _, spec := range chosen {
		_, _ = fmt.Fprintf(opts.Stderr, "\n--- Configure %s ---\n", spec.Name)
		in, rc := promptProviderInputs(ctx, br, spec, opts)
		if rc != ExitOK {
			return rc
		}
		res, rc := executeProviderSetup(ctx, client, spec, in, opts)
		if rc != ExitOK {
			return rc
		}
		configured = append(configured, res)
	}

	if g.JSON {
		_ = writeJSON(opts.Stdout, map[string]any{"configured": configured})
	} else {
		_, _ = fmt.Fprintf(opts.Stdout, "Configured %d provider(s). Run 'ao session models' to inspect active models.\n", len(configured))
	}
	return ExitOK
}

type providerSetupInput struct {
	Alias       string
	Model       string
	BaseURL     string
	APIKey      string
	APIKeyFile  string
	CredDir     string
	Scope       string
	BillingMode string
	Account     string
	OptInAuto   bool
	RouteOnly   bool
}

func promptProviderInputs(ctx context.Context, br *bufio.Reader, spec supportedProviderDTO, opts Options) (providerSetupInput, int) {
	in := providerSetupInput{}
	defaultScope := "org"
	if len(spec.SupportedScopes) > 0 {
		defaultScope = spec.SupportedScopes[0]
	}
	if len(spec.SupportedScopes) > 1 {
		scopeChoices := make([]promptChoice, 0, len(spec.SupportedScopes))
		for _, sc := range spec.SupportedScopes {
			scopeChoices = append(scopeChoices, promptChoice{
				Value: sc,
				Desc:  providerScopeDescription(sc),
			})
		}
		sc, err := promptRadio(br, opts.Stdin, opts.Stderr, "Select credential scope:", 0, scopeChoices)
		if err != nil {
			return in, ExitError
		}
		in.Scope = strings.ToLower(strings.TrimSpace(sc))
	} else {
		in.Scope = defaultScope
	}

	if spec.RequiresBaseURL || spec.DefaultBaseURL != "" {
		urlPrompt := "Base URL"
		if spec.RequiresBaseURL {
			urlPrompt = "Base URL (e.g. http://127.0.0.1:11434/v1 or https://api.example.com/v1)"
		}
		u, err := readPromptLine(br, opts.Stderr, urlPrompt, spec.DefaultBaseURL)
		if err != nil {
			return in, ExitError
		}
		in.BaseURL = strings.TrimSpace(u)
	}

	switch spec.AuthKind {
	case "api_key":
		envKey := ""
		if spec.APIKeyEnvVar != "" && opts.Env != nil {
			envKey = strings.TrimSpace(opts.Env(spec.APIKeyEnvVar))
		}
		if envKey != "" {
			key, err := readSecretPromptLine(ctx, br, opts.Stdin, opts.Stderr, fmt.Sprintf("API key (detected in $%s — press Enter to use it, or enter a different key)", spec.APIKeyEnvVar))
			if err != nil {
				return in, ExitError
			}
			key = strings.TrimSpace(key)
			if key == "" {
				in.APIKey = envKey
			} else {
				in.APIKey = key
			}
		} else {
			key, err := readSecretPromptLine(ctx, br, opts.Stdin, opts.Stderr, "API key")
			if err != nil {
				return in, ExitError
			}
			in.APIKey = strings.TrimSpace(key)
		}
	case "api_key_optional":
		key, err := readSecretPromptLine(ctx, br, opts.Stdin, opts.Stderr, "API key (optional; press Enter for local/unauthenticated endpoint)")
		if err != nil {
			return in, ExitError
		}
		in.APIKey = strings.TrimSpace(key)
		billingChoices := []promptChoice{
			{Value: "local", Desc: "local/unmetered endpoint"},
			{Value: "api", Desc: "remote metered API endpoint"},
		}
		defaultIdx := 0
		if strings.EqualFold(strings.TrimSpace(spec.BillingMode), "api") {
			defaultIdx = 1
		}
		bm, err := promptRadio(br, opts.Stdin, opts.Stderr, "Select billing mode:", defaultIdx, billingChoices)
		if err != nil {
			return in, ExitError
		}
		in.BillingMode = strings.TrimSpace(bm)
	case "oauth_files":
		defaultDir := detectLocalOAuthDir(spec.ID, opts.Env)
		dir, err := readPromptLine(br, opts.Stderr, "Credential directory (e.g. ~/.gemini/antigravity; leave empty to skip upload)", defaultDir)
		if err != nil {
			return in, ExitError
		}
		in.CredDir = strings.TrimSpace(dir)
		auto, err := readPromptLine(br, opts.Stderr, "Allow autonomous/background delegation with this subscription? (y/N)", "N")
		if err != nil {
			return in, ExitError
		}
		in.OptInAuto = strings.HasPrefix(strings.ToLower(strings.TrimSpace(auto)), "y")
	}

	defaultAlias := "build"
	if spec.ID == "custom-openai" && (in.BillingMode == "" || in.BillingMode == "local") {
		defaultAlias = "local"
	}
	al, err := readPromptLine(br, opts.Stderr, "Logical model alias", defaultAlias)
	if err != nil {
		return in, ExitError
	}
	in.Alias = strings.TrimSpace(al)

	mod, err := readPromptLine(br, opts.Stderr, "Upstream model ID", spec.DefaultModel)
	if err != nil {
		return in, ExitError
	}
	in.Model = strings.TrimSpace(mod)
	return in, ExitOK
}

func applyProviderSetup(
	ctx context.Context,
	client *ControlPlaneClient,
	spec supportedProviderDTO,
	in providerSetupInput,
	g *globalFlags,
	opts Options,
) int {
	res, rc := executeProviderSetup(ctx, client, spec, in, opts)
	if rc != ExitOK {
		return rc
	}
	if g.JSON {
		_ = writeJSON(opts.Stdout, res)
	} else {
		_, _ = fmt.Fprintf(opts.Stdout, "Configured provider %s (alias=%s, model=%s, scope=%s).\n",
			spec.ID, res["alias"], res["model"], res["scope"])
	}
	return ExitOK
}

func executeProviderSetup(
	ctx context.Context,
	client *ControlPlaneClient,
	spec supportedProviderDTO,
	in providerSetupInput,
	opts Options,
) (map[string]any, int) {
	scope := strings.ToLower(strings.TrimSpace(in.Scope))
	if scope == "" && len(spec.SupportedScopes) > 0 {
		scope = spec.SupportedScopes[0]
	}
	if !slices.Contains(spec.SupportedScopes, scope) {
		_, _ = fmt.Fprintf(opts.Stderr, "ao: invalid scope %q for provider %s (supported: %s)\n", scope, spec.ID, strings.Join(spec.SupportedScopes, ", "))
		return nil, ExitUsage
	}

	baseURL := strings.TrimSpace(in.BaseURL)
	if baseURL == "" {
		baseURL = spec.DefaultBaseURL
	}
	if spec.RequiresBaseURL && baseURL == "" {
		_, _ = fmt.Fprintf(opts.Stderr, "ao: provider %s requires --base-url\n", spec.ID)
		return nil, ExitUsage
	}

	model := strings.TrimSpace(in.Model)
	if model == "" {
		model = spec.DefaultModel
	}
	if model == "" {
		_, _ = fmt.Fprintf(opts.Stderr, "ao: provider %s requires --model\n", spec.ID)
		return nil, ExitUsage
	}

	alias := strings.TrimSpace(in.Alias)
	if alias == "" {
		alias = "build"
	}

	billingMode := strings.ToLower(strings.TrimSpace(in.BillingMode))
	if billingMode == "" {
		billingMode = spec.BillingMode
	}

	cred := strings.TrimSpace(in.APIKey)
	if cred == "" && strings.TrimSpace(in.APIKeyFile) != "" {
		var err error
		cred, err = readTrimmedFile(in.APIKeyFile, opts.Env)
		if err != nil {
			_, _ = fmt.Fprintf(opts.Stderr, "ao: cannot read api-key-file %s: %v\n", in.APIKeyFile, err)
			return nil, ExitUsage
		}
	}
	if cred == "" && !in.RouteOnly && spec.APIKeyEnvVar != "" && opts.Env != nil {
		if envKey := strings.TrimSpace(opts.Env(spec.APIKeyEnvVar)); envKey != "" {
			cred = envKey
			_, _ = fmt.Fprintf(opts.Stderr, "Using API key from $%s for %s\n", spec.APIKeyEnvVar, spec.Name)
		}
	}

	var files map[string]string
	if strings.TrimSpace(in.CredDir) != "" {
		var err error
		files, err = loadCredentialFilesDir(in.CredDir, opts.Env)
		if err != nil {
			_, _ = fmt.Fprintf(opts.Stderr, "ao: cannot read cred-dir %s: %v\n", in.CredDir, err)
			return nil, ExitUsage
		}
	}

	var connRes map[string]any
	if !in.RouteOnly && (cred != "" || len(files) > 0) {
		scopes := []string{scope}
		var err error
		connRes, err = client.ConnectAuthProviderWithFiles(ctx, spec.ID, cred, strings.TrimSpace(in.Account), in.OptInAuto, scopes, files, nil)
		if err != nil {
			return nil, handleClientError(err, opts.Stderr)
		}
	} else if !in.RouteOnly && spec.AuthKind == "api_key" {
		_, _ = fmt.Fprintf(opts.Stderr, "ao: provider %s requires an API key (pass --api-key-file or enter interactively, or use --route-only)\n", spec.ID)
		return nil, ExitUsage
	}

	meta := map[string]any{
		"protocol": spec.Protocol,
		"scope":    scope,
		"category": spec.Category,
	}
	if baseURL != "" {
		meta["base_url"] = baseURL
	}
	routePayload := map[string]any{
		"alias":        alias,
		"provider":     spec.ID,
		"model":        model,
		"billing_mode": billingMode,
		"priority":     10,
		"enabled":      true,
		"metadata":     meta,
	}
	routeRes, err := client.CreateCatalog(ctx, "provider-routes", routePayload)
	if err != nil {
		return nil, handleClientError(err, opts.Stderr)
	}

	out := map[string]any{
		"provider":     spec.ID,
		"alias":        alias,
		"model":        model,
		"scope":        scope,
		"billing_mode": billingMode,
		"route":        routeRes,
	}
	if connRes != nil {
		out["connection"] = connRes
	}
	return out, ExitOK
}

func findSupportedProvider(list []supportedProviderDTO, id string) (supportedProviderDTO, bool) {
	needle := strings.ToLower(strings.TrimSpace(id))
	for _, p := range list {
		if strings.ToLower(p.ID) == needle || strings.ToLower(p.Name) == needle {
			return p, true
		}
	}
	return supportedProviderDTO{}, false
}

func providerScopeDescription(scope string) string {
	switch strings.ToLower(strings.TrimSpace(scope)) {
	case "org":
		return "shared across tenant"
	case "personal":
		return "per-user personal custody"
	default:
		return ""
	}
}

func detectLocalOAuthDir(providerID string, getenv func(string) string) string {
	if providerID != "antigravity" {
		return ""
	}
	candidate := ExpandHome("~/.gemini/antigravity", getenv)
	if info, err := os.Stat(candidate); err == nil && info.IsDir() {
		return candidate
	}
	return ""
}

func loadCredentialFilesDir(rawDir string, getenv func(string) string) (map[string]string, error) {
	rootPath := filepath.Clean(ExpandHome(strings.TrimSpace(rawDir), getenv))
	rootFS, err := os.OpenRoot(rootPath)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rootFS.Close() }()

	files := make(map[string]string)
	err = fs.WalkDir(rootFS.FS(), ".", func(rel string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			return nil
		}
		if d.Type()&os.ModeSymlink != 0 {
			return nil
		}
		if len(files) >= maxCredBundleFiles {
			return fmt.Errorf("credential directory exceeds maximum of %d files", maxCredBundleFiles)
		}
		if fi, serr := rootFS.Stat(rel); serr != nil {
			return serr
		} else if fi.Size() > maxCredBundleFileBytes {
			return fmt.Errorf("credential file %s exceeds %d bytes", rel, maxCredBundleFileBytes)
		}
		f, oerr := rootFS.Open(rel)
		if oerr != nil {
			return oerr
		}
		raw, rerr := io.ReadAll(io.LimitReader(f, maxCredBundleFileBytes+1))
		_ = f.Close()
		if rerr != nil {
			return rerr
		}
		if len(raw) > maxCredBundleFileBytes {
			return fmt.Errorf("credential file %s exceeds %d bytes", rel, maxCredBundleFileBytes)
		}
		if utf8.Valid(raw) && !strings.ContainsRune(string(raw), '\x00') {
			files[rel] = string(raw)
		} else {
			files[rel] = "base64:" + base64.StdEncoding.EncodeToString(raw)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if len(files) == 0 {
		return nil, fmt.Errorf("no credential files found under %s", rootPath)
	}
	return files, nil
}

func readPromptLine(br *bufio.Reader, stderr io.Writer, label, def string) (string, error) {
	if def != "" {
		_, _ = fmt.Fprintf(stderr, "%s [%s]: ", label, def)
	} else {
		_, _ = fmt.Fprintf(stderr, "%s: ", label)
	}
	line, err := br.ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return "", err
	}
	val := strings.TrimSpace(line)
	if val == "" {
		return def, nil
	}
	return val, nil
}

func readSecretPromptLine(_ context.Context, br *bufio.Reader, stdin io.Reader, stderr io.Writer, label string) (string, error) {
	_, _ = fmt.Fprintf(stderr, "%s: ", label)
	if ttyFile, isTTY := stdin.(*os.File); isTTY && isTerminalFD(ttyFile.Fd()) {
		val, err := readNoEchoLine(ttyFile)
		_, _ = fmt.Fprintln(stderr)
		return val, err
	}
	line, err := br.ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return "", err
	}
	return strings.TrimSpace(line), nil
}
