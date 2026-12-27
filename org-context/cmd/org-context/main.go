package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/ortusnova/agentic-orchestration/org-context/internal/orgctx"
	"github.com/ortusnova/agentic-orchestration/pkg/httpx"
	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

var version = "0.1.0"

func main() {
	os.Exit(run(context.Background(), os.Args[1:], envMap(), os.Stdout, os.Stderr))
}

func envMap() map[string]string {
	out := make(map[string]string)
	for _, entry := range os.Environ() {
		if k, v, ok := strings.Cut(entry, "="); ok {
			out[k] = v
		}
	}
	return out
}

func run(ctx context.Context, args []string, env map[string]string, stdout, stderr io.Writer) int {
	// Parse top-level --log-level before subcommand.
	logLevel := defaultVal(env["ORG_CONTEXT_LOG_LEVEL"], "INFO")
	var subArgs []string
	for i := 0; i < len(args); i++ {
		if args[i] == "--log-level" && i+1 < len(args) {
			logLevel = args[i+1]
			i++
			continue
		}
		if after, ok := strings.CutPrefix(args[i], "--log-level="); ok {
			logLevel = after
			continue
		}
		subArgs = args[i:]
		break
	}
	logger := newLogger(stderr, logLevel)

	if len(subArgs) == 0 || subArgs[0] == "-h" || subArgs[0] == "--help" {
		_, _ = fmt.Fprintln(stderr, "usage: org-context [--log-level LEVEL] <migrate|index|serve> [flags]")
		return 0
	}

	sub := subArgs[0]
	rest := subArgs[1:]

	ctx, stop := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var err error
	switch sub {
	case "migrate":
		err = runMigrate(ctx, rest, env, stdout)
	case "index":
		err = runIndex(ctx, rest, env, stdout, logger)
	case "serve":
		err = runServe(ctx, rest, env, stderr, logger)
	case "version":
		_, _ = fmt.Fprintf(stdout, "org-context %s\n", version)
		return 0
	default:
		_, _ = fmt.Fprintf(stderr, "org-context: unknown subcommand %q\n", sub)
		return 2
	}

	if err != nil {
		redactor := orgctx.NewSecretRedactorFromEnv(env)
		_, _ = fmt.Fprintf(stderr, "org-context %s: %s\n", sub, redactor.ScrubText(err.Error()))
		var cfgErr *orgctx.EmbeddingConfigError
		var idxCfgErr *orgctx.IndexerConfigError
		var aclErr *orgctx.ACLError
		var telCfgErr *orgctx.TelemetryConfigError
		if errors.As(err, &cfgErr) || errors.As(err, &idxCfgErr) || errors.As(err, &aclErr) || errors.As(err, &telCfgErr) || errors.Is(err, flag.ErrHelp) {
			return 2
		}
		return 1
	}
	return 0
}

func newLogger(w io.Writer, levelStr string) *slog.Logger {
	var lvl slog.Level
	switch strings.ToUpper(strings.TrimSpace(levelStr)) {
	case "DEBUG":
		lvl = slog.LevelDebug
	case "WARN", "WARNING":
		lvl = slog.LevelWarn
	case "ERROR":
		lvl = slog.LevelError
	default:
		lvl = slog.LevelInfo
	}
	return slog.New(slog.NewJSONHandler(w, &slog.HandlerOptions{Level: lvl}))
}

func parseEmbedDim(raw string) (int, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return orgctx.DefaultEmbeddingDimension, nil
	}
	if strings.EqualFold(s, "none") {
		return 0, nil
	}
	n, err := strconv.Atoi(s)
	if err != nil || n < 0 || n > orgctx.MaxEmbedDim {
		return 0, &orgctx.EmbeddingConfigError{Message: fmt.Sprintf("invalid embed-dim %q", raw)}
	}
	return n, nil
}

func runMigrate(ctx context.Context, args []string, env map[string]string, stdout io.Writer) error {
	fs := flag.NewFlagSet("migrate", flag.ContinueOnError)
	var dbURL, sqlitePath, embedDimRaw string
	var asJSON bool
	fs.StringVar(&dbURL, "database-url", env["ORG_CONTEXT_DATABASE_URL"], "PostgreSQL or SQLite URL")
	fs.StringVar(&sqlitePath, "sqlite-path", env["ORG_CONTEXT_SQLITE_PATH"], "SQLite path fallback")
	fs.StringVar(&embedDimRaw, "embed-dim", env["ORG_CONTEXT_EMBED_DIM"], "embedding vector dimension")
	fs.BoolVar(&asJSON, "json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return &orgctx.IndexerConfigError{Message: err.Error()}
	}
	dim, err := parseEmbedDim(embedDimRaw)
	if err != nil {
		return err
	}
	store, err := orgctx.OpenStore(ctx, dbURL, sqlitePath, dim)
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()

	newly, err := store.Migrate(ctx)
	if err != nil {
		return err
	}
	allApplied, err := store.AppliedMigrations(ctx)
	if err != nil {
		return err
	}
	if asJSON {
		out := map[string]any{
			"backend":            store.Backend(),
			"newly_applied":      orgctx.NonNilStrings(newly),
			"applied_migrations": orgctx.NonNilStrings(allApplied),
		}
		return json.NewEncoder(stdout).Encode(out)
	}
	_, _ = fmt.Fprintf(stdout, "org-context migrate (%s): applied=%s total=%d\n",
		store.Backend(), strings.Join(newly, ","), len(allApplied))
	return nil
}

type multiStringFlag []string

func (m *multiStringFlag) String() string { return strings.Join(*m, ",") }
func (m *multiStringFlag) Set(v string) error {
	*m = append(*m, v)
	return nil
}

func buildEmbedder(env map[string]string, egressURL, model, embedDimRaw string, batchSize int, timeoutSec float64, egressTok, egressTokFile string, noEmbed bool, redactor *orgctx.SecretRedactor, tracer *orgctx.Tracer) (orgctx.Embedder, int, error) {
	dim, err := parseEmbedDim(embedDimRaw)
	if err != nil {
		return nil, 0, err
	}
	if noEmbed {
		return nil, dim, nil
	}
	tok, err := resolveExclusiveToken(egressTok, egressTokFile, env["ORG_CONTEXT_EGRESS_TOKEN"], env["ORG_CONTEXT_EGRESS_TOKEN_FILE"])
	if err != nil {
		return nil, 0, &orgctx.EmbeddingConfigError{Message: err.Error()}
	}
	if tok.IsEmpty() {
		tok, err = orgctx.ReadTokenFromEnvOrFile(
			defaultVal(env["ORG_CONTEXT_CONTROL_PLANE_TOKEN"], env["ORG_CONTEXT_SORTIE_CONTROL_TOKEN"]),
			defaultVal(env["ORG_CONTEXT_CONTROL_PLANE_TOKEN_FILE"], env["ORG_CONTEXT_SORTIE_CONTROL_TOKEN_FILE"]),
		)
		if err != nil {
			return nil, 0, &orgctx.EmbeddingConfigError{Message: err.Error()}
		}
	}
	if redactor != nil && !tok.IsEmpty() {
		redactor.AddSecretValues(tok)
	}
	client, err := orgctx.NewEgressEmbeddingClient(orgctx.EmbeddingConfig{
		EgressURL:  egressURL,
		ModelAlias: model,
		Dimensions: dim,
		BatchSize:  batchSize,
		Timeout:    time.Duration(timeoutSec * float64(time.Second)),
		Token:      tok,
		Tracer:     tracer,
	})
	if err != nil {
		return nil, 0, err
	}
	return client, dim, nil
}

func runIndex(ctx context.Context, args []string, env map[string]string, stdout io.Writer, logger *slog.Logger) error {
	if err := orgctx.AssertNoUpstreamProviderKeys(env); err != nil {
		return err
	}
	fs := flag.NewFlagSet("index", flag.ContinueOnError)
	var (
		configPath    string
		webdavConfig  string
		cliSources    multiStringFlag
		tenantID      string
		branch        string
		aclScope      string
		namespace     string
		sourceType    string
		workdir       string
		dbURL         string
		sqlitePath    string
		egressURL     string
		embedModel    string
		embedDimRaw   string
		embedBatch    int
		embedTimeout  float64
		egressToken   string
		egressTokFile string
		otlpEndpoint  string
		otlpToken     string
		otlpTokFile   string
		deployEnv     string
		noEmbed       bool
		watch         bool
		interval      float64
		asJSON        bool
	)
	fs.StringVar(&configPath, "config", env["ORG_CONTEXT_SOURCES_CONFIG"], "Git sources JSON config path")
	fs.StringVar(&webdavConfig, "webdav-config", env["ORG_CONTEXT_WEBDAV_SPACES_CONFIG"], "WebDAV spaces JSON config path")
	fs.Var(&cliSources, "source", "inline Git source ID=URL (repeatable)")
	fs.StringVar(&tenantID, "tenant-id", strings.TrimSpace(env["ORG_CONTEXT_TENANT_ID"]), "explicit tenant ID for --source (required when using --source)")
	fs.StringVar(&branch, "branch", "", "default branch for --source")
	fs.StringVar(&aclScope, "acl-scope", orgctx.ScopePublic, "default ACL scope for --source")
	fs.StringVar(&namespace, "namespace", orgctx.DefaultNamespace, "default namespace for --source")
	fs.StringVar(&sourceType, "source-type", "git", "default source type for --source")
	fs.StringVar(&workdir, "workdir", defaultVal(env["ORG_CONTEXT_WORKDIR"], orgctx.DefaultWorkdir), "Git checkout cache directory")
	fs.StringVar(&dbURL, "database-url", env["ORG_CONTEXT_DATABASE_URL"], "PostgreSQL or SQLite URL")
	fs.StringVar(&sqlitePath, "sqlite-path", env["ORG_CONTEXT_SQLITE_PATH"], "SQLite path fallback")
	fs.StringVar(&egressURL, "egress-url", defaultVal(env["ORG_CONTEXT_EGRESS_URL"], orgctx.DefaultEgressURL), "ao-control egress URL")
	fs.StringVar(&embedModel, "embed-model", defaultVal(env["ORG_CONTEXT_EMBED_MODEL"], orgctx.DefaultEmbedModel), "embedding model alias")
	fs.StringVar(&embedDimRaw, "embed-dim", env["ORG_CONTEXT_EMBED_DIM"], "embedding dimension")
	fs.IntVar(&embedBatch, "embed-batch-size", parseIntEnv(env["ORG_CONTEXT_EMBED_BATCH_SIZE"], orgctx.DefaultEmbedBatch), "embedding batch size")
	fs.Float64Var(&embedTimeout, "embed-timeout", parseFloatEnv(env["ORG_CONTEXT_EMBED_TIMEOUT"], 30.0), "embedding HTTP timeout seconds")
	fs.StringVar(&egressToken, "egress-token", "", "egress bearer token")
	fs.StringVar(&egressTokFile, "egress-token-file", "", "egress bearer token file")
	fs.StringVar(&otlpEndpoint, "otlp-endpoint", env["ORG_CONTEXT_OTLP_ENDPOINT"], "OTLP/HTTP trace endpoint (direct or via ao-control)")
	fs.StringVar(&otlpToken, "otlp-token", "", "optional OTLP bearer token")
	fs.StringVar(&otlpTokFile, "otlp-token-file", "", "optional OTLP bearer token file")
	fs.StringVar(&deployEnv, "deploy-env", defaultVal(env["ORG_CONTEXT_DEPLOY_ENV"], "unknown"), "deployment environment tag for telemetry")
	fs.BoolVar(&noEmbed, "no-embed", false, "disable embeddings (FTS only)")
	fs.BoolVar(&watch, "watch", false, "run indexing periodically")
	fs.Float64Var(&interval, "interval", 300.0, "watch interval seconds")
	fs.BoolVar(&asJSON, "json", false, "output JSON")

	if err := fs.Parse(args); err != nil {
		return &orgctx.IndexerConfigError{Message: err.Error()}
	}

	var gitSources []orgctx.GitSourceConfig
	if strings.TrimSpace(configPath) != "" {
		loaded, err := orgctx.LoadGitSourcesConfig(configPath)
		if err != nil {
			return err
		}
		gitSources = append(gitSources, loaded...)
	}
	for _, spec := range cliSources {
		id, repoURL, ok := strings.Cut(spec, "=")
		if !ok || strings.TrimSpace(id) == "" || strings.TrimSpace(repoURL) == "" {
			return &orgctx.IndexerConfigError{Message: fmt.Sprintf("invalid --source %q (expected ID=URL)", spec)}
		}
		src := orgctx.GitSourceConfig{
			TenantID:   tenantID,
			ID:         strings.TrimSpace(id),
			RepoURL:    strings.TrimSpace(repoURL),
			Branch:     branch,
			ACLScope:   aclScope,
			Namespace:  namespace,
			SourceType: sourceType,
		}
		if err := orgctx.NormalizeGitSource(&src); err != nil {
			return err
		}
		gitSources = append(gitSources, src)
	}

	var davSpaces []orgctx.WebDAVSpaceConfig
	if strings.TrimSpace(webdavConfig) != "" {
		loaded, err := orgctx.LoadWebDAVSpacesConfig(webdavConfig)
		if err != nil {
			return err
		}
		davSpaces = append(davSpaces, loaded...)
	}

	if len(gitSources) == 0 && len(davSpaces) == 0 {
		return &orgctx.IndexerConfigError{Message: "at least one Git source (--config/--source) or WebDAV space (--webdav-config) is required"}
	}

	otlpTok, err := resolveExclusiveToken(otlpToken, otlpTokFile, env["ORG_CONTEXT_OTLP_TOKEN"], env["ORG_CONTEXT_OTLP_TOKEN_FILE"])
	if err != nil {
		return &orgctx.IndexerConfigError{Message: err.Error()}
	}
	redactor := orgctx.NewSecretRedactorFromEnv(env, egressToken)
	redactor.AddSecretValues(otlpTok)
	telemetryCfg := orgctx.TelemetryConfig{
		Endpoint:    otlpEndpoint,
		BearerToken: otlpTok,
		DeployEnv:   deployEnv,
		Redactor:    redactor,
		Logger:      logger,
	}
	if err := telemetryCfg.Validate(); err != nil {
		return err
	}
	tracer := orgctx.NewTracer(telemetryCfg)
	defer tracer.Close()

	embedder, dim, err := buildEmbedder(env, egressURL, embedModel, embedDimRaw, embedBatch, embedTimeout, egressToken, egressTokFile, noEmbed, redactor, tracer)
	if err != nil {
		return err
	}
	store, err := orgctx.OpenAndMigrateStore(ctx, dbURL, sqlitePath, dim, 90*time.Second)
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()

	gitIdx := orgctx.NewGitContextIndexer(store, embedder, workdir, env, redactor, logger)
	davIdx := orgctx.NewWebDAVSpaceIndexer(store, embedder, env, redactor, nil, logger)

	runPass := func() error {
		var reports []orgctx.IndexReport
		if len(gitSources) > 0 {
			gReps, gerr := gitIdx.IndexAll(ctx, gitSources)
			reports = append(reports, gReps...)
			if gerr != nil {
				return gerr
			}
		}
		if len(davSpaces) > 0 {
			dReps, derr := davIdx.IndexAll(ctx, davSpaces)
			reports = append(reports, dReps...)
			if derr != nil {
				return derr
			}
		}
		if asJSON {
			return json.NewEncoder(stdout).Encode(map[string]any{"reports": reports})
		}
		for _, r := range reports {
			_, _ = fmt.Fprintf(stdout, "indexed %s: scanned=%d indexed=%d skipped=%d deleted=%d chunks=%d\n",
				r.SourceID, r.FilesScanned, r.DocsIndexed, r.DocsSkipped, r.DocsDeleted, r.ChunksWritten)
		}
		return nil
	}

	if !watch {
		return runPass()
	}

	waitDur := time.Duration(max(interval, 1.0) * float64(time.Second))
	for {
		if err := runPass(); err != nil && ctx.Err() == nil {
			logger.Error("periodic index pass failed", slog.String("error", redactor.ScrubText(err.Error())))
		}
		timer := time.NewTimer(waitDur)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
	}
}

func runServe(ctx context.Context, args []string, env map[string]string, _ io.Writer, logger *slog.Logger) error {
	if err := orgctx.AssertNoUpstreamProviderKeys(env); err != nil {
		return err
	}
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	var (
		host                string
		port                int
		routePath           string
		dbURL               string
		sqlitePath          string
		egressURL           string
		embedModel          string
		embedDimRaw         string
		embedBatch          int
		embedTimeout        float64
		egressToken         string
		egressTokFile       string
		noEmbed             bool
		controlPlaneURL     string
		controlPlaneTok     string
		controlPlaneFile    string
		legacySortieURL     string
		legacySortieTok     string
		legacySortieFile    string
		identityHeader      string
		allowedFlowsRaw     string
		operatorToken       string
		operatorTokFile     string
		operatorTokenTenant string
		trustOpProxy        bool
		trustUserProxy      bool
		opUserHeader        string
		opGroupsHeader      string
		opGroupsRaw         string
		opProxySecret       string
		opProxySecretFile   string
		tenantHeader        string
		otlpEndpoint        string
		otlpToken           string
		otlpTokFile         string
		deployEnv           string
		maxReqBytes         int
		maxRespBytes        int
		indexConfig         string
		webdavConfig        string
		indexInterval       float64
		workdir             string
	)
	fs.StringVar(&host, "host", defaultVal(env["ORG_CONTEXT_HOST"], "127.0.0.1"), "listen host")
	fs.IntVar(&port, "port", parseIntEnv(env["ORG_CONTEXT_PORT"], 8090), "listen port")
	fs.StringVar(&routePath, "route-path", defaultVal(env["ORG_CONTEXT_MCP_ROUTE"], orgctx.DefaultRoutePath), "MCP route path")
	fs.StringVar(&dbURL, "database-url", env["ORG_CONTEXT_DATABASE_URL"], "PostgreSQL or SQLite URL")
	fs.StringVar(&sqlitePath, "sqlite-path", env["ORG_CONTEXT_SQLITE_PATH"], "SQLite path fallback")
	fs.StringVar(&egressURL, "egress-url", defaultVal(env["ORG_CONTEXT_EGRESS_URL"], orgctx.DefaultEgressURL), "ao-control egress URL")
	fs.StringVar(&embedModel, "embed-model", defaultVal(env["ORG_CONTEXT_EMBED_MODEL"], orgctx.DefaultEmbedModel), "embedding model alias")
	fs.StringVar(&embedDimRaw, "embed-dim", env["ORG_CONTEXT_EMBED_DIM"], "embedding dimension")
	fs.IntVar(&embedBatch, "embed-batch-size", parseIntEnv(env["ORG_CONTEXT_EMBED_BATCH_SIZE"], orgctx.DefaultEmbedBatch), "embedding batch size")
	fs.Float64Var(&embedTimeout, "embed-timeout", parseFloatEnv(env["ORG_CONTEXT_EMBED_TIMEOUT"], 30.0), "embedding HTTP timeout seconds")
	fs.StringVar(&egressToken, "egress-token", "", "egress bearer token")
	fs.StringVar(&egressTokFile, "egress-token-file", "", "egress bearer token file")
	fs.BoolVar(&noEmbed, "no-embed", false, "disable embeddings")
	fs.StringVar(&controlPlaneURL, "control-plane-url", defaultVal(env["ORG_CONTEXT_CONTROL_PLANE_URL"], env["ORG_CONTEXT_SORTIE_URL"]), "ao-control URL for worker token introspection")
	fs.StringVar(&controlPlaneTok, "control-plane-token", "", "ao-control introspection bearer token")
	fs.StringVar(&controlPlaneFile, "control-plane-token-file", "", "ao-control introspection bearer token file")
	fs.StringVar(&legacySortieURL, "sortie-url", "", "deprecated alias for --control-plane-url")
	fs.StringVar(&legacySortieTok, "sortie-control-token", "", "deprecated alias for --control-plane-token")
	fs.StringVar(&legacySortieFile, "sortie-control-token-file", "", "deprecated alias for --control-plane-token-file")
	fs.StringVar(&identityHeader, "identity-header", defaultVal(env["ORG_CONTEXT_IDENTITY_HEADER"], orgctx.DefaultIdentityHeader), "worker identity header")
	fs.StringVar(&allowedFlowsRaw, "allowed-flows", defaultVal(env["ORG_CONTEXT_ALLOWED_FLOWS"], "mcp,egress"), "comma-separated allowed worker token flows")
	fs.StringVar(&operatorToken, "operator-token", "", "tenant-pinned operator bearer token (<tenant_id>:<token>, or paired with --operator-token-tenant)")
	fs.StringVar(&operatorTokFile, "operator-token-file", "", "tenant-pinned operator bearer token file")
	fs.StringVar(&operatorTokenTenant, "operator-token-tenant", strings.TrimSpace(env["ORG_CONTEXT_OPERATOR_TOKEN_TENANT"]), "pinned tenant ID for --operator-token when not using <tenant_id>:<token> format")
	fs.BoolVar(&trustOpProxy, "trust-operator-proxy", parseBoolEnv(env["ORG_CONTEXT_TRUST_OPERATOR_PROXY"]), "trust operator forward-auth proxy headers (requires operator-proxy-secret)")
	fs.BoolVar(&trustUserProxy, "trust-user-proxy", parseBoolEnv(env["ORG_CONTEXT_TRUST_USER_PROXY"]), "trust user forward-auth proxy headers (requires operator-proxy-secret)")
	fs.StringVar(&opUserHeader, "operator-proxy-user-header", defaultVal(env["ORG_CONTEXT_OPERATOR_USER_HEADER"], orgctx.DefaultOperatorUserHeader), "proxy user header")
	fs.StringVar(&opGroupsHeader, "operator-proxy-groups-header", defaultVal(env["ORG_CONTEXT_OPERATOR_GROUPS_HEADER"], orgctx.DefaultOperatorGroupsHeader), "proxy groups header")
	fs.StringVar(&opGroupsRaw, "operator-proxy-groups", defaultVal(env["ORG_CONTEXT_OPERATOR_GROUPS"], "operators,approvers"), "comma-separated operator proxy groups")
	fs.StringVar(&opProxySecret, "operator-proxy-secret", "", "shared proxy secret")
	fs.StringVar(&opProxySecretFile, "operator-proxy-secret-file", "", "shared proxy secret file")
	fs.StringVar(&tenantHeader, "tenant-header", defaultVal(env["ORG_CONTEXT_TENANT_HEADER"], orgctx.DefaultTenantHeader), "verified tenant ID header")
	fs.StringVar(&otlpEndpoint, "otlp-endpoint", env["ORG_CONTEXT_OTLP_ENDPOINT"], "OTLP/HTTP trace endpoint (direct or via ao-control)")
	fs.StringVar(&otlpToken, "otlp-token", "", "optional OTLP bearer token")
	fs.StringVar(&otlpTokFile, "otlp-token-file", "", "optional OTLP bearer token file")
	fs.StringVar(&deployEnv, "deploy-env", defaultVal(env["ORG_CONTEXT_DEPLOY_ENV"], "unknown"), "deployment environment tag for telemetry")
	fs.IntVar(&maxReqBytes, "max-request-bytes", orgctx.DefaultMaxRequestBytes, "max MCP request bytes")
	fs.IntVar(&maxRespBytes, "max-response-bytes", orgctx.DefaultMaxRespBytes, "max MCP response bytes")
	fs.StringVar(&indexConfig, "index-config", "", "optional Git sources config for background indexing")
	fs.StringVar(&webdavConfig, "webdav-config", env["ORG_CONTEXT_WEBDAV_SPACES_CONFIG"], "optional WebDAV spaces config for background indexing")
	fs.Float64Var(&indexInterval, "index-interval", 300.0, "background index interval seconds (<=0 for synchronous one-shot before listen)")
	fs.StringVar(&workdir, "workdir", defaultVal(env["ORG_CONTEXT_WORKDIR"], orgctx.DefaultWorkdir), "Git checkout cache directory")

	if err := fs.Parse(args); err != nil {
		return &orgctx.IndexerConfigError{Message: err.Error()}
	}

	effectiveCPURL := defaultVal(controlPlaneURL, legacySortieURL)
	ctrlTok, err := resolveExclusiveToken(
		defaultVal(controlPlaneTok, legacySortieTok),
		defaultVal(controlPlaneFile, legacySortieFile),
		defaultVal(env["ORG_CONTEXT_CONTROL_PLANE_TOKEN"], env["ORG_CONTEXT_SORTIE_CONTROL_TOKEN"]),
		defaultVal(env["ORG_CONTEXT_CONTROL_PLANE_TOKEN_FILE"], env["ORG_CONTEXT_SORTIE_CONTROL_TOKEN_FILE"]),
	)
	if err != nil {
		return &orgctx.IndexerConfigError{Message: err.Error()}
	}
	opTok, err := resolveExclusiveToken(operatorToken, operatorTokFile, env["ORG_CONTEXT_OPERATOR_TOKEN"], env["ORG_CONTEXT_OPERATOR_TOKEN_FILE"])
	if err != nil {
		return &orgctx.IndexerConfigError{Message: err.Error()}
	}
	proxySec, err := resolveExclusiveToken(opProxySecret, opProxySecretFile, env["ORG_CONTEXT_OPERATOR_PROXY_SECRET"], env["ORG_CONTEXT_OPERATOR_PROXY_SECRET_FILE"])
	if err != nil {
		return &orgctx.IndexerConfigError{Message: err.Error()}
	}
	otlpTok, err := resolveExclusiveToken(otlpToken, otlpTokFile, env["ORG_CONTEXT_OTLP_TOKEN"], env["ORG_CONTEXT_OTLP_TOKEN_FILE"])
	if err != nil {
		return &orgctx.IndexerConfigError{Message: err.Error()}
	}

	var (
		opTokens       []secret.Secret
		opTokenTenants map[secret.Secret]string
		extraSecrets   []secret.Secret
	)
	if !opTok.IsEmpty() {
		if strings.TrimSpace(operatorTokenTenant) != "" {
			opTokenTenants = map[secret.Secret]string{opTok: strings.TrimSpace(operatorTokenTenant)}
		} else {
			opTokens = []secret.Secret{opTok}
			if _, rawSecret, ok := strings.Cut(opTok.Expose(), ":"); ok && strings.TrimSpace(rawSecret) != "" {
				extraSecrets = append(extraSecrets, secret.New(strings.TrimSpace(rawSecret)))
			}
		}
	}
	authCfg := orgctx.AuthConfig{
		ControlPlaneURL:      effectiveCPURL,
		ControlPlaneToken:    ctrlTok,
		IdentityHeader:       identityHeader,
		AllowedFlows:         splitCSV(allowedFlowsRaw),
		OperatorTokens:       opTokens,
		OperatorTokenTenants: opTokenTenants,
		TrustOperatorProxy:   trustOpProxy,
		TrustUserProxy:       trustUserProxy,
		OperatorUserHeader:   opUserHeader,
		OperatorGroupsHeader: opGroupsHeader,
		OperatorProxyGroups:  splitCSV(opGroupsRaw),
		OperatorProxySecret:  proxySec,
		TenantHeader:         tenantHeader,
	}
	if err := authCfg.Validate(); err != nil {
		return err
	}

	redactor := orgctx.NewSecretRedactorFromEnv(env, egressToken)
	redactor.AddSecretValues(append([]secret.Secret{ctrlTok, opTok, proxySec, otlpTok}, extraSecrets...)...)
	telemetryCfg := orgctx.TelemetryConfig{
		Endpoint:    otlpEndpoint,
		BearerToken: otlpTok,
		DeployEnv:   deployEnv,
		Redactor:    redactor,
		Logger:      logger,
	}
	if err := telemetryCfg.Validate(); err != nil {
		return err
	}
	tracer := orgctx.NewTracer(telemetryCfg)
	defer tracer.Close()

	embedder, dim, err := buildEmbedder(env, egressURL, embedModel, embedDimRaw, embedBatch, embedTimeout, egressToken, egressTokFile, noEmbed, redactor, tracer)
	if err != nil {
		return err
	}

	store, err := orgctx.OpenAndMigrateStore(ctx, dbURL, sqlitePath, dim, 90*time.Second)
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()

	auth := orgctx.NewAuthenticator(authCfg)
	mcpSrv := orgctx.NewMCPServer(orgctx.ServerConfig{
		Store:            store,
		Embedder:         embedder,
		Authenticator:    auth,
		Redactor:         redactor,
		Tracer:           tracer,
		RoutePath:        routePath,
		MaxRequestBytes:  maxReqBytes,
		MaxResponseBytes: maxRespBytes,
		Logger:           logger,
	})

	var gitSources []orgctx.GitSourceConfig
	if strings.TrimSpace(indexConfig) != "" {
		loaded, lerr := orgctx.LoadGitSourcesConfig(indexConfig)
		if lerr != nil {
			return lerr
		}
		gitSources = loaded
	}
	var davSpaces []orgctx.WebDAVSpaceConfig
	if strings.TrimSpace(webdavConfig) != "" {
		loaded, lerr := orgctx.LoadWebDAVSpacesConfig(webdavConfig)
		if lerr != nil {
			return lerr
		}
		davSpaces = loaded
	}

	gitIdx := orgctx.NewGitContextIndexer(store, embedder, workdir, env, redactor, logger)
	davIdx := orgctx.NewWebDAVSpaceIndexer(store, embedder, env, redactor, nil, logger)

	runIndexPass := func(passCtx context.Context) {
		if len(gitSources) > 0 {
			if _, ierr := gitIdx.IndexAll(passCtx, gitSources); ierr != nil && passCtx.Err() == nil {
				logger.Error("git index pass failed", slog.String("error", redactor.ScrubText(ierr.Error())))
			}
		}
		if len(davSpaces) > 0 {
			if _, ierr := davIdx.IndexAll(passCtx, davSpaces); ierr != nil && passCtx.Err() == nil {
				logger.Error("webdav index pass failed", slog.String("error", redactor.ScrubText(ierr.Error())))
			}
		}
	}

	hasBgSources := len(gitSources) > 0 || len(davSpaces) > 0
	// One-shot serve mode (indexInterval <= 0): index synchronously before listen (#375).
	if hasBgSources && indexInterval <= 0 {
		runIndexPass(ctx)
	}

	addr := net.JoinHostPort(host, strconv.Itoa(port))
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", addr, err)
	}

	httpSrv := newMCPHTTPServer(mcpSrv.Handler())

	return serveWithBackground(ctx, ln, httpSrv, hasBgSources && indexInterval > 0, indexInterval, runIndexPass, func() {
		logger.Info("org-context MCP server listening", slog.String("addr", ln.Addr().String()), slog.String("route", routePath), slog.String("backend", store.Backend()))
	})
}

func newMCPHTTPServer(handler http.Handler) *http.Server {
	return httpx.NewServer("", handler, httpx.ServerOptions{
		ReadHeaderTimeout: 15 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      60 * time.Second,
		IdleTimeout:       120 * time.Second,
		MaxHeaderBytes:    64 << 10,
	})
}

func serveWithBackground(
	ctx context.Context,
	ln net.Listener,
	httpSrv *http.Server,
	runPeriodic bool,
	indexInterval float64,
	runIndexPass func(context.Context),
	onListening func(),
) error {
	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	// Periodic serve mode (indexInterval > 0): bind HTTP first so /healthz and
	// /readyz respond immediately, then run initial + periodic passes asynchronously (#375).
	var bgWG sync.WaitGroup
	if runPeriodic {
		bgWG.Go(func() {
			waitDur := time.Duration(max(indexInterval, 1.0) * float64(time.Second))
			for {
				runIndexPass(runCtx)
				timer := time.NewTimer(waitDur)
				select {
				case <-runCtx.Done():
					timer.Stop()
					return
				case <-timer.C:
				}
			}
		})
	}

	if onListening != nil {
		onListening()
	}

	errCh := make(chan error, 1)
	go func() {
		if serr := httpSrv.Serve(ln); serr != nil && !errors.Is(serr, http.ErrServerClosed) {
			errCh <- serr
		}
		close(errCh)
	}()

	select {
	case <-ctx.Done():
		cancelRun()
		shutCtx, shutCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer shutCancel()
		_ = httpSrv.Shutdown(shutCtx)
		serr := <-errCh
		bgWG.Wait()
		return serr
	case serr := <-errCh:
		cancelRun()
		shutCtx, shutCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer shutCancel()
		_ = httpSrv.Shutdown(shutCtx)
		bgWG.Wait()
		return serr
	}
}

func resolveExclusiveToken(flagVal, flagFile, envVal, envFile string) (secret.Secret, error) {
	if strings.TrimSpace(flagFile) != "" {
		return orgctx.ReadTokenFromEnvOrFile("", flagFile)
	}
	if strings.TrimSpace(flagVal) != "" {
		return secret.New(strings.TrimSpace(flagVal)), nil
	}
	return orgctx.ReadTokenFromEnvOrFile(envVal, envFile)
}

func defaultVal(val, fallback string) string {
	if strings.TrimSpace(val) != "" {
		return strings.TrimSpace(val)
	}
	return fallback
}

func parseIntEnv(raw string, def int) int {
	if n, err := strconv.Atoi(strings.TrimSpace(raw)); err == nil {
		return n
	}
	return def
}

func parseFloatEnv(raw string, def float64) float64 {
	if f, err := strconv.ParseFloat(strings.TrimSpace(raw), 64); err == nil {
		return f
	}
	return def
}

func parseBoolEnv(raw string) bool {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "1", "true", "yes":
		return true
	default:
		return false
	}
}

func splitCSV(raw string) []string {
	var out []string
	for part := range strings.SplitSeq(raw, ",") {
		if s := strings.TrimSpace(part); s != "" {
			out = append(out, s)
		}
	}
	return out
}
