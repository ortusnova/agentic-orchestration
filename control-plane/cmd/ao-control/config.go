package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/acpgateway"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	apihttp "github.com/ortusnova/agentic-orchestration/control-plane/internal/api/http"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/egress"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/romcp"
	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

// Role identifies which module(s) of the ao-control modular monolith run in
// this process.
type Role string

const (
	RoleAll     Role = "all"
	RoleControl Role = "control"
	RoleEgress  Role = "egress"
	RoleACP     Role = "acp"

	DefaultControlListen = ":8793"
	DefaultEgressListen  = ":7691"
	DefaultACPListen     = ":7692"
)

// ParseRole validates a --role / AO_ROLE value fail-closed.
func ParseRole(raw string) (Role, error) {
	switch Role(strings.ToLower(strings.TrimSpace(raw))) {
	case "", RoleAll:
		return RoleAll, nil
	case RoleControl:
		return RoleControl, nil
	case RoleEgress:
		return RoleEgress, nil
	case RoleACP:
		return RoleACP, nil
	default:
		return "", fmt.Errorf("unknown --role %q: want all, control, egress, or acp", raw)
	}
}

func (r Role) runsControl() bool { return r == RoleAll || r == RoleControl }
func (r Role) runsEgress() bool  { return r == RoleAll || r == RoleEgress }
func (r Role) runsACP() bool     { return r == RoleAll || r == RoleACP }

// Config holds parsed, validated CLI and environment configuration for ao-control.
type Config struct {
	Role          Role
	ControlListen string
	EgressListen  string
	ACPListen     string
	DeployEnv     string

	// Multi-tenant isolation settings (ao-control is always multi-tenant).
	PlatformAdminGroups []string

	// Shared policy & internal tokens
	WorkClassConfigFile string
	WorkClasses         *workclass.Catalog
	ControlToken        secret.Secret
	ControlTokenFile    string
	WorkerToken         secret.Secret
	WorkerTokenFile     string
	ControlPlaneURL     string

	// Control-plane persistence, planning, auth, and orchestration
	DatabaseURL           string
	SQLitePath            string
	SpecStorePath         string
	SpecStoreRepo         string
	SpecStoreBranch       string
	PlanSyncInterval      time.Duration
	SessionSecret         secret.Secret
	SessionSecretFile     string
	CookieSecure          bool
	TrustProxyHeaders     bool
	TrustedProxyCIDRs     []string
	ProxyAuthEnable       bool
	ProxyApproverGroups   []string
	ProxyPlannerGroups    []string
	ProxyOperatorGroups   []string
	ProxyDefaultRole      string
	OIDCIssuer            string
	OIDCClientID          string
	OIDCClientSecret      secret.Secret
	OIDCRedirectURL       string
	OIDCDeviceClientID    string
	OIDCScopes            []string
	OIDCDeviceScopes      []string
	OIDCRolesClaim        string
	OIDCOrgIDClaim        string
	OIDCApproverGroups    []string
	OIDCPlannerGroups     []string
	OIDCOperatorGroups    []string
	OIDCAllowedAudiences  []string
	LocalAuthEnable       bool
	LocalPasswordHash     string
	LocalUsername         string
	OperatorToken         secret.Secret
	OperatorTokenFile     string
	OperatorTokenRoles    []domain.Role
	OperatorTokenTenant   string
	AllowedOrigins        []string
	RequireMFA            bool
	RequireReasonOnReject bool

	FilesPolicyFile    string
	FilesSigningSecret secret.Secret

	BundlesDir                            string
	BundlesS3Endpoint                     string
	BundlesS3Bucket                       string
	BundlesS3Region                       string
	BundlesS3Access                       secret.Secret
	BundlesS3Secret                       secret.Secret
	WorkspaceSnapshotMaxBytes             int64
	WorkspaceSnapshotMaxUncompressedBytes int64

	HatchetURL       string
	HatchetGRPCURL   string
	HatchetTenant    string
	HatchetToken     secret.Secret
	HatchetTokenFile string

	ForgeKind          string
	ForgeURL           string
	ForgeToken         secret.Secret
	ForgeTokenFile     string
	ForgeWebhookSecret secret.Secret
	ForgeSyncInterval  time.Duration

	CIRehearsalEnable             bool
	CIRehearsalRepos              []string
	CIRehearsalInterval           time.Duration
	CIRehearsalTimeout            time.Duration
	CIRehearsalRunURLBase         string
	CIRehearsalBaseline           string
	CIRehearsalBaselineHashRepo   string
	CIRehearsalBaselineHashRef    string
	CIRehearsalBaselineHashPath   string
	CIRehearsalMaxRefreshFailures int
	CIRehearsalBoundaryPaths      map[string][]string
	GitHubAppID                   string
	GitHubAppInstallationID       int64
	GitHubAppPrivateKeyFile       string
	GitHubAppBaseURL              string
	DispatcherEnable              bool
	DispatcherInterval            time.Duration
	ReaperInterval                time.Duration
	DefaultInteractiveModel       string
	EscalationWebhookURL          string
	EscalationNtfyURL             string
	EscalationToken               secret.Secret
	OTLPEndpoint                  string
	SplitEgressURL                string
	SplitEgressTokenFile          string
	SplitACPURL                   string
	SplitACPTokenFile             string
	ReadOnlyMCP                   *romcp.Config
	EventIntakeEnable             bool
	EventIntakeTokenFile          string
	EventIntakeTokenTenant        string
	EventIntakeCooldown           time.Duration
	EventIntakeAllowMTLS          bool
	EventIntakeRequireMTLS        bool
	EventIntakeMTLSIDs            []string
	WorkstreamSpawnMCPPath        string
	WorkstreamSpawnAllowedFlow    []string

	// Pure egress role config
	Egress egress.Config

	// ACP gateway role config
	ACP acpgateway.Config
}

func parseFlags(args []string, stderr io.Writer) (Config, error) {
	fs := flag.NewFlagSet("ao-control", flag.ContinueOnError)
	if stderr != nil {
		fs.SetOutput(stderr)
	}

	var cfg Config
	var roleRaw string
	fs.StringVar(&roleRaw, "role", firstNonEmpty(os.Getenv("AO_ROLE"), string(RoleAll)), "runtime role: all, control, egress, or acp (env: AO_ROLE)")
	fs.StringVar(&cfg.ControlListen, "control-listen", firstNonEmpty(os.Getenv("AO_CONTROL_LISTEN"), DefaultControlListen), "control-plane HTTP listen address (env: AO_CONTROL_LISTEN)")
	fs.StringVar(&cfg.EgressListen, "egress-listen", firstNonEmpty(os.Getenv("AO_EGRESS_LISTEN"), DefaultEgressListen), "egress proxy HTTP listen address (env: AO_EGRESS_LISTEN)")
	fs.StringVar(&cfg.ACPListen, "acp-listen", firstNonEmpty(os.Getenv("AO_ACP_LISTEN"), DefaultACPListen), "ACP gateway HTTP listen address (env: AO_ACP_LISTEN)")
	fs.StringVar(&cfg.DeployEnv, "deploy-env", firstNonEmpty(os.Getenv("DEPLOY_ENV"), "dev"), "deployment environment tag (env: DEPLOY_ENV)")
	var platformAdminGroupsCSV string
	fs.StringVar(&platformAdminGroupsCSV, "platform-admin-groups", os.Getenv("AO_PLATFORM_ADMIN_GROUPS"), "comma-separated IdP groups granted cross-tenant platform admin privileges for tenant onboarding (env: AO_PLATFORM_ADMIN_GROUPS)")

	// Shared policy & internal tokens
	fs.StringVar(&cfg.WorkClassConfigFile, "workclass-config", os.Getenv("AO_WORKCLASS_CONFIG"), "optional declarative JSON WorkClass deployment overlay config (fail-closed on invalid overlay)")
	fs.TextVar(&cfg.ControlToken, "control-token", secret.New(os.Getenv("AO_CONTROL_TOKEN")), "internal control-plane bearer token (env: AO_CONTROL_TOKEN)")
	fs.StringVar(&cfg.ControlTokenFile, "control-token-file", firstNonEmpty(os.Getenv("CP_CONTROL_TOKEN_FILE"), os.Getenv("CONTROL_TOKEN_FILE")), "path to internal control bearer token file")
	fs.TextVar(&cfg.WorkerToken, "worker-token", secret.New(os.Getenv("AO_WORKER_TOKEN")), "least-privilege worker-fabric bearer token for mint/OTLP/ACP sandbox registration (env: AO_WORKER_TOKEN)")
	fs.StringVar(&cfg.WorkerTokenFile, "worker-token-file", os.Getenv("AO_WORKER_TOKEN_FILE"), "path to least-privilege worker-fabric bearer token file (env: AO_WORKER_TOKEN_FILE)")
	fs.StringVar(&cfg.ControlPlaneURL, "control-plane", firstNonEmpty(os.Getenv("CP_CONTROL_PLANE_URL"), os.Getenv("CONTROL_PLANE_URL")), "control-plane internal base URL used by split egress/acp roles")

	// Control-plane DB & planning store
	fs.StringVar(&cfg.DatabaseURL, "database-url", firstNonEmpty(os.Getenv("AO_DATABASE_URL"), os.Getenv("DATABASE_URL")), "PostgreSQL (CNPG) or sqlite:/// database URL (env: AO_DATABASE_URL)")
	fs.StringVar(&cfg.SQLitePath, "sqlite-path", os.Getenv("AO_SQLITE_PATH"), "SQLite fallback database path when -database-url is empty (empty uses :memory:)")
	fs.StringVar(&cfg.SpecStorePath, "spec-store", os.Getenv("AO_SPEC_STORE"), "optional local OpenSpec spec-store directory for PlanSyncer and declarative projects")
	fs.StringVar(&cfg.SpecStoreRepo, "spec-store-repo", os.Getenv("AO_SPEC_STORE_REPO"), "optional Git repo slug or URL (e.g. org/specs or https://...) cloned into -spec-store (defaults to workclasses.json planning_store.repo)")
	fs.StringVar(&cfg.SpecStoreBranch, "spec-store-branch", os.Getenv("AO_SPEC_STORE_BRANCH"), "optional Git branch for -spec-store-repo (defaults to workclasses.json planning_store.branch or main)")
	fs.DurationVar(&cfg.PlanSyncInterval, "plan-sync-interval", 30*time.Second, "PlanSyncer background poll interval")

	// Auth flags (all 4 coexisting modes)
	var trustedCIDRsCSV, allowedOriginsCSV, operatorTokenRolesCSV string
	var proxyApproverCSV, proxyPlannerCSV, proxyOperatorCSV string
	var oidcScopesRaw, oidcDeviceScopesRaw string
	var oidcApproverCSV, oidcPlannerCSV, oidcOperatorCSV, oidcAudiencesCSV string
	fs.TextVar(&cfg.SessionSecret, "session-secret", secret.New(os.Getenv("AO_SESSION_SECRET")), "HMAC-SHA256 secret signing session and OIDC login cookies")
	fs.StringVar(&cfg.SessionSecretFile, "session-secret-file", os.Getenv("AO_SESSION_SECRET_FILE"), "file containing HMAC-SHA256 session secret")
	fs.BoolVar(&cfg.CookieSecure, "cookie-secure", parseBoolEnv("AO_COOKIE_SECURE"), "set Secure attribute on session cookies")
	fs.BoolVar(&cfg.TrustProxyHeaders, "trust-proxy-headers", parseBoolEnv("AO_TRUST_PROXY_HEADERS"), "trust Authentik/reverse-proxy X-authentik-* and X-Forwarded-* headers")
	fs.StringVar(&trustedCIDRsCSV, "trusted-proxy-cidrs", os.Getenv("AO_TRUSTED_PROXY_CIDRS"), "comma-separated trusted reverse-proxy peer CIDRs")
	fs.BoolVar(&cfg.ProxyAuthEnable, "proxy-auth-enable", parseBoolEnv("AO_PROXY_AUTH_ENABLE"), "enable Authentik forward-auth mode")
	fs.StringVar(&proxyApproverCSV, "proxy-approver-groups", os.Getenv("AO_PROXY_APPROVER_GROUPS"), "comma-separated Authentik groups granting approver role")
	fs.StringVar(&proxyPlannerCSV, "proxy-planner-groups", os.Getenv("AO_PROXY_PLANNER_GROUPS"), "comma-separated Authentik groups granting planner role")
	fs.StringVar(&proxyOperatorCSV, "proxy-operator-groups", os.Getenv("AO_PROXY_OPERATOR_GROUPS"), "comma-separated Authentik groups granting operator role")
	fs.StringVar(&cfg.ProxyDefaultRole, "proxy-default-role", os.Getenv("AO_PROXY_DEFAULT_ROLE"), "optional non-approver baseline role for proxy users")
	fs.StringVar(&cfg.OIDCIssuer, "oidc-issuer", os.Getenv("AO_OIDC_ISSUER"), "OIDC issuer URL for PKCE/JWKS/Device-Flow")
	fs.StringVar(&cfg.OIDCClientID, "oidc-client-id", os.Getenv("AO_OIDC_CLIENT_ID"), "OIDC browser PKCE client ID")
	fs.TextVar(&cfg.OIDCClientSecret, "oidc-client-secret", secret.New(os.Getenv("AO_OIDC_CLIENT_SECRET")), "OIDC confidential client secret")
	fs.StringVar(&cfg.OIDCRedirectURL, "oidc-redirect-url", os.Getenv("AO_OIDC_REDIRECT_URL"), "OIDC browser callback redirect URL")
	fs.StringVar(&cfg.OIDCDeviceClientID, "oidc-device-client-id", os.Getenv("AO_OIDC_DEVICE_CLIENT_ID"), "OIDC RFC 8628 device flow client ID")
	fs.StringVar(&oidcScopesRaw, "oidc-scopes", os.Getenv("AO_OIDC_SCOPES"), "space- or comma-separated OIDC scopes for browser PKCE flow")
	fs.StringVar(&oidcDeviceScopesRaw, "oidc-device-scopes", os.Getenv("AO_OIDC_DEVICE_SCOPES"), "space- or comma-separated OIDC scopes for RFC 8628 device flow")
	fs.StringVar(&cfg.OIDCRolesClaim, "oidc-roles-claim", os.Getenv("AO_OIDC_ROLES_CLAIM"), "OIDC JWT groups/roles claim name(s), comma-separated (supports flat arrays or map-keyed claims)")
	fs.StringVar(&cfg.OIDCOrgIDClaim, "oidc-org-id-claim", os.Getenv("AO_OIDC_ORG_ID_CLAIM"), "optional OIDC JWT organization ID claim name(s), comma-separated")
	fs.StringVar(&oidcApproverCSV, "oidc-approver-groups", os.Getenv("AO_OIDC_APPROVER_GROUPS"), "comma-separated OIDC groups granting approver role")
	fs.StringVar(&oidcPlannerCSV, "oidc-planner-groups", os.Getenv("AO_OIDC_PLANNER_GROUPS"), "comma-separated OIDC groups granting planner role")
	fs.StringVar(&oidcOperatorCSV, "oidc-operator-groups", os.Getenv("AO_OIDC_OPERATOR_GROUPS"), "comma-separated OIDC groups granting operator role")
	fs.StringVar(&oidcAudiencesCSV, "oidc-allowed-audiences", os.Getenv("AO_OIDC_ALLOWED_AUDIENCES"), "comma-separated OIDC allowed JWT audiences")
	fs.BoolVar(&cfg.LocalAuthEnable, "local-auth-enable", parseBoolEnv("AO_LOCAL_AUTH_ENABLE"), "enable local scrypt password login for dev")
	fs.StringVar(&cfg.LocalPasswordHash, "local-password-hash", os.Getenv("AO_LOCAL_PASSWORD_HASH"), "local scrypt password hash")
	fs.StringVar(&cfg.LocalUsername, "local-username", firstNonEmpty(os.Getenv("AO_LOCAL_USERNAME"), "operator"), "local dev login username")
	fs.TextVar(&cfg.OperatorToken, "operator-token", secret.New(os.Getenv("AO_OPERATOR_TOKEN")), "static Bearer operator token (defaults to least-privilege operator role only)")
	fs.StringVar(&cfg.OperatorTokenFile, "operator-token-file", os.Getenv("AO_OPERATOR_TOKEN_FILE"), "file containing static Bearer operator token")
	fs.StringVar(&operatorTokenRolesCSV, "operator-token-roles", os.Getenv("AO_OPERATOR_TOKEN_ROLES"), "optional comma-separated canonical roles for static --operator-token (operator,planner,approver; env: AO_OPERATOR_TOKEN_ROLES)")
	fs.StringVar(&cfg.OperatorTokenTenant, "operator-token-tenant", os.Getenv("AO_OPERATOR_TOKEN_TENANT"), "required tenant ID pinning static --operator-token (env: AO_OPERATOR_TOKEN_TENANT)")
	fs.StringVar(&allowedOriginsCSV, "allowed-origins", os.Getenv("AO_ALLOWED_ORIGINS"), "comma-separated extra allowed CSRF/WS origins")
	fs.BoolVar(&cfg.RequireMFA, "require-mfa", parseBoolEnv("AO_REQUIRE_MFA"), "require MFA amr claim for approver actions")
	fs.BoolVar(&cfg.RequireReasonOnReject, "require-reason-on-reject", false, "require non-empty reason on story rejection")

	// Files policy & bundles/checkpoints
	fs.StringVar(&cfg.FilesPolicyFile, "files-policy", os.Getenv("AO_FILES_POLICY"), "optional files-policy.json path")
	fs.TextVar(&cfg.FilesSigningSecret, "files-signing-secret", secret.New(os.Getenv("AO_FILES_SIGNING_SECRET")), "HMAC-SHA256 secret for WebDAV files:// capability grants")
	fs.StringVar(&cfg.BundlesDir, "bundles-dir", os.Getenv("AO_BUNDLES_DIR"), "local filesystem root for /api/v1/bundles and /api/v1/checkpoints")
	fs.StringVar(&cfg.BundlesS3Endpoint, "bundles-s3-endpoint", os.Getenv("AO_BUNDLES_S3_ENDPOINT"), "optional S3/MinIO endpoint for shared bundle/checkpoint storage")
	fs.StringVar(&cfg.BundlesS3Bucket, "bundles-s3-bucket", os.Getenv("AO_BUNDLES_S3_BUCKET"), "S3/MinIO bucket for bundle/checkpoint storage")
	fs.StringVar(&cfg.BundlesS3Region, "bundles-s3-region", firstNonEmpty(os.Getenv("AO_BUNDLES_S3_REGION"), "us-east-1"), "S3/MinIO region")
	fs.TextVar(&cfg.BundlesS3Access, "bundles-s3-access-key", secret.New(os.Getenv("AO_BUNDLES_S3_ACCESS_KEY")), "S3/MinIO access key")
	fs.TextVar(&cfg.BundlesS3Secret, "bundles-s3-secret-key", secret.New(os.Getenv("AO_BUNDLES_S3_SECRET_KEY")), "S3/MinIO secret key")
	fs.Int64Var(&cfg.WorkspaceSnapshotMaxBytes, "workspace-snapshot-max-bytes", parseInt64EnvOr("AO_WORKSPACE_SNAPSHOT_MAX_BYTES", apihttp.DefaultMaxWorkspaceSnapshotBytes), "maximum compressed .tar.gz Tier 1 workspace snapshot upload size in bytes")
	fs.Int64Var(&cfg.WorkspaceSnapshotMaxUncompressedBytes, "workspace-snapshot-max-uncompressed-bytes", parseInt64EnvOr("AO_WORKSPACE_SNAPSHOT_MAX_UNCOMPRESSED_BYTES", apihttp.DefaultMaxWorkspaceSnapshotUncompressedBytes), "maximum uncompressed Tier 1 workspace snapshot size threshold in bytes")

	// Hatchet, forge sync, CI rehearsal, dispatcher, escalations, split-role URLs
	fs.StringVar(&cfg.HatchetURL, "hatchet-url", firstNonEmpty(os.Getenv("CP_HATCHET_URL"), os.Getenv("HATCHET_URL")), "Hatchet v1 REST API base URL")
	fs.StringVar(&cfg.HatchetGRPCURL, "hatchet-grpc-url", os.Getenv("CP_HATCHET_GRPC_URL"), "Hatchet engine gRPC URL")
	fs.StringVar(&cfg.HatchetTenant, "hatchet-tenant", firstNonEmpty(os.Getenv("CP_HATCHET_TENANT"), os.Getenv("HATCHET_TENANT")), "Hatchet tenant UUID")
	fs.TextVar(&cfg.HatchetToken, "hatchet-token", secret.New(os.Getenv("HATCHET_TOKEN")), "Hatchet API bearer token")
	fs.StringVar(&cfg.HatchetTokenFile, "hatchet-token-file", firstNonEmpty(os.Getenv("CP_HATCHET_TOKEN_FILE"), os.Getenv("HATCHET_TOKEN_FILE")), "file containing Hatchet bearer token")

	var ciRehearsalReposCSV, ciRehearsalBoundaryPathsRaw string
	fs.StringVar(&cfg.ForgeKind, "forge-kind", os.Getenv("AO_FORGE_KIND"), "forge kind: github or forgejo")
	fs.StringVar(&cfg.ForgeURL, "forge-url", os.Getenv("AO_FORGE_URL"), "GitHub or Forgejo API base URL")
	fs.TextVar(&cfg.ForgeToken, "forge-token", secret.New(os.Getenv("AO_FORGE_TOKEN")), "forge API bearer token")
	fs.StringVar(&cfg.ForgeTokenFile, "forge-token-file", os.Getenv("AO_FORGE_TOKEN_FILE"), "file containing forge API token")
	fs.TextVar(&cfg.ForgeWebhookSecret, "forge-webhook-secret", secret.New(os.Getenv("AO_FORGE_WEBHOOK_SECRET")), "HMAC secret verifying /api/v1/webhooks/{forge}")
	fs.DurationVar(&cfg.ForgeSyncInterval, "forge-sync-interval", 60*time.Second, "forge sync background poll interval")

	fs.BoolVar(&cfg.CIRehearsalEnable, "ci-rehearsal-enable", parseBoolEnv("AO_CI_REHEARSAL_ENABLE"), "enable /api/v1/ci/rehearse and outbound GitHub App PR poller")
	fs.StringVar(&ciRehearsalReposCSV, "ci-rehearsal-repos", os.Getenv("AO_CI_REHEARSAL_REPOS"), "comma-separated owner/repo allowlist for warm-vm CI rehearsal")
	fs.DurationVar(&cfg.CIRehearsalInterval, "ci-rehearsal-interval", 20*time.Second, "outbound CI rehearsal PR poll interval")
	fs.DurationVar(&cfg.CIRehearsalTimeout, "ci-rehearsal-timeout", parseDurationEnv("AO_CI_REHEARSAL_TIMEOUT", 75*time.Minute), "fail-closed upper bound waiting for one warm-vm CI rehearsal")
	fs.StringVar(&cfg.CIRehearsalRunURLBase, "ci-rehearsal-run-url-base", os.Getenv("AO_CI_REHEARSAL_RUN_URL_BASE"), "optional Hatchet UI base URL for warm-vm Check Run details_url (e.g. https://hatchet.example.com)")
	fs.StringVar(&cfg.CIRehearsalBaseline, "ci-rehearsal-baseline", os.Getenv("AO_CI_REHEARSAL_BASELINE"), "canonical warm nested-VM baseline name (default: ci-base)")
	fs.StringVar(&cfg.CIRehearsalBaselineHashRepo, "ci-rehearsal-baseline-hash-repo", os.Getenv("AO_CI_REHEARSAL_BASELINE_HASH_REPO"), "optional owner/repo publishing the canonical target OS-layer hash file")
	fs.StringVar(&cfg.CIRehearsalBaselineHashRef, "ci-rehearsal-baseline-hash-ref", os.Getenv("AO_CI_REHEARSAL_BASELINE_HASH_REF"), "optional git ref for the target OS-layer hash file")
	fs.StringVar(&cfg.CIRehearsalBaselineHashPath, "ci-rehearsal-baseline-hash-path", os.Getenv("AO_CI_REHEARSAL_BASELINE_HASH_PATH"), "optional repository-relative path to the target OS-layer hash file")
	fs.IntVar(&cfg.CIRehearsalMaxRefreshFailures, "ci-rehearsal-max-refresh-failures", int(parseInt64Env("AO_CI_REHEARSAL_MAX_REFRESH_FAILURES")), "consecutive baseline refresh failure limit per OS hash before failing closed (default: 2)")
	fs.StringVar(&ciRehearsalBoundaryPathsRaw, "ci-rehearsal-boundary-paths", os.Getenv("AO_CI_REHEARSAL_BOUNDARY_PATHS"), "optional JSON map or JSON file path scoping warm-vm per repository: {\"owner/repo\":[\"glob/**\"]}")
	fs.StringVar(&cfg.GitHubAppID, "github-app-id", os.Getenv("AO_GITHUB_APP_ID"), "GitHub App ID or client ID for scoped forge tokens and CI rehearsal")
	fs.Int64Var(&cfg.GitHubAppInstallationID, "github-app-installation-id", parseInt64Env("AO_GITHUB_APP_INSTALLATION_ID"), "GitHub App installation ID")
	fs.StringVar(&cfg.GitHubAppPrivateKeyFile, "github-app-key-file", os.Getenv("AO_GITHUB_APP_KEY_FILE"), "GitHub App PEM private key path")
	fs.StringVar(&cfg.GitHubAppBaseURL, "github-app-base-url", os.Getenv("AO_GITHUB_APP_BASE_URL"), "optional GitHub API base URL override")

	fs.BoolVar(&cfg.DispatcherEnable, "dispatcher-enable", parseBoolEnv("AO_DISPATCHER_ENABLE"), "enable /api/v1/dispatcher/* and background story dispatcher loop")
	fs.DurationVar(&cfg.DispatcherInterval, "dispatcher-interval", 15*time.Second, "story dispatcher poll interval")
	fs.DurationVar(&cfg.ReaperInterval, "reaper-interval", 30*time.Second, "idle interactive session reaper interval")
	fs.StringVar(&cfg.DefaultInteractiveModel, "default-model", os.Getenv("AO_DEFAULT_MODEL"), "default model alias for interactive sessions")

	fs.StringVar(&cfg.EscalationWebhookURL, "escalation-webhook-url", os.Getenv("AO_ESCALATION_WEBHOOK_URL"), "optional webhook URL for human-attention escalations")
	fs.StringVar(&cfg.EscalationNtfyURL, "escalation-ntfy-url", os.Getenv("AO_ESCALATION_NTFY_URL"), "optional ntfy topic URL for human-attention escalations")
	fs.TextVar(&cfg.EscalationToken, "escalation-token", secret.New(os.Getenv("AO_ESCALATION_TOKEN")), "optional bearer token for escalation backend")
	fs.StringVar(&cfg.OTLPEndpoint, "otlp-endpoint", os.Getenv("OTLP_ENDPOINT"), "optional OTLP/HTTP collector endpoint (e.g. http://otel-collector:4318)")

	fs.StringVar(&cfg.SplitEgressURL, "egress-url", firstNonEmpty(os.Getenv("AO_EGRESS_URL"), os.Getenv("EGRESS_URL")), "egress HTTP base URL used by split --role=control and acp pi-http")
	fs.StringVar(&cfg.SplitEgressTokenFile, "egress-token-file", os.Getenv("EGRESS_TOKEN_FILE"), "optional bearer token file for split egress calls")
	fs.StringVar(&cfg.SplitACPURL, "acp-url", firstNonEmpty(os.Getenv("AO_ACP_URL"), os.Getenv("ACP_GATEWAY_URL")), "ACP gateway HTTP base URL used by split --role=control")
	fs.StringVar(&cfg.SplitACPTokenFile, "acp-token-file", os.Getenv("AO_ACP_TOKEN_FILE"), "optional bearer token file for split ACP calls")

	// Read-only MCP (romcp) — mounted strictly on control / all roles
	var roMCPEnable bool
	var roMCPConfigFile, roMCPAllowedFlows string
	var roMCP romcp.Config
	fs.BoolVar(&roMCPEnable, "readonly-mcp-enable", false, "enable /mcp/ro/* read-only MCP endpoints on control role (env: CP_READONLY_MCP_ENABLE)")
	fs.StringVar(&roMCPConfigFile, "readonly-mcp-config", os.Getenv("CP_READONLY_MCP_CONFIG"), "optional JSON config file for /mcp/ro/*")
	fs.StringVar(&roMCP.RoutePrefix, "readonly-mcp-prefix", "", "URL prefix for read-only MCP routes (default /mcp/ro)")
	fs.StringVar(&roMCPAllowedFlows, "readonly-mcp-allowed-flows", "", "comma-separated job-token flows admitted for /mcp/ro/*")
	fs.IntVar(&roMCP.MaxResponseBytes, "readonly-mcp-max-response-bytes", 0, "max JSON payload bytes per /mcp/ro/* response")
	fs.DurationVar(&roMCP.RequestTimeout, "readonly-mcp-timeout", 0, "upstream timeout for /mcp/ro/* calls")
	fs.StringVar(&roMCP.OpenObserve.BaseURL, "openobserve-url", "", "OpenObserve base URL for openobserve-ro MCP")
	fs.StringVar(&roMCP.OpenObserve.Org, "openobserve-org", "", "OpenObserve organization")
	fs.StringVar(&roMCP.OpenObserve.LogsStream, "openobserve-logs-stream", "", "OpenObserve default logs stream")
	fs.StringVar(&roMCP.OpenObserve.TracesStream, "openobserve-traces-stream", "", "OpenObserve default traces stream")
	fs.StringVar(&roMCP.OpenObserve.TokenFile, "openobserve-token-file", "", "OpenObserve bearer token file")
	fs.StringVar(&roMCP.OpenObserve.Username, "openobserve-user", "", "OpenObserve basic auth username")
	fs.StringVar(&roMCP.OpenObserve.PasswordFile, "openobserve-password-file", "", "OpenObserve basic auth password file")
	fs.StringVar(&roMCP.Cluster.APIServerURL, "k8s-api-url", "", "Kubernetes API server URL for cluster-ro MCP")
	fs.StringVar(&roMCP.Cluster.TokenFile, "k8s-token-file", "", "Kubernetes bearer token file")
	fs.StringVar(&roMCP.Cluster.CAFile, "k8s-ca-file", "", "Kubernetes CA cert file")
	fs.StringVar(&roMCP.Cluster.DefaultNamespace, "k8s-default-namespace", "", "Kubernetes default namespace for cluster-ro MCP")
	fs.StringVar(&roMCP.FactoryState.ZotURL, "zot-url", "", "zot OCI registry URL for factory-state MCP")
	fs.StringVar(&roMCP.FactoryState.ZotTokenFile, "zot-token-file", "", "zot bearer token file")
	fs.StringVar(&roMCP.FactoryState.ZotUsername, "zot-user", "", "zot basic auth username")
	fs.StringVar(&roMCP.FactoryState.ZotPasswordFile, "zot-password-file", "", "zot basic auth password file")

	// Event intake (/v1/events/intake) — mounted strictly on control / all roles
	var intakeMTLSIDsCSV, wsSpawnAllowedFlowsCSV string
	fs.BoolVar(&cfg.EventIntakeEnable, "event-intake-enable", false, "enable POST /v1/events/intake on control role (env: CP_EVENT_INTAKE_ENABLE)")
	fs.StringVar(&cfg.EventIntakeTokenFile, "event-intake-token-file", os.Getenv("CP_EVENT_INTAKE_TOKEN_FILE"), "dedicated bearer token file for POST /v1/events/intake")
	fs.StringVar(&cfg.EventIntakeTokenTenant, "event-intake-token-tenant", os.Getenv("CP_EVENT_INTAKE_TOKEN_TENANT"), "optional tenant ID pinning static -event-intake-token-file (env: CP_EVENT_INTAKE_TOKEN_TENANT)")
	fs.DurationVar(&cfg.EventIntakeCooldown, "event-intake-cooldown", 0, "per-(source, fingerprint) dedupe cooldown duration (default 5m)")
	fs.BoolVar(&cfg.EventIntakeAllowMTLS, "event-intake-allow-mtls", false, "allow verified mTLS client certs on POST /v1/events/intake")
	fs.BoolVar(&cfg.EventIntakeRequireMTLS, "event-intake-require-mtls", false, "require verified mTLS client certs on POST /v1/events/intake")
	fs.StringVar(&intakeMTLSIDsCSV, "event-intake-mtls-identities", os.Getenv("CP_EVENT_INTAKE_MTLS_IDENTITIES"), "comma-separated allowed mTLS SAN/CN identities for /v1/events/intake")
	fs.StringVar(&cfg.WorkstreamSpawnMCPPath, "workstream-spawn-mcp-path", os.Getenv("AO_WORKSTREAM_SPAWN_MCP_PATH"), "optional dedicated path for steward spawn_workstream MCP (e.g. /mcp/spawn)")
	fs.StringVar(&wsSpawnAllowedFlowsCSV, "workstream-spawn-allowed-flows", os.Getenv("CP_WORKSTREAM_MCP_ALLOWED_FLOWS"), "comma-separated job-token flows for steward spawn_workstream MCP")

	// Pure Egress role flags
	var lp egress.LiveProof
	var ft egress.ForgeTokens
	var llm egress.LLMMetering
	var llmHosts, llmGatewayConfig string
	var allowSessionTokens bool
	fs.StringVar(&cfg.Egress.IdentityHeader, "identity-header", egress.DefaultIdentityHeader, "worker identity header name")
	fs.DurationVar(&cfg.Egress.ForgeHydrateTTL, "forge-hydrate-ttl", 0, "local cache TTL for on-demand hydrated ForgeTokens (default 5m)")
	fs.StringVar(&cfg.Egress.Nono, "nono", firstNonEmpty(os.Getenv("AO_NONO_ADDR"), "nono:7690"), "nono proxy host:port")
	fs.TextVar(&cfg.Egress.NonoPass, "nono-pass", secret.New(os.Getenv("AO_NONO_PASS")), "in-memory nono proxy credential")
	fs.StringVar(&cfg.Egress.NonoPassFile, "nono-pass-file", firstNonEmpty(os.Getenv("AO_NONO_PASS_FILE"), "/run/secrets/nono-pass"), "path to nono proxy credential file")
	fs.StringVar(&lp.Nono, "live-proof-nono", "", "live-proof nono proxy host:port")
	fs.StringVar(&lp.JobsFile, "live-proof-jobs-file", "", "live-proof active jobs file")
	fs.StringVar(&ft.Nono, "forge-nono", "", "nono binary path for per-attempt GitHub token proxies")
	fs.StringVar(&ft.CACert, "forge-ca-cert", "", "CA cert for forge/LLM TLS interception")
	fs.StringVar(&ft.CAKey, "forge-ca-key", "", "CA key for forge/LLM TLS interception")
	fs.StringVar(&ft.Dir, "forge-dir", "", "tmpfs directory for registered attempt forge token files")
	fs.StringVar(&llmHosts, "llm-hosts", "", "comma-separated LLM provider hosts to meter via TLS interception")
	fs.StringVar(&llm.CACert, "llm-ca-cert", "", "CA cert for LLM TLS interception (defaults to -forge-ca-cert)")
	fs.StringVar(&llm.CAKey, "llm-ca-key", "", "CA key for LLM TLS interception (defaults to -forge-ca-key)")
	fs.StringVar(&llm.PricingFile, "llm-pricing-file", "", "optional versioned JSON model pricing config")
	fs.StringVar(&llm.StateFile, "llm-state-file", "", "optional persistent quota/override state file")
	fs.Float64Var(&llm.Limits.JobMaxUSD, "llm-job-max-usd", 0, "hard per-job LLM USD ceiling")
	fs.Float64Var(&llm.Limits.JobSoftUSD, "llm-job-soft-usd", 0, "soft per-job LLM USD threshold")
	fs.Int64Var(&llm.Limits.JobMaxTokens, "llm-job-max-tokens", 0, "hard per-job LLM token ceiling")
	fs.Float64Var(&llm.Limits.WorkstreamMaxUSD, "llm-workstream-max-usd", 0, "hard per-workstream LLM USD ceiling")
	fs.Float64Var(&llm.Limits.WorkstreamSoftUSD, "llm-workstream-soft-usd", 0, "soft per-workstream LLM USD threshold")
	fs.Int64Var(&llm.Limits.WorkstreamMaxTokens, "llm-workstream-max-tokens", 0, "hard per-workstream LLM token ceiling")
	fs.Float64Var(&llm.Limits.PrincipalMaxUSD, "llm-principal-max-usd", 0, "hard per-principal LLM USD ceiling")
	fs.Float64Var(&llm.Limits.PrincipalSoftUSD, "llm-principal-soft-usd", 0, "soft per-principal LLM USD threshold")
	fs.Int64Var(&llm.Limits.PrincipalMaxTokens, "llm-principal-max-tokens", 0, "hard per-principal LLM token ceiling")
	fs.Float64Var(&llm.Limits.SessionMaxUSD, "llm-session-max-usd", 0, "hard per-session LLM USD ceiling")
	fs.Float64Var(&llm.Limits.SessionSoftUSD, "llm-session-soft-usd", 0, "soft per-session LLM USD threshold")
	fs.Int64Var(&llm.Limits.SessionMaxTokens, "llm-session-max-tokens", 0, "hard per-session LLM token ceiling")
	fs.IntVar(&llm.Limits.MaxRequestsPerMin, "llm-max-rpm", 0, "sliding-window max LLM requests per minute per job")
	fs.IntVar(&llm.Limits.MaxIdenticalLoops, "llm-max-identical-loops", 0, "max consecutive identical LLM requests/errors per job")
	fs.StringVar(&llmGatewayConfig, "llm-gateway-config", "", "optional declarative JSON LLM gateway config")
	fs.StringVar(&cfg.Egress.GatewayInternalTokenFile, "llm-gateway-internal-token-file", os.Getenv("CP_LLM_GATEWAY_INTERNAL_TOKEN_FILE"), "bearer token file for cluster-internal /v1/llm/* callers")
	fs.BoolVar(&allowSessionTokens, "allow-session-tokens", false, "admit verified interactive session tokens on /v1/llm/* (env: CP_ALLOW_SESSION_TOKENS)")
	fs.StringVar(&cfg.Egress.SessionIntrospectURL, "session-introspect-url", os.Getenv("CP_SESSION_INTROSPECT_URL"), "optional dedicated session-token introspection URL")

	// ACP gateway role flags
	fs.StringVar(&cfg.ACP.ConfigFile, "acp-gateway-config", os.Getenv("AO_ACP_GATEWAY_CONFIG"), "declarative JSON policy config (acp-gateway.json)")
	fs.StringVar(&cfg.ACP.QuotaStateFile, "acp-quota-state-file", "", "persistent JSON file for ACP subscription quota windows")
	fs.StringVar(&cfg.ACP.WorkBaseDir, "acp-work-dir", "", "base directory for isolated empty per-session ACP workdirs")
	fs.StringVar(&cfg.ACP.CredentialBaseDir, "acp-cred-dir", os.Getenv("ACP_GATEWAY_CRED_DIR"), "pod-local emptyDir directory for OpenBao-hydrated per-user credentials")
	fs.StringVar(&cfg.ACP.OpenBao.Addr, "openbao-addr", os.Getenv("OPENBAO_ADDR"), "OpenBao base URL for per-user provider custody")
	fs.StringVar(&cfg.ACP.OpenBao.TokenFile, "openbao-token-file", os.Getenv("OPENBAO_TOKEN_FILE"), "OpenBao token file")
	fs.StringVar(&cfg.ACP.OpenBao.Mount, "openbao-mount", acpgateway.DefaultOpenBaoMount, "OpenBao KV v2 mount name")
	fs.StringVar(&cfg.ACP.OpenBao.PathPrefix, "openbao-path-prefix", acpgateway.DefaultOpenBaoPathPrefix, "OpenBao KV path prefix")
	fs.StringVar(&cfg.ACP.OpenBao.Namespace, "openbao-namespace", os.Getenv("OPENBAO_NAMESPACE"), "optional OpenBao namespace")
	fs.StringVar(&cfg.ACP.OpenBao.CAFile, "openbao-ca-file", os.Getenv("OPENBAO_CA_FILE"), "optional CA cert PEM for OpenBao HTTPS")
	fs.BoolVar(&cfg.ACP.OpenBao.AllowHTTP, "allow-http-openbao", false, "permit plain http:// OpenBao URLs (tests only)")
	fs.BoolVar(&cfg.ACP.AllowLoopbackSandboxURL, "allow-loopback-sandbox", false, "permit loopback sandboxmcp http:// URLs (tests only)")

	if err := fs.Parse(args); err != nil {
		return Config{}, err
	}
	if err := validateParsedSecrets(cfg); err != nil {
		return Config{}, err
	}

	role, err := ParseRole(roleRaw)
	if err != nil {
		return Config{}, err
	}
	cfg.Role = role

	// Always validate -workclass-config fail-closed whenever provided!
	workclasses, err := workclass.LoadOverlay(cfg.WorkClassConfigFile)
	if err != nil {
		return Config{}, err
	}
	cfg.WorkClasses = workclasses

	opRoles, err := parseOperatorTokenRoles(operatorTokenRolesCSV)
	if err != nil {
		return Config{}, err
	}
	cfg.OperatorTokenRoles = opRoles

	cfg.TrustedProxyCIDRs = splitCSV(trustedCIDRsCSV)
	if cfg.TrustProxyHeaders && len(cfg.TrustedProxyCIDRs) == 0 {
		return Config{}, fmt.Errorf("-trusted-proxy-cidrs must not be empty when -trust-proxy-headers is enabled")
	}
	cfg.ProxyApproverGroups = splitCSV(proxyApproverCSV)
	cfg.ProxyPlannerGroups = splitCSV(proxyPlannerCSV)
	cfg.ProxyOperatorGroups = splitCSV(proxyOperatorCSV)
	cfg.OIDCScopes = splitCSV(oidcScopesRaw)
	cfg.OIDCDeviceScopes = splitCSV(oidcDeviceScopesRaw)
	cfg.OIDCApproverGroups = splitCSV(oidcApproverCSV)
	cfg.OIDCPlannerGroups = splitCSV(oidcPlannerCSV)
	cfg.OIDCOperatorGroups = splitCSV(oidcOperatorCSV)
	cfg.OIDCAllowedAudiences = splitCSV(oidcAudiencesCSV)
	cfg.AllowedOrigins = splitCSV(allowedOriginsCSV)
	cfg.PlatformAdminGroups = splitCSV(platformAdminGroupsCSV)
	cfg.CIRehearsalRepos = splitCSV(ciRehearsalReposCSV)
	if strings.TrimSpace(ciRehearsalBoundaryPathsRaw) != "" {
		boundaries, berr := parseBoundaryPathsJSON(ciRehearsalBoundaryPathsRaw)
		if berr != nil {
			return Config{}, fmt.Errorf("-ci-rehearsal-boundary-paths: %w", berr)
		}
		cfg.CIRehearsalBoundaryPaths = boundaries
	}
	cfg.EventIntakeMTLSIDs = splitCSV(intakeMTLSIDsCSV)
	cfg.WorkstreamSpawnAllowedFlow = splitCSV(wsSpawnAllowedFlowsCSV)

	if cfg.Egress.ForgeHydrateTTL < 0 {
		return Config{}, fmt.Errorf("-forge-hydrate-ttl=%s: want non-negative duration", cfg.Egress.ForgeHydrateTTL)
	}
	allowSess, err := resolveBoolOptIn(allowSessionTokens, "CP_ALLOW_SESSION_TOKENS")
	if err != nil {
		return Config{}, err
	}
	cfg.Egress.AllowSessionTokens = allowSess
	cfg.Egress.ControlToken = cfg.ControlToken
	cfg.Egress.ControlTokenFile = cfg.ControlTokenFile
	cfg.Egress.ControlPlane = cfg.ControlPlaneURL
	cfg.Egress.WorkClasses = cfg.WorkClasses

	if lp.Nono != "" || lp.JobsFile != "" {
		cfg.Egress.LiveProof = &lp
	}
	if ft.Nono != "" || ft.CACert != "" || ft.CAKey != "" || ft.Dir != "" {
		cfg.Egress.ForgeTokens = &ft
	}
	if cfg.Role.runsEgress() {
		gw, gwErr := egress.LoadLLMGatewayConfig(llmGatewayConfig)
		if gwErr != nil {
			return Config{}, gwErr
		}
		cfg.Egress.LLMGateway = gw
		if strings.TrimSpace(llmHosts) != "" {
			for h := range strings.SplitSeq(llmHosts, ",") {
				if h = strings.TrimSpace(h); h != "" {
					llm.Hosts = append(llm.Hosts, h)
				}
			}
		}
		llm.OTLPEndpoint = firstNonEmpty(llm.OTLPEndpoint, cfg.OTLPEndpoint)
		llm.DeployEnv = cfg.DeployEnv
		if len(llm.Hosts) > 0 || gw != nil {
			if llm.CACert == "" {
				llm.CACert = ft.CACert
			}
			if llm.CAKey == "" {
				llm.CAKey = ft.CAKey
			}
			cfg.Egress.LLMMetering = &llm
		}
	}

	// ACP role config propagation
	cfg.ACP.ControlToken = cfg.ControlToken
	cfg.ACP.ControlTokenFile = cfg.ControlTokenFile
	cfg.ACP.ControlPlaneURL = cfg.ControlPlaneURL
	cfg.ACP.IdentityHeader = cfg.Egress.IdentityHeader
	cfg.ACP.OTLPEndpoint = cfg.OTLPEndpoint
	cfg.ACP.DeployEnv = cfg.DeployEnv
	cfg.ACP.EgressURL = cfg.SplitEgressURL
	cfg.ACP.EgressTokenFile = cfg.SplitEgressTokenFile
	cfg.ACP.RequireStatusAuth = true

	// Control-only features (NEVER parsed/mounted in --role=egress or --role=acp!)
	if cfg.Role.runsControl() {
		roCfg, roErr := resolveReadOnlyMCPConfig(roMCPEnable, roMCPConfigFile, roMCPAllowedFlows, roMCP)
		if roErr != nil {
			return Config{}, roErr
		}
		cfg.ReadOnlyMCP = roCfg

		intakeEnabled, intakeErr := resolveBoolOptIn(cfg.EventIntakeEnable, "CP_EVENT_INTAKE_ENABLE")
		if intakeErr != nil {
			return Config{}, intakeErr
		}
		cfg.EventIntakeEnable = intakeEnabled
		if cfg.EventIntakeCooldown < 0 {
			return Config{}, fmt.Errorf("-event-intake-cooldown=%s: want positive duration", cfg.EventIntakeCooldown)
		}
		if cfg.EventIntakeCooldown == 0 {
			if raw := strings.TrimSpace(os.Getenv("CP_EVENT_INTAKE_COOLDOWN")); raw != "" {
				d, parseErr := time.ParseDuration(raw)
				if parseErr != nil || d <= 0 {
					return Config{}, fmt.Errorf("CP_EVENT_INTAKE_COOLDOWN=%q: want positive duration", raw)
				}
				cfg.EventIntakeCooldown = d
			}
		}
		allowMTLS, err := resolveBoolOptIn(cfg.EventIntakeAllowMTLS, "CP_EVENT_INTAKE_ALLOW_MTLS")
		if err != nil {
			return Config{}, err
		}
		cfg.EventIntakeAllowMTLS = allowMTLS
		requireMTLS, err := resolveBoolOptIn(cfg.EventIntakeRequireMTLS, "CP_EVENT_INTAKE_REQUIRE_MTLS")
		if err != nil {
			return Config{}, err
		}
		cfg.EventIntakeRequireMTLS = requireMTLS
	}

	return cfg, nil
}

func validateParsedSecrets(cfg Config) error {
	checks := []struct {
		name string
		val  secret.Secret
	}{
		{"control-token", cfg.ControlToken},
		{"worker-token", cfg.WorkerToken},
		{"session-secret", cfg.SessionSecret},
		{"oidc-client-secret", cfg.OIDCClientSecret},
		{"operator-token", cfg.OperatorToken},
		{"files-signing-secret", cfg.FilesSigningSecret},
		{"bundles-s3-access-key", cfg.BundlesS3Access},
		{"bundles-s3-secret-key", cfg.BundlesS3Secret},
		{"hatchet-token", cfg.HatchetToken},
		{"forge-token", cfg.ForgeToken},
		{"forge-webhook-secret", cfg.ForgeWebhookSecret},
		{"escalation-token", cfg.EscalationToken},
		{"nono-pass", cfg.Egress.NonoPass},
	}
	for _, c := range checks {
		if strings.TrimSpace(c.val.Expose()) == secret.Redacted {
			return fmt.Errorf("-%s: refusing to accept redacted placeholder %q", c.name, secret.Redacted)
		}
	}
	return nil
}

func (c Config) buildAuthConfig() (apihttp.AuthConfig, error) {
	sessionSecret := strings.TrimSpace(c.SessionSecret.Expose())
	if sessionSecret == "" && strings.TrimSpace(c.SessionSecretFile) != "" {
		s, err := readTrimmedSecret(c.SessionSecretFile)
		if err != nil {
			return apihttp.AuthConfig{}, fmt.Errorf("read session secret file: %w", err)
		}
		sessionSecret = s
	}

	var bearerTokens []apihttp.BearerTokenConfig
	opTok := strings.TrimSpace(c.OperatorToken.Expose())
	if opTok == "" && strings.TrimSpace(c.OperatorTokenFile) != "" {
		s, err := readTrimmedSecret(c.OperatorTokenFile)
		if err != nil {
			return apihttp.AuthConfig{}, fmt.Errorf("read operator token file: %w", err)
		}
		opTok = s
	}
	if opTok != "" {
		roles := []domain.Role{domain.RoleOperator}
		if len(c.OperatorTokenRoles) > 0 {
			roles = make([]domain.Role, 0, len(c.OperatorTokenRoles))
			for _, r := range c.OperatorTokenRoles {
				norm := domain.Role(strings.ToLower(strings.TrimSpace(string(r))))
				if !domain.IsValidRole(norm) {
					return apihttp.AuthConfig{}, fmt.Errorf("invalid operator token role %q: want operator, planner, or approver", r)
				}
				roles = append(roles, norm)
			}
		}
		opTenant := domain.TenantID(c.OperatorTokenTenant).Normalized()
		if err := opTenant.Validate(); err != nil {
			return apihttp.AuthConfig{}, fmt.Errorf("-operator-token-tenant is required when -operator-token is set: %w", err)
		}
		bearerTokens = append(bearerTokens, apihttp.BearerTokenConfig{
			Token:    opTok,
			TenantID: opTenant,
			Subject:  "operator",
			Username: "operator",
			Name:     "Operator",
			Roles:    roles,
		})
	}

	var oidcCfg *apihttp.OIDCConfig
	if strings.TrimSpace(c.OIDCIssuer) != "" {
		oidcCfg = &apihttp.OIDCConfig{
			Issuer:           strings.TrimSpace(c.OIDCIssuer),
			ClientID:         strings.TrimSpace(c.OIDCClientID),
			ClientSecret:     strings.TrimSpace(c.OIDCClientSecret.Expose()),
			RedirectURL:      strings.TrimSpace(c.OIDCRedirectURL),
			Scopes:           c.OIDCScopes,
			RolesClaim:       strings.TrimSpace(c.OIDCRolesClaim),
			OrgIDClaim:       strings.TrimSpace(c.OIDCOrgIDClaim),
			ApproverGroups:   c.OIDCApproverGroups,
			PlannerGroups:    c.OIDCPlannerGroups,
			OperatorGroups:   c.OIDCOperatorGroups,
			DeviceClientID:   strings.TrimSpace(c.OIDCDeviceClientID),
			DeviceScopes:     c.OIDCDeviceScopes,
			AllowedAudiences: c.OIDCAllowedAudiences,
		}
	}

	return apihttp.AuthConfig{
		SessionSecret:     sessionSecret,
		CookieSecure:      c.CookieSecure,
		TrustProxyHeaders: c.TrustProxyHeaders,
		TrustedProxyCIDRs: c.TrustedProxyCIDRs,
		Proxy: apihttp.ProxyAuthConfig{
			Enabled:        c.ProxyAuthEnable,
			ApproverGroups: c.ProxyApproverGroups,
			PlannerGroups:  c.ProxyPlannerGroups,
			OperatorGroups: c.ProxyOperatorGroups,
			DefaultRole:    domain.Role(strings.TrimSpace(c.ProxyDefaultRole)),
		},
		OIDC: oidcCfg,
		Local: apihttp.LocalAuthConfig{
			Enabled:      c.LocalAuthEnable,
			PasswordHash: strings.TrimSpace(c.LocalPasswordHash),
			Username:     strings.TrimSpace(c.LocalUsername),
		},
		BearerTokens:   bearerTokens,
		AllowedOrigins: c.AllowedOrigins,
	}, nil
}

func (c Config) resolveControlToken() (string, error) {
	if tok := strings.TrimSpace(c.ControlToken.Expose()); tok != "" {
		return tok, nil
	}
	if path := strings.TrimSpace(c.ControlTokenFile); path != "" {
		return readTrimmedSecret(path)
	}
	return "", nil
}

func (c Config) resolveWorkerToken() (string, error) {
	if tok := strings.TrimSpace(c.WorkerToken.Expose()); tok != "" {
		return tok, nil
	}
	if path := strings.TrimSpace(c.WorkerTokenFile); path != "" {
		return readTrimmedSecret(path)
	}
	return "", nil
}

func resolveReadOnlyMCPConfig(enableFlag bool, configFile, allowedFlowsCSV string, cli romcp.Config) (*romcp.Config, error) {
	var merged romcp.Config
	if strings.TrimSpace(configFile) != "" {
		loaded, err := romcp.LoadConfig(configFile)
		if err != nil {
			return nil, err
		}
		if loaded != nil {
			merged = *loaded
		}
	}
	overlayString := func(dst *string, src string) {
		if strings.TrimSpace(src) != "" {
			*dst = strings.TrimSpace(src)
		}
	}
	overlayString(&merged.RoutePrefix, cli.RoutePrefix)
	if cli.MaxResponseBytes > 0 {
		merged.MaxResponseBytes = cli.MaxResponseBytes
	}
	if cli.RequestTimeout > 0 {
		merged.RequestTimeout = cli.RequestTimeout
	}
	if strings.TrimSpace(allowedFlowsCSV) != "" {
		merged.AllowedFlows = splitCSV(allowedFlowsCSV)
	}
	overlayString(&merged.OpenObserve.BaseURL, cli.OpenObserve.BaseURL)
	overlayString(&merged.OpenObserve.Org, cli.OpenObserve.Org)
	overlayString(&merged.OpenObserve.LogsStream, cli.OpenObserve.LogsStream)
	overlayString(&merged.OpenObserve.TracesStream, cli.OpenObserve.TracesStream)
	overlayString(&merged.OpenObserve.TokenFile, cli.OpenObserve.TokenFile)
	overlayString(&merged.OpenObserve.Username, cli.OpenObserve.Username)
	overlayString(&merged.OpenObserve.PasswordFile, cli.OpenObserve.PasswordFile)
	overlayString(&merged.Cluster.APIServerURL, cli.Cluster.APIServerURL)
	overlayString(&merged.Cluster.TokenFile, cli.Cluster.TokenFile)
	overlayString(&merged.Cluster.CAFile, cli.Cluster.CAFile)
	overlayString(&merged.Cluster.DefaultNamespace, cli.Cluster.DefaultNamespace)
	overlayString(&merged.FactoryState.ZotURL, cli.FactoryState.ZotURL)
	overlayString(&merged.FactoryState.ZotTokenFile, cli.FactoryState.ZotTokenFile)
	overlayString(&merged.FactoryState.ZotUsername, cli.FactoryState.ZotUsername)
	overlayString(&merged.FactoryState.ZotPasswordFile, cli.FactoryState.ZotPasswordFile)

	envEnabled, err := merged.ApplyEnv(os.Getenv)
	if err != nil {
		return nil, err
	}
	if !enableFlag && !envEnabled && strings.TrimSpace(configFile) == "" {
		return nil, nil
	}
	return &merged, nil
}

func resolveBoolOptIn(flagVal bool, envKey string) (bool, error) {
	if flagVal {
		return true, nil
	}
	raw := strings.TrimSpace(os.Getenv(envKey))
	if raw == "" {
		return false, nil
	}
	b, err := strconv.ParseBool(raw)
	if err != nil {
		return false, fmt.Errorf("%s=%q: %w", envKey, raw, err)
	}
	return b, nil
}

func parseBoolEnv(envKey string) bool {
	raw := strings.TrimSpace(os.Getenv(envKey))
	if raw == "" {
		return false
	}
	b, err := strconv.ParseBool(raw)
	if err != nil {
		return false
	}
	return b
}

func parseInt64Env(envKey string) int64 {
	return parseInt64EnvOr(envKey, 0)
}

func parseInt64EnvOr(envKey string, fallback int64) int64 {
	raw := strings.TrimSpace(os.Getenv(envKey))
	if raw == "" {
		return fallback
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || v <= 0 {
		return fallback
	}
	return v
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

func parseOperatorTokenRoles(raw string) ([]domain.Role, error) {
	parts := splitCSV(raw)
	if len(parts) == 0 {
		return nil, nil
	}
	seen := make(map[domain.Role]struct{}, len(parts))
	out := make([]domain.Role, 0, len(parts))
	for _, p := range parts {
		r := domain.Role(strings.ToLower(strings.TrimSpace(p)))
		if !domain.IsValidRole(r) {
			return nil, fmt.Errorf("invalid -operator-token-roles entry %q: want operator, planner, or approver", p)
		}
		if _, dup := seen[r]; dup {
			continue
		}
		seen[r] = struct{}{}
		out = append(out, r)
	}
	return out, nil
}

func splitCSV(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	var out []string
	for part := range strings.SplitSeq(raw, ",") {
		if s := strings.TrimSpace(part); s != "" {
			out = append(out, s)
		}
	}
	return out
}

func parseDurationEnv(name string, def time.Duration) time.Duration {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return def
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		return def
	}
	return d
}

func parseBoundaryPathsJSON(raw string) (map[string][]string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}
	var payload []byte
	if strings.HasPrefix(trimmed, "{") {
		payload = []byte(trimmed)
	} else {
		b, err := os.ReadFile(trimmed) // #nosec G304 -- operator-configured boundary paths JSON file
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", trimmed, err)
		}
		payload = b
	}
	var parsed map[string][]string
	if err := json.Unmarshal(payload, &parsed); err != nil {
		return nil, fmt.Errorf("decode boundary paths JSON: %w", err)
	}
	out := make(map[string][]string, len(parsed))
	for repo, globs := range parsed {
		key := strings.ToLower(strings.TrimSpace(repo))
		if key == "" {
			continue
		}
		out[key] = globs
	}
	return out, nil
}
