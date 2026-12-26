package apihttp

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store/system"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/forge"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/ports"
)

const (
	defaultForgeRateLimitBackoff = 300 * time.Second
	maxForgeRateLimitBackoff     = 3600 * time.Second
	defaultForgeHTTPTimeout      = forge.DefaultHTTPTimeout
	maxForgeResponseBytes        = forge.MaxResponseBytes
	storyBranchPrefix            = "ao/"
	legacyStoryBranchPrefix      = "sortie/"
)

var (
	reStoryTrailer = regexp.MustCompile(`(?im)^[ \t]*Story:[ \t]*` + "`?" + `([a-z0-9]+(?:-[a-z0-9]+)*/[a-z0-9]+(?:-[a-z0-9]+)*)` + "`?" + `[ \t]*\r?$`)
	rePlanKeySeg   = regexp.MustCompile(`^[a-z0-9]+(?:-[a-z0-9]+)*$`)
)

// ForgeSyncStore defines the tenant-scoped Unit-of-Work persistence contract
// needed by ForgeSyncService. *store.Store satisfies this interface directly.
type ForgeSyncStore interface {
	store.TenantTxRunner
}

// Type aliases onto canonical control-plane ports and forge contracts keep
// existing apihttp callers and tests seamlessly compatible.
type (
	ForgePR             = ports.ForgePR
	ForgeClient         = ports.ForgeClient
	ForgeProvider       = ports.ForgeProvider
	ForgeError          = ports.ForgeError
	ForgeRateLimitError = ports.ForgeRateLimitError
	WebhookAuthError    = ports.WebhookAuthError
	WebhookPayloadError = forge.WebhookPayloadError
)

// StoryAttribution pairs a canonical "<change>/<story>" plan key with how it
// was attributed from a merged pull request.
type StoryAttribution struct {
	PlanKey     string
	Attribution domain.DeliveryAttribution
}

// SignGitHubWebhook computes the GitHub X-Hub-Signature-256 header value.
func SignGitHubWebhook(secret string, rawBody []byte) string {
	return forge.SignGitHubWebhook(secret, rawBody)
}

// SignForgejoWebhook computes the Forgejo X-Forgejo-Signature hex digest value.
func SignForgejoWebhook(secret string, rawBody []byte) string {
	return forge.SignForgejoWebhook(secret, rawBody)
}

// VerifyWebhookSignature verifies GitHub X-Hub-Signature-256 and/or Forgejo
// X-Forgejo-Signature / X-Gitea-Signature HMAC-SHA256 headers in constant time.
// Returns the detected ForgeKind or a *WebhookAuthError fail-closed.
func VerifyWebhookSignature(rawBody []byte, headers http.Header, secret, forgeHint string) (domain.ForgeKind, error) {
	return forge.VerifyWebhookSignature(rawBody, headers, secret, forgeHint)
}

// HTTPForgeClient wraps a ports.ForgeProvider backed by control-plane/internal/forge.
type HTTPForgeClient struct {
	ports.ForgeProvider
}

// NewHTTPForgeClient constructs an HTTPForgeClient for github or forgejo.
func NewHTTPForgeClient(kind domain.ForgeKind, baseURL, token string, client *http.Client) (*HTTPForgeClient, error) {
	provider, err := forge.NewProvider(kind, baseURL, token, client)
	if err != nil {
		return nil, err
	}
	return &HTTPForgeClient{ForgeProvider: provider}, nil
}

// ExtractPRStoryAttributions returns deduplicated story attributions for a
// merged PR in priority order: branch, trailer, delivered_by.
func ExtractPRStoryAttributions(
	pr ForgePR,
	repository string,
	commitMessage string,
	deliveredByMap map[string][]string,
) []StoryAttribution {
	if !pr.IsMerged() {
		return nil
	}

	seen := make(map[string]struct{})
	var out []StoryAttribution
	add := func(planKey string, attr domain.DeliveryAttribution) {
		norm := strings.ToLower(strings.TrimSpace(planKey))
		if norm == "" {
			return
		}
		if _, exists := seen[norm]; exists {
			return
		}
		seen[norm] = struct{}{}
		out = append(out, StoryAttribution{PlanKey: norm, Attribution: attr})
	}

	headBranch := strings.TrimSpace(pr.HeadBranch)
	if suffix, ok := strings.CutPrefix(headBranch, storyBranchPrefix); ok {
		if pk := planKeyFromBranchSuffix(suffix); pk != "" {
			add(pk, domain.AttributionBranch)
		}
	} else if suffix, ok := strings.CutPrefix(headBranch, legacyStoryBranchPrefix); ok {
		if pk := planKeyFromBranchSuffix(suffix); pk != "" {
			add(pk, domain.AttributionBranch)
		}
	}

	for _, pk := range extractStoryTrailers(pr.Body) {
		add(pk, domain.AttributionTrailer)
	}
	for _, pk := range extractStoryTrailers(pr.MergeCommitMessage) {
		add(pk, domain.AttributionTrailer)
	}
	for _, pk := range extractStoryTrailers(commitMessage) {
		add(pk, domain.AttributionTrailer)
	}

	if len(deliveredByMap) > 0 && pr.Number > 0 {
		ref := fmt.Sprintf("%s#%d", strings.TrimSpace(repository), pr.Number)
		keys := append([]string(nil), deliveredByMap[ref]...)
		sort.Strings(keys)
		for _, pk := range keys {
			add(pk, domain.AttributionDeliveredBy)
		}
	}
	return out
}

func planKeyFromBranchSuffix(suffix string) string {
	change, story, ok := strings.Cut(strings.TrimSpace(suffix), "--")
	if !ok {
		return ""
	}
	change = strings.ToLower(strings.TrimSpace(change))
	story = strings.ToLower(strings.TrimSpace(story))
	if !rePlanKeySeg.MatchString(change) || !rePlanKeySeg.MatchString(story) {
		return ""
	}
	return change + "/" + story
}

func extractStoryTrailers(text string) []string {
	if strings.TrimSpace(text) == "" {
		return nil
	}
	matches := reStoryTrailer.FindAllStringSubmatch(text, -1)
	if len(matches) == 0 {
		return nil
	}
	out := make([]string, 0, len(matches))
	for _, m := range matches {
		if len(m) == 2 {
			out = append(out, strings.ToLower(strings.TrimSpace(m[1])))
		}
	}
	return out
}

// TenantForgeBinding binds a verified tenant to its forge kind, repositories,
// and dedicated webhook HMAC secret (required for multi-tenant webhook routing).
type TenantForgeBinding struct {
	TenantID      domain.TenantID
	ForgeKind     domain.ForgeKind
	WebhookSecret string
	Repositories  []string
}

// ForgeSyncConfig configures ForgeSyncService.
type ForgeSyncConfig struct {
	Store               ForgeSyncStore
	Client              ForgeClient
	ForgeKind           domain.ForgeKind
	WebhookSecret       string
	Repositories        []string
	TenantID            domain.TenantID
	MultiTenant         bool
	UseTenantCatalog    bool
	TenantBindings      []TenantForgeBinding
	DeliveredByProvider func() map[string][]string
	ProjectForPlanKey   func(planKey, repository string) string
	OnDeliveriesChanged func(planKeys []string)
	Now                 func() time.Time
	Logger              *slog.Logger
}

type normalizedTenantForgeBinding struct {
	tenantID      domain.TenantID
	forgeKind     domain.ForgeKind
	webhookSecret string
	repositories  []string
	repoSet       map[string]struct{}
}

// ForgeSyncService handles authenticated GitHub/Forgejo merge webhook ingestion
// and incremental cursor-backed poll sync.
type ForgeSyncService struct {
	store               ForgeSyncStore
	client              ForgeClient
	forgeKind           domain.ForgeKind
	webhookSecret       string
	repositories        []string
	tenantID            domain.TenantID
	multiTenant         bool
	useTenantCatalog    bool
	tenantBindings      []normalizedTenantForgeBinding
	deliveredByProvider func() map[string][]string
	projectForPlanKey   func(planKey, repository string) string
	onDeliveriesChanged func(planKeys []string)
	nowFn               func() time.Time
	log                 *slog.Logger

	rlMu             sync.Mutex
	rateLimitUntil   map[domain.ForgeKind]time.Time
	consecutiveLimit map[domain.ForgeKind]int
}

// NewForgeSyncService validates cfg and constructs a ForgeSyncService.
func NewForgeSyncService(cfg ForgeSyncConfig) (*ForgeSyncService, error) {
	if cfg.Store == nil {
		return nil, domain.NewError(domain.ErrCodeValidation, "forge sync requires Store")
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	seen := make(map[string]struct{}, len(cfg.Repositories))
	repos := make([]string, 0, len(cfg.Repositories))
	for _, r := range cfg.Repositories {
		clean := strings.TrimSpace(r)
		if !strings.Contains(clean, "/") {
			continue
		}
		if _, dup := seen[clean]; dup {
			continue
		}
		seen[clean] = struct{}{}
		repos = append(repos, clean)
	}
	sort.Strings(repos)

	fk := cfg.ForgeKind
	if fk == "" && cfg.Client != nil {
		fk = cfg.Client.Kind()
	}
	if fk == "" {
		fk = domain.ForgeKindGitHub
	}

	bindings := make([]normalizedTenantForgeBinding, 0, len(cfg.TenantBindings))
	for _, b := range cfg.TenantBindings {
		tid := b.TenantID.Normalized()
		if err := tid.Validate(); err != nil {
			return nil, err
		}
		bfk := b.ForgeKind
		if bfk == "" {
			bfk = fk
		}
		bSeen := make(map[string]struct{}, len(b.Repositories))
		bRepos := make([]string, 0, len(b.Repositories))
		for _, r := range b.Repositories {
			clean := strings.TrimSpace(r)
			if !strings.Contains(clean, "/") {
				continue
			}
			if _, dup := bSeen[clean]; dup {
				continue
			}
			bSeen[clean] = struct{}{}
			bRepos = append(bRepos, clean)
		}
		sort.Strings(bRepos)
		bindings = append(bindings, normalizedTenantForgeBinding{
			tenantID:      tid,
			forgeKind:     bfk,
			webhookSecret: b.WebhookSecret,
			repositories:  bRepos,
			repoSet:       bSeen,
		})
	}

	tenantID := cfg.TenantID.Normalized()
	if cfg.MultiTenant {
		_, hasSystemStore := cfg.Store.(SystemStore)
		if tenantID.IsEmpty() && len(bindings) == 0 && (!cfg.UseTenantCatalog || !hasSystemStore) {
			return nil, domain.NewError(domain.ErrCodeValidation, "multi-tenant forge sync requires TenantID, TenantBindings, or UseTenantCatalog with a SystemStore")
		}
		if !tenantID.IsEmpty() {
			if err := tenantID.Validate(); err != nil {
				return nil, err
			}
		}
	} else {
		if tenantID.IsEmpty() {
			tenantID = domain.DefaultTenantID
		}
		if err := tenantID.Validate(); err != nil {
			return nil, err
		}
	}

	return &ForgeSyncService{
		store:               cfg.Store,
		client:              cfg.Client,
		forgeKind:           fk,
		webhookSecret:       cfg.WebhookSecret,
		repositories:        repos,
		tenantID:            tenantID,
		multiTenant:         cfg.MultiTenant,
		useTenantCatalog:    cfg.UseTenantCatalog,
		tenantBindings:      bindings,
		deliveredByProvider: cfg.DeliveredByProvider,
		projectForPlanKey:   cfg.ProjectForPlanKey,
		onDeliveriesChanged: cfg.OnDeliveriesChanged,
		nowFn:               nowFn,
		log:                 log,
		rateLimitUntil:      make(map[domain.ForgeKind]time.Time),
		consecutiveLimit:    make(map[domain.ForgeKind]int),
	}, nil
}

// ConfiguredRepositories returns the sorted list of configured owner/repo slugs.
func (s *ForgeSyncService) ConfiguredRepositories() []string {
	return append([]string(nil), s.repositories...)
}

// RateLimitRemaining returns the remaining rate-limit backoff duration for kind.
func (s *ForgeSyncService) RateLimitRemaining(kind domain.ForgeKind) time.Duration {
	now := s.nowFn().UTC()
	s.rlMu.Lock()
	defer s.rlMu.Unlock()
	until, ok := s.rateLimitUntil[kind]
	if !ok || !until.After(now) {
		return 0
	}
	return until.Sub(now)
}

func (s *ForgeSyncService) recordRateLimit(kind domain.ForgeKind, repo string, rlErr *ForgeRateLimitError, now time.Time) {
	s.rlMu.Lock()
	streak := s.consecutiveLimit[kind] + 1
	s.consecutiveLimit[kind] = streak

	var delay time.Duration
	switch {
	case rlErr.RetryAfter > 0:
		delay = rlErr.RetryAfter
	case rlErr.ResetAt.After(now):
		delay = rlErr.ResetAt.Sub(now)
	default:
		shift := min(streak-1, 6)
		delay = defaultForgeRateLimitBackoff << shift
	}
	if delay < time.Second {
		delay = time.Second
	}
	if delay > maxForgeRateLimitBackoff {
		delay = maxForgeRateLimitBackoff
	}
	deadline := now.Add(delay)
	if prev, ok := s.rateLimitUntil[kind]; ok && prev.After(deadline) {
		deadline = prev
	}
	s.rateLimitUntil[kind] = deadline
	s.rlMu.Unlock()

	rem := deadline.Sub(now)
	s.log.Warn("forge poll rate limited",
		slog.String("forge_kind", string(kind)),
		slog.String("repository", repo),
		slog.Duration("backoff", rem),
	)
}

func (s *ForgeSyncService) clearRateLimit(kind domain.ForgeKind) {
	s.rlMu.Lock()
	delete(s.rateLimitUntil, kind)
	delete(s.consecutiveLimit, kind)
	s.rlMu.Unlock()
}

// DeliveryDTO is the JSON wire representation of a recorded merged PR delivery.
type DeliveryDTO struct {
	ID             int64                      `json:"id"`
	Project        string                     `json:"project"`
	PlanKey        string                     `json:"plan_key"`
	ChangeName     string                     `json:"change_name"`
	StoryID        string                     `json:"story_id"`
	ForgeKind      domain.ForgeKind           `json:"forge_kind"`
	Repository     string                     `json:"repository"`
	PRNumber       int                        `json:"pr_number"`
	PRRef          string                     `json:"pr_ref"`
	PRURL          string                     `json:"pr_url"`
	PRTitle        string                     `json:"pr_title"`
	HeadBranch     string                     `json:"head_branch"`
	MergeCommitSHA string                     `json:"merge_commit_sha"`
	Attribution    domain.DeliveryAttribution `json:"attribution"`
	Source         domain.DeliverySource      `json:"source"`
	DeliveryID     string                     `json:"delivery_id"`
	MergedAt       string                     `json:"merged_at"`
	RecordedAt     float64                    `json:"recorded_at"`
	Metadata       map[string]any             `json:"metadata"`
}

// ForgeSyncStateDTO is the JSON wire representation of forge_sync_state.
type ForgeSyncStateDTO struct {
	ForgeKind       domain.ForgeKind `json:"forge_kind"`
	Repository      string           `json:"repository"`
	CursorUpdatedAt string           `json:"cursor_updated_at"`
	LastPRNumber    int              `json:"last_pr_number"`
	LastDeliveryID  string           `json:"last_delivery_id"`
	LastWebhookAt   *float64         `json:"last_webhook_at"`
	LastPollAt      *float64         `json:"last_poll_at"`
	LastError       string           `json:"last_error"`
	SyncedCount     int              `json:"synced_count"`
	UpdatedAt       float64          `json:"updated_at"`
}

func toDeliveryDTO(d domain.Delivery) DeliveryDTO {
	meta := d.Metadata
	if meta == nil {
		meta = map[string]any{}
	}
	return DeliveryDTO{
		ID:             d.ID,
		Project:        d.Project,
		PlanKey:        d.PlanKey,
		ChangeName:     d.ChangeName,
		StoryID:        d.StoryID,
		ForgeKind:      d.ForgeKind,
		Repository:     d.Repository,
		PRNumber:       d.PRNumber,
		PRRef:          d.PRRef,
		PRURL:          d.PRURL,
		PRTitle:        d.PRTitle,
		HeadBranch:     d.HeadBranch,
		MergeCommitSHA: d.MergeCommitSHA,
		Attribution:    d.Attribution,
		Source:         d.Source,
		DeliveryID:     d.DeliveryID,
		MergedAt:       d.MergedAt,
		RecordedAt:     timeToUnixFloat(d.RecordedAt),
		Metadata:       meta,
	}
}

func toForgeSyncStateDTO(st domain.ForgeSyncState) ForgeSyncStateDTO {
	var whPtr, pollPtr *float64
	if st.LastWebhookAt != nil {
		v := timeToUnixFloat(*st.LastWebhookAt)
		whPtr = &v
	}
	if st.LastPollAt != nil {
		v := timeToUnixFloat(*st.LastPollAt)
		pollPtr = &v
	}
	return ForgeSyncStateDTO{
		ForgeKind:       st.ForgeKind,
		Repository:      st.Repository,
		CursorUpdatedAt: st.CursorUpdatedAt,
		LastPRNumber:    st.LastPRNumber,
		LastDeliveryID:  st.LastDeliveryID,
		LastWebhookAt:   whPtr,
		LastPollAt:      pollPtr,
		LastError:       st.LastError,
		SyncedCount:     st.SyncedCount,
		UpdatedAt:       timeToUnixFloat(st.UpdatedAt),
	}
}

// WebhookResult is the JSON response returned by webhook ingestion routes.
type WebhookResult struct {
	Status       string           `json:"status"`
	Replayed     bool             `json:"replayed"`
	Forge        domain.ForgeKind `json:"forge"`
	DeliveryID   string           `json:"delivery_id"`
	Repository   string           `json:"repository"`
	PRNumber     int              `json:"pr_number,omitempty"`
	Reason       string           `json:"reason,omitempty"`
	Recorded     []DeliveryDTO    `json:"recorded"`
	CreatedCount int              `json:"created_count"`
}

func (s *ForgeSyncService) webhookProvider(kind domain.ForgeKind) (ports.ForgeProvider, error) {
	if p, ok := s.client.(ports.ForgeProvider); ok && p.Kind() == kind {
		return p, nil
	}
	return forge.WebhookProvider(kind)
}

func (s *ForgeSyncService) verifyWebhookTenant(ctx context.Context, rawBody []byte, headers http.Header, forgeHint string) (domain.TenantID, domain.ForgeKind, map[string]struct{}, error) {
	if len(s.tenantBindings) > 0 {
		var lastErr error
		hint := domain.ForgeKind(strings.ToLower(strings.TrimSpace(forgeHint)))
		for _, b := range s.tenantBindings {
			if hint != "" && b.forgeKind != "" && b.forgeKind != hint {
				continue
			}
			if b.webhookSecret == "" {
				continue
			}
			fk, err := VerifyWebhookSignature(rawBody, headers, b.webhookSecret, forgeHint)
			if err == nil {
				return b.tenantID, fk, b.repoSet, nil
			}
			lastErr = err
		}
		if lastErr != nil {
			return "", "", nil, lastErr
		}
		return "", "", nil, &WebhookAuthError{
			Code:    "webhook_not_configured",
			Message: "forge webhook secret is not configured",
		}
	}
	fk, err := VerifyWebhookSignature(rawBody, headers, s.webhookSecret, forgeHint)
	if err != nil {
		return "", "", nil, err
	}
	tid := s.tenantID.Normalized()
	if !tid.IsEmpty() {
		if err := tid.Validate(); err != nil {
			return "", "", nil, &WebhookAuthError{
				Code:    "webhook_not_configured",
				Message: "forge webhook tenant binding is not configured",
			}
		}
		return tid, fk, nil, nil
	}
	if s.useTenantCatalog {
		if sysStore, ok := s.store.(SystemStore); ok {
			resolved, repoSet, rErr := s.resolveWebhookTenantFromCatalog(ctx, sysStore, fk, rawBody, headers)
			if rErr != nil {
				return "", "", nil, rErr
			}
			return resolved, fk, repoSet, nil
		}
	}
	return "", "", nil, &WebhookAuthError{
		Code:    "webhook_not_configured",
		Message: "forge webhook tenant binding is not configured",
	}
}

func (s *ForgeSyncService) resolveWebhookTenantFromCatalog(
	ctx context.Context,
	sysStore SystemStore,
	forgeKind domain.ForgeKind,
	rawBody []byte,
	headers http.Header,
) (domain.TenantID, map[string]struct{}, error) {
	provider, err := s.webhookProvider(forgeKind)
	if err != nil {
		return "", nil, err
	}
	ev, _, _ := provider.ParsePullRequestWebhook(headers, rawBody)
	repo := strings.TrimSpace(ev.Repository)
	if repo == "" {
		return "", nil, &WebhookAuthError{
			Code:    "repository_not_bound",
			Message: "webhook payload missing repository slug for tenant catalog routing",
		}
	}
	var tenants []domain.Tenant
	if err := sysStore.System(ctx, func(sys system.Repos) error {
		var listErr error
		tenants, listErr = sys.Tenants.ListTenants(ctx)
		return listErr
	}); err != nil {
		return "", nil, err
	}
	var matched domain.TenantID
	for _, t := range tenants {
		if t.Status != domain.TenantStatusActive {
			continue
		}
		found := false
		if err := s.store.Read(ctx, t.ID, func(repos store.Repos) error {
			recs, listErr := repos.Catalog.ListRepositories(ctx, store.RepositoryFilter{Limit: 1000})
			if listErr != nil {
				return listErr
			}
			for _, rec := range recs {
				if rec.ForgeKind != "" && rec.ForgeKind != forgeKind {
					continue
				}
				if strings.EqualFold(strings.TrimSpace(rec.Slug), repo) {
					found = true
					return nil
				}
			}
			return nil
		}); err != nil {
			return "", nil, err
		}
		if found {
			if !matched.IsEmpty() {
				return "", nil, &WebhookAuthError{
					Code:    "ambiguous_webhook_tenant",
					Message: fmt.Sprintf("repository %q is registered under multiple tenants; configure per-tenant webhook secrets", repo),
				}
			}
			matched = t.ID
		}
	}
	if matched.IsEmpty() {
		return "", nil, &WebhookAuthError{
			Code:    "repository_not_bound",
			Message: fmt.Sprintf("repository %q is not registered in any active tenant catalog", repo),
		}
	}
	return matched, map[string]struct{}{repo: {}}, nil
}

func (s *ForgeSyncService) resolvePollTenant(ctx context.Context, repository string) (domain.TenantID, error) {
	if tid, err := tenantIDFromContext(ctx, ""); err == nil {
		return tid, nil
	}
	repo := strings.TrimSpace(repository)
	for _, b := range s.tenantBindings {
		if _, ok := b.repoSet[repo]; ok {
			return b.tenantID, nil
		}
	}
	if tid := s.tenantID.Normalized(); !tid.IsEmpty() {
		if err := tid.Validate(); err != nil {
			return "", err
		}
		return tid, nil
	}
	return "", domain.NewError(domain.ErrCodeForbidden, "forge poll requires a verified tenant context")
}

// HandleWebhook authenticates, deduplicates, and ingests a GitHub or Forgejo
// merge webhook event.
//
// CRITICAL INVARIANT: Webhooks NEVER advance forge_sync_state.cursor_updated_at
// or last_pr_number. Only full poll loops advance the sync cursor so missed
// webhooks are always recovered on the next poll pass.
func (s *ForgeSyncService) HandleWebhook(
	ctx context.Context,
	rawBody []byte,
	headers http.Header,
	forgeHint string,
) (WebhookResult, error) {
	tenantID, forgeKind, allowedRepos, err := s.verifyWebhookTenant(ctx, rawBody, headers, forgeHint)
	if err != nil {
		return WebhookResult{}, err
	}

	provider, err := s.webhookProvider(forgeKind)
	if err != nil {
		return WebhookResult{}, err
	}

	ev, isPR, parseErr := provider.ParsePullRequestWebhook(headers, rawBody)
	repo := strings.TrimSpace(ev.Repository)
	if len(allowedRepos) > 0 && repo != "" {
		if _, ok := allowedRepos[repo]; !ok {
			return WebhookResult{}, &WebhookAuthError{
				Code:    "repository_not_bound",
				Message: fmt.Sprintf("repository %q is not bound to verified webhook tenant", repo),
			}
		}
	}
	if parseErr != nil {
		return WebhookResult{}, parseErr
	}

	eventType := forge.WebhookEventType(headers, forgeKind)
	if eventType == "" && isPR {
		eventType = "pull_request"
	}

	bodySum := sha256.Sum256(rawBody)
	bodySHA := hex.EncodeToString(bodySum[:])
	deliveryID := strings.TrimSpace(ev.DeliveryID)
	if deliveryID == "" {
		deliveryID = "sha256:" + bodySHA
	}

	var isNew bool
	err = s.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
		var txErr error
		isNew, txErr = repos.Forge.RecordWebhookEvent(ctx, domain.ForgeWebhookEvent{
			ForgeKind:     forgeKind,
			DeliveryID:    deliveryID,
			EventType:     eventType,
			Repository:    repo,
			PayloadSHA256: bodySHA,
			Status:        "processed",
		})
		return txErr
	})
	if err != nil {
		return WebhookResult{}, err
	}
	if !isNew {
		return WebhookResult{
			Status:       "duplicate",
			Replayed:     true,
			Forge:        forgeKind,
			DeliveryID:   deliveryID,
			Repository:   repo,
			Recorded:     []DeliveryDTO{},
			CreatedCount: 0,
		}, nil
	}

	if !isPR {
		reason := "payload has no pull_request object"
		if eventType != "" && eventType != "pull_request" {
			reason = fmt.Sprintf("event %q is not pull_request", eventType)
		}
		return WebhookResult{
			Status:       "ignored",
			Replayed:     false,
			Forge:        forgeKind,
			DeliveryID:   deliveryID,
			Repository:   repo,
			Reason:       reason,
			Recorded:     []DeliveryDTO{},
			CreatedCount: 0,
		}, nil
	}

	action := strings.ToLower(strings.TrimSpace(ev.Action))
	pr := ev.PR
	if (action != "" && action != "closed" && action != "merged") || !pr.IsMerged() {
		return WebhookResult{
			Status:       "ignored",
			Replayed:     false,
			Forge:        forgeKind,
			DeliveryID:   deliveryID,
			Repository:   repo,
			Reason:       "pull request is not merged",
			Recorded:     []DeliveryDTO{},
			CreatedCount: 0,
		}, nil
	}

	if !strings.Contains(repo, "/") {
		return WebhookResult{}, &WebhookPayloadError{Message: "merged pull_request payload is missing repository.full_name"}
	}
	if len(allowedRepos) > 0 {
		if _, ok := allowedRepos[repo]; !ok {
			return WebhookResult{}, &WebhookAuthError{
				Code:    "repository_not_bound",
				Message: fmt.Sprintf("repository %q is not bound to verified webhook tenant", repo),
			}
		}
	}
	if pr.Number <= 0 {
		return WebhookResult{}, &WebhookPayloadError{Message: "merged pull_request payload has invalid pull_request.number"}
	}

	commitMsg := ""
	if pr.MergeCommitSHA != "" && pr.MergeCommitMessage == "" && s.client != nil {
		if msg, fetchErr := s.client.CommitMessage(ctx, repo, pr.MergeCommitSHA); fetchErr != nil {
			s.log.Warn("webhook merge commit lookup failed",
				slog.String("repository", repo),
				slog.String("sha", pr.MergeCommitSHA),
				slog.String("error", fetchErr.Error()),
			)
		} else {
			commitMsg = msg
		}
	}

	var deliveredBy map[string][]string
	if s.deliveredByProvider != nil {
		deliveredBy = s.deliveredByProvider()
	}
	attributions := ExtractPRStoryAttributions(pr, repo, commitMsg, deliveredBy)

	recorded := make([]DeliveryDTO, 0, len(attributions))
	var createdKeys []string
	prURL := pr.HTMLURL
	if prURL == "" {
		prURL = pr.URL
	}

	// Atomically record all attributed deliveries and the webhook receipt.
	// CRITICAL INVARIANT: Record webhook receipt ONLY (last_delivery_id,
	// last_webhook_at, synced_delta). NEVER pass CursorUpdatedAt or LastPRNumber!
	now := s.nowFn().UTC()
	err = s.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
		recorded = recorded[:0]
		createdKeys = nil
		for _, attr := range attributions {
			proj := ""
			if s.projectForPlanKey != nil {
				proj = s.projectForPlanKey(attr.PlanKey, repo)
			}
			rec, created, recErr := repos.Execution.RecordDelivery(ctx, domain.Delivery{
				Project:        proj,
				PlanKey:        attr.PlanKey,
				ForgeKind:      forgeKind,
				Repository:     repo,
				PRNumber:       pr.Number,
				PRURL:          prURL,
				PRTitle:        pr.Title,
				HeadBranch:     pr.HeadBranch,
				MergeCommitSHA: pr.MergeCommitSHA,
				Attribution:    attr.Attribution,
				Source:         domain.DeliverySourceWebhook,
				DeliveryID:     deliveryID,
				MergedAt:       pr.MergedAt,
				Metadata: map[string]any{
					"event_type": firstNonEmptyString(eventType, "pull_request"),
					"action":     action,
				},
			})
			if recErr != nil {
				return recErr
			}
			recorded = append(recorded, toDeliveryDTO(rec))
			if created {
				createdKeys = append(createdKeys, attr.PlanKey)
			}
		}
		_, updErr := repos.Forge.UpdateForgeSyncState(ctx, store.ForgeSyncUpdate{
			ForgeKind:      forgeKind,
			Repository:     repo,
			LastDeliveryID: &deliveryID,
			LastWebhookAt:  &now,
			SyncedDelta:    len(createdKeys),
		})
		return updErr
	})
	if err != nil {
		return WebhookResult{}, err
	}

	if len(createdKeys) > 0 && s.onDeliveriesChanged != nil {
		s.onDeliveriesChanged(createdKeys)
	}

	status := "processed"
	if len(createdKeys) > 0 {
		status = "recorded"
	}
	return WebhookResult{
		Status:       status,
		Replayed:     false,
		Forge:        forgeKind,
		DeliveryID:   deliveryID,
		Repository:   repo,
		PRNumber:     pr.Number,
		Recorded:     recorded,
		CreatedCount: len(createdKeys),
	}, nil
}

// PollResult summarizes one repository's incremental poll sync pass.
type PollResult struct {
	Forge        domain.ForgeKind   `json:"forge"`
	Repository   string             `json:"repository"`
	CheckedPulls int                `json:"checked_pulls"`
	Recorded     []DeliveryDTO      `json:"recorded"`
	CreatedCount int                `json:"created_count"`
	Skipped      bool               `json:"skipped,omitempty"`
	RateLimited  bool               `json:"rate_limited,omitempty"`
	RetryAfter   float64            `json:"retry_after,omitempty"`
	Error        string             `json:"error,omitempty"`
	SyncState    *ForgeSyncStateDTO `json:"sync_state,omitempty"`
}

// PollRepository incrementally syncs merged PRs for repository and monotonically
// advances forge_sync_state.cursor_updated_at and last_pr_number.
func (s *ForgeSyncService) PollRepository(ctx context.Context, repository string, ignoreBackoff bool) (PollResult, error) {
	if s.client == nil {
		return PollResult{}, &ForgeError{
			Forge:   s.forgeKind,
			Message: "forge client is not configured",
		}
	}
	kind := s.client.Kind()
	if kind == "" {
		kind = s.forgeKind
	}
	repo := strings.TrimSpace(repository)
	now := s.nowFn().UTC()

	if !ignoreBackoff {
		if rem := s.RateLimitRemaining(kind); rem > 0 {
			return PollResult{
				Forge:        kind,
				Repository:   repo,
				CheckedPulls: 0,
				Recorded:     []DeliveryDTO{},
				CreatedCount: 0,
				Skipped:      true,
				RateLimited:  true,
				RetryAfter:   rem.Seconds(),
			}, nil
		}
	}

	tenantID, err := s.resolvePollTenant(ctx, repo)
	if err != nil {
		return PollResult{}, err
	}

	var cursorTS string
	var lastPR int
	var existingState domain.ForgeSyncState
	err = s.store.Read(ctx, tenantID, func(repos store.Repos) error {
		var getErr error
		existingState, getErr = repos.Forge.GetForgeSyncState(ctx, kind, repo)
		return getErr
	})
	if err == nil {
		cursorTS = existingState.CursorUpdatedAt
		lastPR = existingState.LastPRNumber
	} else if !domain.IsCode(err, domain.ErrCodeNotFound) {
		return PollResult{}, err
	}

	pulls, err := s.client.PullsSince(ctx, repo, cursorTS)
	if err != nil {
		if rlErr, ok := errors.AsType[*ForgeRateLimitError](err); ok {
			s.recordRateLimit(kind, repo, rlErr, now)
		}
		errMsg := err.Error()
		_ = s.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
			_, updErr := repos.Forge.UpdateForgeSyncState(ctx, store.ForgeSyncUpdate{
				ForgeKind:  kind,
				Repository: repo,
				LastPollAt: &now,
				LastError:  &errMsg,
			})
			return updErr
		})
		return PollResult{}, err
	}

	type candidate struct {
		ts  string
		num int
		pr  ForgePR
	}
	candidates := make([]candidate, 0, len(pulls))
	for _, pr := range pulls {
		if !pr.IsMerged() || pr.Number <= 0 {
			continue
		}
		ts := pr.EffectiveTimestamp()
		if cursorTS != "" {
			if ts != "" {
				cmp := forge.CompareRFC3339(ts, cursorTS)
				if cmp < 0 || (cmp == 0 && pr.Number <= lastPR) {
					continue
				}
			} else if pr.Number <= lastPR {
				continue
			}
		} else if lastPR > 0 && ts == "" && pr.Number <= lastPR {
			continue
		}
		candidates = append(candidates, candidate{ts: ts, num: pr.Number, pr: pr})
	}

	// Process oldest-to-newest so partial failures never skip earlier PRs.
	sort.Slice(candidates, func(i, j int) bool {
		if cmp := forge.CompareRFC3339(candidates[i].ts, candidates[j].ts); cmp != 0 {
			return cmp < 0
		}
		return candidates[i].num < candidates[j].num
	})

	var deliveredBy map[string][]string
	if s.deliveredByProvider != nil {
		deliveredBy = s.deliveredByProvider()
	}

	recorded := make([]DeliveryDTO, 0)
	var createdKeys []string
	maxTS := cursorTS
	maxPR := lastPR

	for _, c := range candidates {
		commitMsg := ""
		if c.pr.MergeCommitSHA != "" && c.pr.MergeCommitMessage == "" {
			msg, fetchErr := s.client.CommitMessage(ctx, repo, c.pr.MergeCommitSHA)
			if fetchErr != nil {
				if rlErr, ok := errors.AsType[*ForgeRateLimitError](fetchErr); ok {
					s.recordRateLimit(kind, repo, rlErr, now)
				}
				// Persist progress made up to the previous PR without skipping this one.
				upd := store.ForgeSyncUpdate{
					ForgeKind:   kind,
					Repository:  repo,
					LastPollAt:  &now,
					SyncedDelta: len(createdKeys),
				}
				if maxTS != "" {
					upd.CursorUpdatedAt = &maxTS
				}
				if maxPR > 0 {
					upd.LastPRNumber = &maxPR
				}
				errMsg := fetchErr.Error()
				upd.LastError = &errMsg
				_ = s.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
					_, updErr := repos.Forge.UpdateForgeSyncState(ctx, upd)
					return updErr
				})
				if len(createdKeys) > 0 && s.onDeliveriesChanged != nil {
					s.onDeliveriesChanged(createdKeys)
				}
				return PollResult{}, fetchErr
			}
			commitMsg = msg
		}

		attributions := ExtractPRStoryAttributions(c.pr, repo, commitMsg, deliveredBy)
		prURL := c.pr.HTMLURL
		if prURL == "" {
			prURL = c.pr.URL
		}
		if len(attributions) > 0 {
			var prRecorded []DeliveryDTO
			var prCreated []string
			if txErr := s.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
				prRecorded = make([]DeliveryDTO, 0, len(attributions))
				prCreated = nil
				for _, attr := range attributions {
					proj := ""
					if s.projectForPlanKey != nil {
						proj = s.projectForPlanKey(attr.PlanKey, repo)
					}
					rec, created, recErr := repos.Execution.RecordDelivery(ctx, domain.Delivery{
						Project:        proj,
						PlanKey:        attr.PlanKey,
						ForgeKind:      kind,
						Repository:     repo,
						PRNumber:       c.num,
						PRURL:          prURL,
						PRTitle:        c.pr.Title,
						HeadBranch:     c.pr.HeadBranch,
						MergeCommitSHA: c.pr.MergeCommitSHA,
						Attribution:    attr.Attribution,
						Source:         domain.DeliverySourcePoll,
						MergedAt:       c.pr.MergedAt,
					})
					if recErr != nil {
						return recErr
					}
					prRecorded = append(prRecorded, toDeliveryDTO(rec))
					if created {
						prCreated = append(prCreated, attr.PlanKey)
					}
				}
				return nil
			}); txErr != nil {
				return PollResult{}, txErr
			}
			recorded = append(recorded, prRecorded...)
			createdKeys = append(createdKeys, prCreated...)
		}

		if c.ts != "" {
			if maxTS == "" || forge.CompareRFC3339(c.ts, maxTS) > 0 {
				maxTS = c.ts
				maxPR = c.num
			} else if forge.CompareRFC3339(c.ts, maxTS) == 0 && c.num > maxPR {
				maxPR = c.num
			}
		} else if maxTS == "" && c.num > maxPR {
			maxPR = c.num
		}
	}

	s.clearRateLimit(kind)
	clearErr := ""
	upd := store.ForgeSyncUpdate{
		ForgeKind:   kind,
		Repository:  repo,
		LastPollAt:  &now,
		LastError:   &clearErr,
		SyncedDelta: len(createdKeys),
	}
	if maxTS != "" {
		upd.CursorUpdatedAt = &maxTS
	}
	if maxPR > 0 {
		upd.LastPRNumber = &maxPR
	}
	var syncState domain.ForgeSyncState
	err = s.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
		var updErr error
		syncState, updErr = repos.Forge.UpdateForgeSyncState(ctx, upd)
		return updErr
	})
	if err != nil {
		return PollResult{}, err
	}
	if len(createdKeys) > 0 && s.onDeliveriesChanged != nil {
		s.onDeliveriesChanged(createdKeys)
	}
	dto := toForgeSyncStateDTO(syncState)
	return PollResult{
		Forge:        kind,
		Repository:   repo,
		CheckedPulls: len(candidates),
		Recorded:     recorded,
		CreatedCount: len(createdKeys),
		SyncState:    &dto,
	}, nil
}

// PollAll runs incremental poll sync across repositories (or all DB catalog
// repositories for the verified tenant when repositories is empty).
func (s *ForgeSyncService) PollAll(ctx context.Context, repositories []string) ([]PollResult, error) {
	repos := repositories
	if len(repos) == 0 {
		if s.useTenantCatalog {
			if tid, err := s.resolvePollTenant(ctx, ""); err == nil && !tid.IsEmpty() {
				repos = s.tenantDBRepositories(ctx, tid)
			}
		} else {
			repos = s.repositories
		}
	}
	results := make([]PollResult, 0, len(repos))
	for _, repo := range repos {
		res, err := s.PollRepository(ctx, repo, false)
		if err != nil {
			if rlErr, ok := errors.AsType[*ForgeRateLimitError](err); ok {
				results = append(results, PollResult{
					Forge:       rlErr.Forge,
					Repository:  repo,
					Recorded:    []DeliveryDTO{},
					RateLimited: true,
					RetryAfter:  s.RateLimitRemaining(rlErr.Forge).Seconds(),
					Error:       rlErr.Error(),
				})
				continue
			}
			return results, err
		}
		results = append(results, res)
	}
	return results, nil
}

// RunPollLoop periodically invokes PollAll until ctx is canceled.
func (s *ForgeSyncService) RunPollLoop(ctx context.Context, interval time.Duration) error {
	if interval <= 0 {
		interval = 60 * time.Second
	}
	s.runPollPass(ctx)

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			s.runPollPass(ctx)
		}
	}
}

func (s *ForgeSyncService) runPollPass(ctx context.Context) {
	if s.client == nil {
		return
	}
	if len(s.tenantBindings) > 0 {
		for _, b := range s.tenantBindings {
			if len(b.repositories) == 0 {
				continue
			}
			tCtx := ContextWithTenantID(ctx, b.tenantID)
			results, err := s.PollAll(tCtx, b.repositories)
			if err != nil {
				s.log.Warn("forge poll cycle failed",
					slog.String("tenant_id", string(b.tenantID)),
					slog.String("error", err.Error()),
				)
				continue
			}
			created := 0
			for _, r := range results {
				created += r.CreatedCount
			}
			if created > 0 {
				s.log.Info("forge poll cycle recorded deliveries",
					slog.String("tenant_id", string(b.tenantID)),
					slog.Int("repositories", len(results)),
					slog.Int("created_count", created),
				)
			}
		}
		return
	}
	if s.useTenantCatalog {
		if sys, ok := s.store.(SystemStore); ok {
			var tenants []domain.Tenant
			if err := sys.System(ctx, func(sysRepos system.Repos) error {
				var listErr error
				tenants, listErr = sysRepos.Tenants.ListTenants(ctx)
				return listErr
			}); err != nil {
				s.log.Warn("forge poll failed to enumerate tenants", slog.String("error", err.Error()))
				return
			}
			for _, t := range tenants {
				if t.Status != domain.TenantStatusActive {
					continue
				}
				tenantRepos := s.tenantDBRepositories(ctx, t.ID)
				if len(tenantRepos) == 0 {
					continue
				}
				results, err := s.PollAll(ContextWithTenantID(ctx, t.ID), tenantRepos)
				if err != nil {
					s.log.Warn("forge poll cycle failed",
						slog.String("tenant_id", string(t.ID)),
						slog.String("error", err.Error()),
					)
					continue
				}
				created := 0
				for _, r := range results {
					created += r.CreatedCount
				}
				if created > 0 {
					s.log.Info("forge poll cycle recorded deliveries",
						slog.String("tenant_id", string(t.ID)),
						slog.Int("repositories", len(results)),
						slog.Int("created_count", created),
					)
				}
			}
			return
		}
	}
	if !s.tenantID.IsEmpty() {
		repos := s.repositories
		if s.useTenantCatalog {
			repos = s.tenantDBRepositories(ctx, s.tenantID)
		}
		if len(repos) == 0 {
			return
		}
		results, err := s.PollAll(ContextWithTenantID(ctx, s.tenantID), repos)
		if err != nil {
			s.log.Warn("forge poll cycle failed", slog.String("error", err.Error()))
			return
		}
		created := 0
		for _, r := range results {
			created += r.CreatedCount
		}
		if created > 0 {
			s.log.Info("forge poll cycle recorded deliveries",
				slog.String("tenant_id", string(s.tenantID)),
				slog.Int("repositories", len(results)),
				slog.Int("created_count", created),
			)
		}
		return
	}
	if sys, ok := s.store.(SystemStore); ok {
		if len(s.repositories) == 0 {
			return
		}
		var tenants []domain.Tenant
		if err := sys.System(ctx, func(sysRepos system.Repos) error {
			var listErr error
			tenants, listErr = sysRepos.Tenants.ListTenants(ctx)
			return listErr
		}); err != nil {
			s.log.Warn("forge poll failed to enumerate tenants", slog.String("error", err.Error()))
			return
		}
		for _, t := range tenants {
			if t.Status != domain.TenantStatusActive {
				continue
			}
			tenantRepos := s.tenantDBRepositories(ctx, t.ID)
			if len(tenantRepos) == 0 {
				continue
			}
			results, err := s.PollAll(ContextWithTenantID(ctx, t.ID), tenantRepos)
			if err != nil {
				s.log.Warn("forge poll cycle failed",
					slog.String("tenant_id", string(t.ID)),
					slog.String("error", err.Error()),
				)
				continue
			}
			created := 0
			for _, r := range results {
				created += r.CreatedCount
			}
			if created > 0 {
				s.log.Info("forge poll cycle recorded deliveries",
					slog.String("tenant_id", string(t.ID)),
					slog.Int("repositories", len(results)),
					slog.Int("created_count", created),
				)
			}
		}
	}
}

// tenantDBRepositories loads enabled owner/repo slugs registered for tenantID
// in the tenant catalog repositories table.
func (s *ForgeSyncService) tenantDBRepositories(ctx context.Context, tenantID domain.TenantID) []string {
	var rows []domain.RepositoryRecord
	if err := s.store.Read(ctx, tenantID, func(repos store.Repos) error {
		var listErr error
		rows, listErr = repos.Catalog.ListRepositories(ctx, store.RepositoryFilter{})
		return listErr
	}); err != nil {
		return nil
	}
	seen := make(map[string]struct{}, len(rows))
	out := make([]string, 0, len(rows))
	for _, r := range rows {
		owner, repo, ok := ParseRepoSlug(r.Slug)
		if !ok {
			continue
		}
		slug := owner + "/" + repo
		if _, dup := seen[slug]; dup {
			continue
		}
		seen[slug] = struct{}{}
		out = append(out, slug)
	}
	sort.Strings(out)
	return out
}

// HasDynamicTargets reports whether the service has static repositories,
// tenant bindings, or a DB tenant catalog store to poll.
func (s *ForgeSyncService) HasDynamicTargets() bool {
	if s == nil || s.client == nil {
		return false
	}
	if len(s.repositories) > 0 || len(s.tenantBindings) > 0 {
		return true
	}
	_, hasSys := s.store.(SystemStore)
	return s.useTenantCatalog && hasSys
}

// ---------------------------------------------------------------------------
// Package-shared map/string helpers (used by spec_prs.go and projects_graph.go)
// ---------------------------------------------------------------------------

func stringFromMap(m map[string]any, key string) string {
	if m == nil {
		return ""
	}
	s, _ := m[key].(string)
	return strings.TrimSpace(s)
}

func intFromMap(m map[string]any, key string) int {
	if m == nil {
		return 0
	}
	switch v := m[key].(type) {
	case float64:
		return int(v)
	case int:
		return v
	case int64:
		return int(v)
	case json.Number:
		n, _ := v.Int64()
		return int(n)
	default:
		return 0
	}
}

func firstNonEmptyString(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}
