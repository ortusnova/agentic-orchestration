package apihttp

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store/system"
)

const (
	// MaxWebhookBodyBytes caps incoming GitHub/Forgejo webhook bodies at 2 MiB.
	MaxWebhookBodyBytes = 2 << 20

	defaultForgeRateLimitBackoff = 300 * time.Second
	maxForgeRateLimitBackoff     = 3600 * time.Second
	defaultForgeHTTPTimeout      = 15 * time.Second
	maxForgeResponseBytes        = 4 << 20 // 4 MiB
	storyBranchPrefix            = "sortie/"
)

var (
	reStoryTrailer = regexp.MustCompile(`(?im)^[ \t]*Story:[ \t]*` + "`?" + `([a-z0-9]+(?:-[a-z0-9]+)*/[a-z0-9]+(?:-[a-z0-9]+)*)` + "`?" + `[ \t]*\r?$`)
	rePlanKeySeg   = regexp.MustCompile(`^[a-z0-9]+(?:-[a-z0-9]+)*$`)
	reLinkNext     = regexp.MustCompile(`<([^>]+)>;\s*rel="next"`)
)

// ForgeSyncStore defines the tenant-scoped Unit-of-Work persistence contract
// needed by ForgeSyncService. *store.Store satisfies this interface directly.
type ForgeSyncStore interface {
	store.TenantTxRunner
}

// ForgePR is the normalized pull request payload returned by a ForgeClient or
// decoded from a GitHub/Forgejo webhook event.
type ForgePR struct {
	Number             int    `json:"number"`
	Title              string `json:"title"`
	Body               string `json:"body"`
	State              string `json:"state"`
	Merged             bool   `json:"merged"`
	MergedAt           string `json:"merged_at"`
	UpdatedAt          string `json:"updated_at"`
	ClosedAt           string `json:"closed_at"`
	HTMLURL            string `json:"html_url"`
	URL                string `json:"url"`
	HeadBranch         string `json:"head_branch"`
	MergeCommitSHA     string `json:"merge_commit_sha"`
	MergeCommitMessage string `json:"merge_commit_message"`
}

// IsMerged reports whether pr represents a merged pull request.
func (p ForgePR) IsMerged() bool {
	return p.Merged || strings.TrimSpace(p.MergedAt) != ""
}

// EffectiveTimestamp returns the canonical ordering timestamp for pr.
func (p ForgePR) EffectiveTimestamp() string {
	for _, ts := range []string{p.UpdatedAt, p.MergedAt, p.ClosedAt} {
		if trimmed := strings.TrimSpace(ts); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

// ForgeClient abstracts read-only closed-PR pagination and commit message
// lookups against GitHub or Forgejo.
type ForgeClient interface {
	Kind() domain.ForgeKind
	PullsSince(ctx context.Context, repository, since string) ([]ForgePR, error)
	CommitMessage(ctx context.Context, repository, sha string) (string, error)
}

// ForgeError reports a failed upstream GitHub or Forgejo API request.
type ForgeError struct {
	Forge      domain.ForgeKind
	StatusCode int
	Message    string
	Cause      error
}

func (e *ForgeError) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("forge %s error: %s: %v", e.Forge, e.Message, e.Cause)
	}
	return fmt.Sprintf("forge %s error: %s", e.Forge, e.Message)
}

func (e *ForgeError) Unwrap() error { return e.Cause }

// ForgeRateLimitError reports an HTTP 403/429 rate-limit response from a forge.
type ForgeRateLimitError struct {
	ForgeError
	RetryAfter time.Duration
	ResetAt    time.Time
}

// WebhookAuthError reports failed HMAC verification or missing webhook secret.
type WebhookAuthError struct {
	Code    string
	Message string
}

func (e *WebhookAuthError) Error() string { return e.Code + ": " + e.Message }

// WebhookPayloadError reports malformed or incomplete webhook JSON payloads.
type WebhookPayloadError struct {
	Message string
}

func (e *WebhookPayloadError) Error() string { return e.Message }

// StoryAttribution pairs a canonical "<change>/<story>" plan key with how it
// was attributed from a merged pull request.
type StoryAttribution struct {
	PlanKey     string
	Attribution domain.DeliveryAttribution
}

// SignGitHubWebhook computes the GitHub X-Hub-Signature-256 header value.
func SignGitHubWebhook(secret string, rawBody []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(rawBody)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

// SignForgejoWebhook computes the Forgejo X-Forgejo-Signature hex digest value.
func SignForgejoWebhook(secret string, rawBody []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(rawBody)
	return hex.EncodeToString(mac.Sum(nil))
}

// VerifyWebhookSignature verifies GitHub X-Hub-Signature-256 and/or Forgejo
// X-Forgejo-Signature / X-Gitea-Signature HMAC-SHA256 headers in constant time.
// Returns the detected ForgeKind or a *WebhookAuthError fail-closed.
func VerifyWebhookSignature(rawBody []byte, headers http.Header, secret, forgeHint string) (domain.ForgeKind, error) {
	if secret == "" {
		return "", &WebhookAuthError{
			Code:    "webhook_not_configured",
			Message: "forge webhook secret is not configured",
		}
	}

	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(rawBody)
	expectedBytes := mac.Sum(nil)

	hubSig := headerLookup(headers, "X-Hub-Signature-256")
	forgejoSig := headerLookup(headers, "X-Forgejo-Signature")
	if forgejoSig == "" {
		forgejoSig = headerLookup(headers, "X-Gitea-Signature")
	}

	if hubSig == "" && forgejoSig == "" {
		return "", &WebhookAuthError{
			Code:    "missing_signature",
			Message: "missing X-Hub-Signature-256 or X-Forgejo-Signature header",
		}
	}

	if hubSig != "" {
		if len(hubSig) < 7 || !strings.EqualFold(hubSig[:7], "sha256=") {
			return "", &WebhookAuthError{
				Code:    "invalid_signature",
				Message: "X-Hub-Signature-256 must start with sha256=",
			}
		}
		gotHex := strings.TrimSpace(hubSig[7:])
		gotBytes, err := hex.DecodeString(gotHex)
		if err != nil || !hmac.Equal(gotBytes, expectedBytes) {
			return "", &WebhookAuthError{
				Code:    "invalid_signature",
				Message: "X-Hub-Signature-256 verification failed",
			}
		}
	}

	if forgejoSig != "" {
		rawHex := forgejoSig
		if len(rawHex) >= 7 && strings.EqualFold(rawHex[:7], "sha256=") {
			rawHex = strings.TrimSpace(rawHex[7:])
		}
		gotBytes, err := hex.DecodeString(rawHex)
		if err != nil || !hmac.Equal(gotBytes, expectedBytes) {
			return "", &WebhookAuthError{
				Code:    "invalid_signature",
				Message: "X-Forgejo-Signature verification failed",
			}
		}
	}

	hint := domain.ForgeKind(strings.ToLower(strings.TrimSpace(forgeHint)))
	if domain.IsValidForgeKind(hint) {
		return hint, nil
	}
	if forgejoSig != "" ||
		headerLookup(headers, "X-Forgejo-Event") != "" ||
		headerLookup(headers, "X-Forgejo-Delivery") != "" ||
		headerLookup(headers, "X-Gitea-Event") != "" ||
		headerLookup(headers, "X-Gitea-Delivery") != "" {
		return domain.ForgeKindForgejo, nil
	}
	return domain.ForgeKindGitHub, nil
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
		if tenantID.IsEmpty() && len(bindings) == 0 {
			return nil, domain.NewError(domain.ErrCodeValidation, "multi-tenant forge sync requires TenantID or TenantBindings")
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

func (s *ForgeSyncService) verifyWebhookTenant(rawBody []byte, headers http.Header, forgeHint string) (domain.TenantID, domain.ForgeKind, map[string]struct{}, error) {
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
	if err := tid.Validate(); err != nil {
		return "", "", nil, &WebhookAuthError{
			Code:    "webhook_not_configured",
			Message: "forge webhook tenant binding is not configured",
		}
	}
	return tid, fk, nil, nil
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
	tenantID, forgeKind, allowedRepos, err := s.verifyWebhookTenant(rawBody, headers, forgeHint)
	if err != nil {
		return WebhookResult{}, err
	}

	var payload map[string]any
	if err := json.Unmarshal(rawBody, &payload); err != nil || payload == nil {
		return WebhookResult{}, &WebhookPayloadError{Message: "webhook payload must be a valid JSON object"}
	}

	eventType := firstHeaderValue(headers, "X-Forgejo-Event", "X-Gitea-Event", "X-GitHub-Event")
	if eventType == "" {
		if _, ok := payload["pull_request"].(map[string]any); ok {
			eventType = "pull_request"
		}
	}
	eventType = strings.ToLower(strings.TrimSpace(eventType))

	bodySum := sha256.Sum256(rawBody)
	bodySHA := hex.EncodeToString(bodySum[:])
	deliveryID := firstHeaderValue(headers, "X-Forgejo-Delivery", "X-Gitea-Delivery", "X-GitHub-Delivery")
	if deliveryID == "" {
		deliveryID = "sha256:" + bodySHA
	}

	repo := extractRepoFullName(payload)
	if len(allowedRepos) > 0 && repo != "" {
		if _, ok := allowedRepos[repo]; !ok {
			return WebhookResult{}, &WebhookAuthError{
				Code:    "repository_not_bound",
				Message: fmt.Sprintf("repository %q is not bound to verified webhook tenant", repo),
			}
		}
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

	if eventType != "" && eventType != "pull_request" {
		return WebhookResult{
			Status:       "ignored",
			Replayed:     false,
			Forge:        forgeKind,
			DeliveryID:   deliveryID,
			Repository:   repo,
			Reason:       fmt.Sprintf("event %q is not pull_request", eventType),
			Recorded:     []DeliveryDTO{},
			CreatedCount: 0,
		}, nil
	}

	prMap, ok := payload["pull_request"].(map[string]any)
	if !ok || prMap == nil {
		return WebhookResult{
			Status:       "ignored",
			Replayed:     false,
			Forge:        forgeKind,
			DeliveryID:   deliveryID,
			Repository:   repo,
			Reason:       "payload has no pull_request object",
			Recorded:     []DeliveryDTO{},
			CreatedCount: 0,
		}, nil
	}

	action := strings.ToLower(strings.TrimSpace(stringFromMap(payload, "action")))
	pr := parseForgePRFromMap(prMap)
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

	if repo == "" {
		repo = extractBaseRepoFullName(prMap)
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
				cmp := compareRFC3339(ts, cursorTS)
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
		if cmp := compareRFC3339(candidates[i].ts, candidates[j].ts); cmp != 0 {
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
			if maxTS == "" || compareRFC3339(c.ts, maxTS) > 0 {
				maxTS = c.ts
				maxPR = c.num
			} else if compareRFC3339(c.ts, maxTS) == 0 && c.num > maxPR {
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

// PollAll runs incremental poll sync across repositories (or all configured
// repositories when repositories is nil).
func (s *ForgeSyncService) PollAll(ctx context.Context, repositories []string) ([]PollResult, error) {
	repos := repositories
	if repos == nil {
		repos = s.repositories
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
	if len(s.repositories) == 0 {
		return
	}
	if !s.tenantID.IsEmpty() {
		results, err := s.PollAll(ContextWithTenantID(ctx, s.tenantID), nil)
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
			results, err := s.PollAll(ContextWithTenantID(ctx, t.ID), nil)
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

// RegisterForgeSyncRoutes mounts the forge sync and webhook endpoints on mux:
//   - POST /api/v1/forge/sync
//   - POST /api/v1/webhooks/forge
//   - POST /api/v1/webhooks/{forge}
func RegisterForgeSyncRoutes(mux *http.ServeMux, auth *Authenticator, svc *ForgeSyncService) {
	if svc == nil {
		return
	}
	if auth != nil {
		mux.Handle("POST /api/v1/forge/sync", auth.RequireOrigin(auth.RequireOperator(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			handleTriggerForgeSync(w, r, svc)
		}))))
	}
	mux.Handle("POST /api/v1/webhooks/forge", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handleForgeWebhook(w, r, svc, "")
	}))
	mux.Handle("POST /api/v1/webhooks/{forge}", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		forge := strings.ToLower(strings.TrimSpace(r.PathValue("forge")))
		if forge != string(domain.ForgeKindGitHub) && forge != string(domain.ForgeKindForgejo) {
			writeError(w, http.StatusNotFound, "unknown_forge", fmt.Sprintf("unsupported forge %q", forge))
			return
		}
		handleForgeWebhook(w, r, svc, forge)
	}))
}

func handleTriggerForgeSync(w http.ResponseWriter, r *http.Request, svc *ForgeSyncService) {
	_, tenantID, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	var body struct {
		Repositories []string `json:"repositories"`
	}
	if err := decodeBoundedJSON(r.Body, maxDecisionBodyBytes, &body, true); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	results, err := svc.PollAll(r.Context(), body.Repositories)
	if err != nil {
		if _, isForge := errors.AsType[*ForgeError](err); isForge {
			writeError(w, http.StatusBadGateway, "forge_error", err.Error())
			return
		}
		writeDomainError(w, err)
		return
	}
	var states []domain.ForgeSyncState
	err = svc.store.Read(r.Context(), tenantID, func(repos store.Repos) error {
		var listErr error
		states, listErr = repos.Forge.ListForgeSyncStates(r.Context(), "", "")
		return listErr
	})
	if err != nil {
		writeDomainError(w, err)
		return
	}
	stateDTOs := make([]ForgeSyncStateDTO, 0, len(states))
	for _, st := range states {
		stateDTOs = append(stateDTOs, toForgeSyncStateDTO(st))
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"results":    results,
		"sync_state": stateDTOs,
	})
}

func handleForgeWebhook(w http.ResponseWriter, r *http.Request, svc *ForgeSyncService, forgeHint string) {
	raw, err := io.ReadAll(io.LimitReader(r.Body, MaxWebhookBodyBytes+1))
	if err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "failed to read webhook body")
		return
	}
	if len(raw) > MaxWebhookBodyBytes {
		writeError(w, http.StatusRequestEntityTooLarge, "too_large", fmt.Sprintf("webhook body exceeds %d bytes", MaxWebhookBodyBytes))
		return
	}
	res, err := svc.HandleWebhook(r.Context(), raw, r.Header, forgeHint)
	if err != nil {
		if authErr, ok := errors.AsType[*WebhookAuthError](err); ok {
			writeError(w, http.StatusUnauthorized, authErr.Code, authErr.Message)
			return
		}
		if payloadErr, ok := errors.AsType[*WebhookPayloadError](err); ok {
			writeError(w, http.StatusBadRequest, "invalid_payload", payloadErr.Message)
			return
		}
		writeDomainError(w, err)
		return
	}
	code := http.StatusOK
	if res.CreatedCount > 0 {
		code = http.StatusAccepted
	}
	writeJSON(w, code, res)
}

// ---------------------------------------------------------------------------
// HTTP Forge Clients (GitHub & Forgejo)
// ---------------------------------------------------------------------------

// HTTPForgeClient implements ForgeClient over HTTP for GitHub or Forgejo.
type HTTPForgeClient struct {
	kind     domain.ForgeKind
	baseURL  string
	token    string
	pageSize int
	client   *http.Client
	nowFn    func() time.Time
}

// NewHTTPForgeClient constructs an HTTPForgeClient for github or forgejo.
func NewHTTPForgeClient(kind domain.ForgeKind, baseURL, token string, client *http.Client) (*HTTPForgeClient, error) {
	if !domain.IsValidForgeKind(kind) {
		return nil, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid forge kind %q", kind))
	}
	cleanURL := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if cleanURL == "" {
		if kind == domain.ForgeKindGitHub {
			cleanURL = "https://api.github.com"
		} else {
			return nil, domain.NewError(domain.ErrCodeValidation, "forgejo requires a base URL")
		}
	}
	if !strings.HasPrefix(cleanURL, "http://") && !strings.HasPrefix(cleanURL, "https://") {
		return nil, domain.NewError(domain.ErrCodeValidation, "forge base URL must start with http:// or https://")
	}
	if client == nil {
		client = &http.Client{Timeout: defaultForgeHTTPTimeout}
	}
	return &HTTPForgeClient{
		kind:     kind,
		baseURL:  cleanURL,
		token:    strings.TrimSpace(token),
		pageSize: 50,
		client:   client,
		nowFn:    time.Now,
	}, nil
}

// Kind returns the forge kind ("github" or "forgejo").
func (c *HTTPForgeClient) Kind() domain.ForgeKind { return c.kind }

// PullsSince paginates closed PRs sorted by recent update and stops once PR
// timestamps fall before since.
func (c *HTTPForgeClient) PullsSince(ctx context.Context, repository, since string) ([]ForgePR, error) {
	owner, repo, ok := strings.Cut(strings.TrimSpace(repository), "/")
	if !ok || owner == "" || repo == "" {
		return nil, &ForgeError{Forge: c.kind, Message: fmt.Sprintf("invalid repository %q", repository)}
	}
	if c.kind == domain.ForgeKindGitHub {
		return c.githubPullsSince(ctx, owner, repo, since)
	}
	return c.forgejoPullsSince(ctx, owner, repo, since)
}

func (c *HTTPForgeClient) githubPullsSince(ctx context.Context, owner, repo, since string) ([]ForgePR, error) {
	nextURL := fmt.Sprintf("%s/repos/%s/%s/pulls?state=closed&sort=updated&direction=desc&per_page=100",
		c.baseURL, url.PathEscape(owner), url.PathEscape(repo))
	var out []ForgePR
	for nextURL != "" {
		raw, hdr, err := c.doGet(ctx, nextURL)
		if err != nil {
			return nil, err
		}
		var items []map[string]any
		if err := json.Unmarshal(raw, &items); err != nil {
			return nil, &ForgeError{Forge: c.kind, Message: "invalid pull list JSON", Cause: err}
		}
		if len(items) == 0 {
			break
		}
		reachedCursor := false
		for _, m := range items {
			pr := parseForgePRFromMap(m)
			ts := pr.EffectiveTimestamp()
			if since != "" && ts != "" && compareRFC3339(ts, since) < 0 {
				reachedCursor = true
				break
			}
			out = append(out, pr)
		}
		if reachedCursor {
			break
		}
		nextURL = parseNextLink(hdr.Get("Link"))
	}
	return out, nil
}

func (c *HTTPForgeClient) forgejoPullsSince(ctx context.Context, owner, repo, since string) ([]ForgePR, error) {
	pageSize := c.pageSize
	if pageSize <= 0 {
		pageSize = 50
	}
	var out []ForgePR
	for page := 1; page <= 100; page++ {
		endpoint := fmt.Sprintf("%s/api/v1/repos/%s/%s/pulls?state=closed&sort=recentupdate&limit=%d&page=%d",
			c.baseURL, url.PathEscape(owner), url.PathEscape(repo), pageSize, page)
		raw, _, err := c.doGet(ctx, endpoint)
		if err != nil {
			return nil, err
		}
		var items []map[string]any
		if err := json.Unmarshal(raw, &items); err != nil {
			return nil, &ForgeError{Forge: c.kind, Message: "invalid pull list JSON", Cause: err}
		}
		if len(items) == 0 {
			break
		}
		reachedCursor := false
		for _, m := range items {
			pr := parseForgePRFromMap(m)
			ts := pr.EffectiveTimestamp()
			if since != "" && ts != "" && compareRFC3339(ts, since) < 0 {
				reachedCursor = true
				break
			}
			out = append(out, pr)
		}
		if reachedCursor || len(items) < pageSize {
			break
		}
	}
	return out, nil
}

// CommitMessage fetches the commit message for sha from GitHub or Forgejo.
func (c *HTTPForgeClient) CommitMessage(ctx context.Context, repository, sha string) (string, error) {
	owner, repo, ok := strings.Cut(strings.TrimSpace(repository), "/")
	if !ok || owner == "" || repo == "" {
		return "", &ForgeError{Forge: c.kind, Message: fmt.Sprintf("invalid repository %q", repository)}
	}
	cleanSHA := strings.TrimSpace(sha)
	if cleanSHA == "" {
		return "", nil
	}
	var endpoint string
	if c.kind == domain.ForgeKindGitHub {
		endpoint = fmt.Sprintf("%s/repos/%s/%s/commits/%s", c.baseURL, url.PathEscape(owner), url.PathEscape(repo), url.PathEscape(cleanSHA))
	} else {
		endpoint = fmt.Sprintf("%s/api/v1/repos/%s/%s/git/commits/%s", c.baseURL, url.PathEscape(owner), url.PathEscape(repo), url.PathEscape(cleanSHA))
	}
	raw, _, err := c.doGet(ctx, endpoint)
	if err != nil {
		return "", err
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		return "", &ForgeError{Forge: c.kind, Message: "invalid commit JSON", Cause: err}
	}
	if commitObj, ok := doc["commit"].(map[string]any); ok {
		return stringFromMap(commitObj, "message"), nil
	}
	return stringFromMap(doc, "message"), nil
}

func (c *HTTPForgeClient) doGet(ctx context.Context, endpoint string) ([]byte, http.Header, error) {
	baseParsed, err := url.Parse(c.baseURL)
	if err != nil {
		return nil, nil, &ForgeError{Forge: c.kind, Message: "invalid forge base URL", Cause: err}
	}
	targetParsed, err := url.Parse(endpoint)
	if err != nil || !strings.EqualFold(targetParsed.Scheme, baseParsed.Scheme) || !strings.EqualFold(targetParsed.Host, baseParsed.Host) {
		return nil, nil, &ForgeError{Forge: c.kind, Message: "refused cross-origin forge endpoint"}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetParsed.String(), http.NoBody) // #nosec G704 -- target validated same-origin with operator-configured forge baseURL
	if err != nil {
		return nil, nil, &ForgeError{Forge: c.kind, Message: "build request failed", Cause: err}
	}
	if c.kind == domain.ForgeKindGitHub {
		req.Header.Set("Accept", "application/vnd.github+json")
		req.Header.Set("X-GitHub-Api-Version", "2022-11-28")
		if c.token != "" {
			req.Header.Set("Authorization", "Bearer "+c.token)
		}
	} else {
		req.Header.Set("Accept", "application/json")
		if c.token != "" {
			req.Header.Set("Authorization", "token "+c.token)
		}
	}

	resp, err := c.client.Do(req) // #nosec G704 -- target validated same-origin with operator-configured forge baseURL
	if err != nil {
		return nil, nil, &ForgeError{Forge: c.kind, Message: "request failed", Cause: err}
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxForgeResponseBytes))
	if err != nil {
		return nil, nil, &ForgeError{Forge: c.kind, StatusCode: resp.StatusCode, Message: "read response failed", Cause: err}
	}
	if resp.StatusCode == http.StatusTooManyRequests ||
		(resp.StatusCode == http.StatusForbidden && (resp.Header.Get("X-RateLimit-Remaining") == "0" || strings.Contains(strings.ToLower(string(body)), "rate limit"))) {
		retryAfter, resetAt := parseRateLimitHeaders(resp.Header, c.nowFn().UTC())
		return nil, resp.Header, &ForgeRateLimitError{
			ForgeError: ForgeError{
				Forge:      c.kind,
				StatusCode: resp.StatusCode,
				Message:    fmt.Sprintf("HTTP %d rate limited", resp.StatusCode),
			},
			RetryAfter: retryAfter,
			ResetAt:    resetAt,
		}
	}
	if resp.StatusCode >= 400 {
		return nil, resp.Header, &ForgeError{
			Forge:      c.kind,
			StatusCode: resp.StatusCode,
			Message:    fmt.Sprintf("HTTP %d from %s", resp.StatusCode, endpoint),
		}
	}
	return body, resp.Header, nil
}

func parseRateLimitHeaders(hdr http.Header, now time.Time) (time.Duration, time.Time) {
	var retryAfter time.Duration
	if raw := strings.TrimSpace(hdr.Get("Retry-After")); raw != "" {
		if secs, err := strconv.ParseFloat(raw, 64); err == nil && secs > 0 {
			retryAfter = time.Duration(secs * float64(time.Second))
		} else if t, err := http.ParseTime(raw); err == nil && t.After(now) {
			retryAfter = t.Sub(now)
		}
	}
	var resetAt time.Time
	if raw := strings.TrimSpace(hdr.Get("X-RateLimit-Reset")); raw != "" {
		if epoch, err := strconv.ParseInt(raw, 10, 64); err == nil && epoch > 0 {
			resetAt = time.Unix(epoch, 0).UTC()
		}
	}
	return retryAfter, resetAt
}

func parseNextLink(linkHeader string) string {
	if m := reLinkNext.FindStringSubmatch(linkHeader); len(m) == 2 {
		return strings.TrimSpace(m[1])
	}
	return ""
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

func parseForgePRFromMap(m map[string]any) ForgePR {
	pr := ForgePR{
		Number:         intFromMap(m, "number"),
		Title:          stringFromMap(m, "title"),
		Body:           stringFromMap(m, "body"),
		State:          stringFromMap(m, "state"),
		MergedAt:       stringFromMap(m, "merged_at"),
		UpdatedAt:      stringFromMap(m, "updated_at"),
		ClosedAt:       stringFromMap(m, "closed_at"),
		HTMLURL:        stringFromMap(m, "html_url"),
		URL:            stringFromMap(m, "url"),
		MergeCommitSHA: stringFromMap(m, "merge_commit_sha"),
	}
	if b, ok := m["merged"].(bool); ok {
		pr.Merged = b
	}
	if head, ok := m["head"].(map[string]any); ok {
		pr.HeadBranch = stringFromMap(head, "ref")
	}
	if mc, ok := m["merge_commit"].(map[string]any); ok {
		pr.MergeCommitMessage = stringFromMap(mc, "message")
	}
	return pr
}

func extractRepoFullName(payload map[string]any) string {
	if repoObj, ok := payload["repository"].(map[string]any); ok {
		return strings.TrimSpace(stringFromMap(repoObj, "full_name"))
	}
	return ""
}

func extractBaseRepoFullName(prMap map[string]any) string {
	base, ok := prMap["base"].(map[string]any)
	if !ok {
		return ""
	}
	repoObj, ok := base["repo"].(map[string]any)
	if !ok {
		return ""
	}
	return strings.TrimSpace(stringFromMap(repoObj, "full_name"))
}

func headerLookup(h http.Header, name string) string {
	if h == nil {
		return ""
	}
	if v := strings.TrimSpace(h.Get(name)); v != "" {
		return v
	}
	for k, vals := range h {
		if strings.EqualFold(k, name) {
			for _, v := range vals {
				if trimmed := strings.TrimSpace(v); trimmed != "" {
					return trimmed
				}
			}
		}
	}
	return ""
}

func firstHeaderValue(h http.Header, keys ...string) string {
	for _, k := range keys {
		if v := headerLookup(h, k); v != "" {
			return v
		}
	}
	return ""
}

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

func compareRFC3339(left, right string) int {
	lt, lOK := parseTimestamp(left)
	rt, rOK := parseTimestamp(right)
	if lOK && rOK {
		if lt.Before(rt) {
			return -1
		}
		if lt.After(rt) {
			return 1
		}
		return 0
	}
	return strings.Compare(strings.TrimSpace(left), strings.TrimSpace(right))
}

func parseTimestamp(raw string) (time.Time, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return time.Time{}, false
	}
	for _, layout := range []string{time.RFC3339Nano, time.RFC3339} {
		if t, err := time.Parse(layout, s); err == nil {
			return t.UTC(), true
		}
	}
	return time.Time{}, false
}
