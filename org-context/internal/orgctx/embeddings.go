package orgctx

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/httpx"
)

const (
	DefaultEgressURL  = "http://ao-control:7691"
	DefaultEmbedModel = "embed"
	DefaultEmbedBatch = 32
	MaxEmbedDim       = 16000
	maxEmbedRespBytes = 32 << 20
)

var (
	reEmbedAlias = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)

	forbiddenUpstreamProviderEnvVars = []string{
		"OPENAI_API_KEY",
		"ANTHROPIC_API_KEY",
		"GEMINI_API_KEY",
		"GOOGLE_API_KEY",
		"COHERE_API_KEY",
		"VOYAGE_API_KEY",
		"MISTRAL_API_KEY",
		"AZURE_OPENAI_API_KEY",
		"OPENROUTER_API_KEY",
		"TOGETHER_API_KEY",
		"GROQ_API_KEY",
		"HF_TOKEN",
		"HUGGINGFACE_API_KEY",
		"HUGGING_FACE_HUB_TOKEN",
	}

	forbiddenProviderTokenPrefixes = []string{
		"sk-",
		"sk-ant-",
		"sk-proj-",
		"AIza",
		"hf_",
		"pa-",
		"gsk_",
	}
)

// EmbeddingConfigError represents an invalid or forbidden embedding configuration.
type EmbeddingConfigError struct {
	Message string
}

func (e *EmbeddingConfigError) Error() string { return e.Message }

// EmbeddingError represents a runtime HTTP/transport error calling egress embeddings.
type EmbeddingError struct {
	Message string
	Err     error
}

func (e *EmbeddingError) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("%s: %v", e.Message, e.Err)
	}
	return e.Message
}

func (e *EmbeddingError) Unwrap() error { return e.Err }

// Embedder generates dense vector embeddings for input texts.
type Embedder interface {
	Embed(ctx context.Context, texts []string) ([][]float64, error)
	ModelAlias() string
	ExpectedDim() int
}

// AssertNoUpstreamProviderKeys fails closed if any direct upstream LLM provider
// API key env var is present in env.
func AssertNoUpstreamProviderKeys(env map[string]string) error {
	var found []string
	for _, key := range forbiddenUpstreamProviderEnvVars {
		if strings.TrimSpace(env[key]) != "" {
			found = append(found, key)
		}
	}
	if len(found) > 0 {
		sort.Strings(found)
		return &EmbeddingConfigError{
			Message: fmt.Sprintf("org-context refuses direct upstream LLM provider keys (%s); route embeddings through ao-control egress", strings.Join(found, ", ")),
		}
	}
	return nil
}

// ResolveEmbeddingsURL normalizes an egress base URL into the exact OpenAI-compatible
// embeddings endpoint URL, rejecting embedded credentials.
func ResolveEmbeddingsURL(rawBase string) (string, error) {
	base := strings.TrimSpace(rawBase)
	if base == "" {
		base = DefaultEgressURL
	}
	u, err := url.Parse(base)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return "", &EmbeddingConfigError{Message: fmt.Sprintf("invalid egress URL %q", rawBase)}
	}
	if u.User != nil {
		return "", &EmbeddingConfigError{Message: "egress URL must not contain embedded userinfo credentials"}
	}
	p := strings.TrimRight(u.Path, "/")
	switch {
	case strings.HasSuffix(p, "/embeddings"):
		// Use as-is.
	case strings.HasSuffix(p, "/v1") || strings.HasSuffix(p, "/v1/llm"):
		p += "/embeddings"
	default:
		p += "/v1/embeddings"
	}
	u.Path = p
	return u.String(), nil
}

// EmbeddingConfig configures EgressEmbeddingClient.
type EmbeddingConfig struct {
	EgressURL       string
	ModelAlias      string
	Dimensions      int // 0 means omit dimensions field
	BatchSize       int
	Timeout         time.Duration
	Token           string
	DefaultTenantID string
	HTTPClient      *http.Client
	Tracer          *Tracer
}

// EgressEmbeddingClient calls ao-control's OpenAI-compatible embeddings route.
type EgressEmbeddingClient struct {
	endpoint        string
	model           string
	dimensions      int
	batchSize       int
	token           string
	defaultTenantID string
	httpClient      *http.Client
	tracer          *Tracer
}

// NewEgressEmbeddingClient validates cfg and creates an EgressEmbeddingClient.
func NewEgressEmbeddingClient(cfg EmbeddingConfig) (*EgressEmbeddingClient, error) {
	endpoint, err := ResolveEmbeddingsURL(cfg.EgressURL)
	if err != nil {
		return nil, err
	}
	model := strings.TrimSpace(cfg.ModelAlias)
	if model == "" {
		model = DefaultEmbedModel
	}
	if !reEmbedAlias.MatchString(model) {
		return nil, &EmbeddingConfigError{Message: fmt.Sprintf("invalid embedding model alias %q (must match %s)", model, reEmbedAlias.String())}
	}
	if cfg.Dimensions < 0 || cfg.Dimensions > MaxEmbedDim {
		return nil, &EmbeddingConfigError{Message: fmt.Sprintf("invalid embedding dimensions %d", cfg.Dimensions)}
	}
	tok := strings.TrimSpace(cfg.Token)
	for _, pfx := range forbiddenProviderTokenPrefixes {
		if strings.HasPrefix(tok, pfx) {
			return nil, &EmbeddingConfigError{Message: fmt.Sprintf("egress token looks like a direct provider key (prefix %q); refusing", pfx)}
		}
	}
	batch := cfg.BatchSize
	if batch <= 0 {
		batch = DefaultEmbedBatch
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	hc := cfg.HTTPClient
	if hc == nil {
		hc = httpx.NewOutboundClient(httpx.OutboundPolicy{
			Timeout:              timeout,
			AllowPrivateNetworks: true,
			AllowLoopback:        isExplicitLoopbackURL(endpoint),
			AllowedHosts:         pinnedOutboundHosts(endpoint),
			RedirectMode:         httpx.RedirectReject,
		})
	} else {
		cloned := *hc
		if cloned.CheckRedirect == nil {
			cloned.CheckRedirect = httpx.RejectRedirect
		}
		hc = &cloned
	}
	defTenant := strings.TrimSpace(cfg.DefaultTenantID)
	if defTenant == "" {
		defTenant = strings.TrimSpace(os.Getenv("ORG_CONTEXT_DEFAULT_TENANT_ID"))
	}
	return &EgressEmbeddingClient{
		endpoint:        endpoint,
		model:           model,
		dimensions:      cfg.Dimensions,
		batchSize:       batch,
		token:           tok,
		defaultTenantID: defTenant,
		httpClient:      hc,
		tracer:          cfg.Tracer,
	}, nil
}

// ReadTokenFromEnvOrFile resolves a token from value, file, or fallback keys.
func ReadTokenFromEnvOrFile(directVal, filePath string) (string, error) {
	if v := strings.TrimSpace(directVal); v != "" {
		return v, nil
	}
	if f := strings.TrimSpace(filePath); f != "" {
		// #nosec G304 -- explicitly configured token file path
		b, err := os.ReadFile(f)
		if err != nil {
			return "", fmt.Errorf("read token file %s: %w", f, err)
		}
		return strings.TrimSpace(string(b)), nil
	}
	return "", nil
}

func (c *EgressEmbeddingClient) ModelAlias() string { return c.model }
func (c *EgressEmbeddingClient) ExpectedDim() int   { return c.dimensions }

func (c *EgressEmbeddingClient) Embed(ctx context.Context, texts []string) ([][]float64, error) {
	if len(texts) == 0 {
		return nil, nil
	}
	out := make([][]float64, 0, len(texts))
	for start := 0; start < len(texts); start += c.batchSize {
		end := min(start+c.batchSize, len(texts))
		batchVecs, err := c.embedBatch(ctx, texts[start:end])
		if err != nil {
			return nil, err
		}
		out = append(out, batchVecs...)
	}
	return out, nil
}

func (c *EgressEmbeddingClient) embedBatch(ctx context.Context, batch []string) ([][]float64, error) {
	spanCtx, span := c.tracer.StartSpan(ctx, "embeddings.request", SpanKindClient, map[string]string{
		"gen_ai.request.model":         c.model,
		"org_context.embed.batch_size": strconv.Itoa(len(batch)),
	})
	defer span.End()

	payload := map[string]any{
		"model":           c.model,
		"input":           batch,
		"encoding_format": "float",
	}
	if c.dimensions > 0 {
		payload["dimensions"] = c.dimensions
	}
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		e := &EmbeddingError{Message: "marshal embeddings request", Err: err}
		span.SetError(e)
		return nil, e
	}
	req, err := http.NewRequestWithContext(spanCtx, http.MethodPost, c.endpoint, bytes.NewReader(bodyBytes)) // #nosec G704 -- validated operator egress URL
	if err != nil {
		e := &EmbeddingError{Message: "build embeddings request", Err: err}
		span.SetError(e)
		return nil, e
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	tenantID := strings.TrimSpace(CorrelationFromContext(ctx).TenantID)
	if tenantID == "" {
		tenantID = c.defaultTenantID
	}
	if tenantID != "" {
		req.Header.Set(DefaultTenantHeader, tenantID)
	}
	InjectTraceContext(spanCtx, req.Header)

	resp, err := c.httpClient.Do(req) // #nosec G704 -- operator-configured egress endpoint
	if err != nil {
		e := &EmbeddingError{Message: "egress embeddings request failed", Err: err}
		span.SetError(e)
		return nil, e
	}
	defer func() { _ = resp.Body.Close() }()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxEmbedRespBytes))
	if err != nil {
		e := &EmbeddingError{Message: "read embeddings response", Err: err}
		span.SetError(e)
		return nil, e
	}
	if resp.StatusCode != http.StatusOK {
		e := &EmbeddingError{Message: fmt.Sprintf("egress embeddings returned HTTP %d", resp.StatusCode)}
		span.SetError(e)
		return nil, e
	}

	var parsed struct {
		Data []struct {
			Index     int       `json:"index"`
			Embedding []float64 `json:"embedding"`
		} `json:"data"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		e := &EmbeddingError{Message: "decode embeddings response", Err: err}
		span.SetError(e)
		return nil, e
	}
	if len(parsed.Data) != len(batch) {
		e := &EmbeddingError{Message: fmt.Sprintf("egress embeddings returned %d vectors for %d inputs", len(parsed.Data), len(batch))}
		span.SetError(e)
		return nil, e
	}
	sort.Slice(parsed.Data, func(i, j int) bool { return parsed.Data[i].Index < parsed.Data[j].Index })
	vecs := make([][]float64, len(batch))
	for i, item := range parsed.Data {
		if len(item.Embedding) == 0 {
			e := &EmbeddingError{Message: fmt.Sprintf("empty embedding vector at index %d", i)}
			span.SetError(e)
			return nil, e
		}
		if c.dimensions > 0 && len(item.Embedding) != c.dimensions {
			e := &EmbeddingError{Message: fmt.Sprintf("embedding dimension mismatch: got %d, want %d", len(item.Embedding), c.dimensions)}
			span.SetError(e)
			return nil, e
		}
		vecs[i] = item.Embedding
	}
	return vecs, nil
}
