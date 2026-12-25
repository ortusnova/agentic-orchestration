package orgctx

import (
	"fmt"
	"maps"
	"math"
	"strings"
	"time"
)

// DefaultEmbeddingDimension matches pgvector's initial vector column width.
const DefaultEmbeddingDimension = 1536

// ContextSource represents a configured Git or WebDAV knowledge source.
type ContextSource struct {
	TenantID       string         `json:"tenant_id"`
	ID             string         `json:"id"`
	Name           string         `json:"name"`
	SourceType     string         `json:"source_type"`
	URI            string         `json:"uri"`
	ACLScope       string         `json:"acl_scope"`
	Namespace      string         `json:"namespace"`
	SpaceID        string         `json:"space_id"`
	OwnerPrincipal string         `json:"owner_principal"`
	AllowedGroups  []string       `json:"allowed_groups"`
	Metadata       map[string]any `json:"metadata"`
	CreatedAt      time.Time      `json:"created_at"`
	UpdatedAt      time.Time      `json:"updated_at"`
}

// ContextDocument represents an indexed document belonging to a ContextSource.
type ContextDocument struct {
	TenantID       string         `json:"tenant_id"`
	ID             string         `json:"id"`
	SourceID       string         `json:"source_id"`
	ExternalID     string         `json:"external_id"`
	Title          string         `json:"title"`
	URI            string         `json:"uri"`
	ContentHash    string         `json:"content_hash"`
	ACLScope       string         `json:"acl_scope"`
	Namespace      string         `json:"namespace"`
	SpaceID        string         `json:"space_id"`
	OwnerPrincipal string         `json:"owner_principal"`
	AllowedGroups  []string       `json:"allowed_groups"`
	Metadata       map[string]any `json:"metadata"`
	CreatedAt      time.Time      `json:"created_at"`
	UpdatedAt      time.Time      `json:"updated_at"`
}

// ContextChunk represents an indexed text chunk with an optional dense embedding.
type ContextChunk struct {
	TenantID       string         `json:"tenant_id"`
	ID             string         `json:"id"`
	DocumentID     string         `json:"document_id"`
	SourceID       string         `json:"source_id"`
	ChunkIndex     int            `json:"chunk_index"`
	Content        string         `json:"content"`
	TokenCount     int            `json:"token_count"`
	ACLScope       string         `json:"acl_scope"`
	Namespace      string         `json:"namespace"`
	SpaceID        string         `json:"space_id"`
	OwnerPrincipal string         `json:"owner_principal"`
	AllowedGroups  []string       `json:"allowed_groups"`
	Embedding      []float64      `json:"embedding,omitempty"`
	Metadata       map[string]any `json:"metadata"`
	CreatedAt      time.Time      `json:"created_at"`
	UpdatedAt      time.Time      `json:"updated_at"`
}

// ScoredChunk pairs a chunk with its parent document metadata and raw score.
type ScoredChunk struct {
	Chunk            ContextChunk
	DocumentTitle    string
	DocumentURI      string
	DocumentExternal string
	Score            float64
}

// SearchHit is a fused RRF hybrid search result.
type SearchHit struct {
	Chunk            ContextChunk
	DocumentTitle    string
	DocumentURI      string
	DocumentExternal string
	RRFScore         float64
	VectorScore      *float64
	FTSScore         *float64
}

// VectorLiteral formats an embedding vector into pgvector's literal syntax.
func VectorLiteral(vec []float64) (string, error) {
	if len(vec) == 0 {
		return "", fmt.Errorf("embedding vector must not be empty")
	}
	var b strings.Builder
	b.WriteByte('[')
	for i, v := range vec {
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return "", fmt.Errorf("embedding contains non-finite float at index %d", i)
		}
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, "%.8g", v)
	}
	b.WriteByte(']')
	return b.String(), nil
}

// RoundScore rounds a search score to 6 decimal places.
func RoundScore(v float64) float64 {
	return math.Round(v*1e6) / 1e6
}

// CloneMap returns a shallow copy of m (never nil).
func CloneMap(m map[string]any) map[string]any {
	out := make(map[string]any, len(m))
	maps.Copy(out, m)
	return out
}

// NonNilStrings returns a non-nil copy of s.
func NonNilStrings(s []string) []string {
	if len(s) == 0 {
		return []string{}
	}
	out := make([]string, len(s))
	copy(out, s)
	return out
}
