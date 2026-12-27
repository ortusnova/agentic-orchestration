package orgctx

import (
	"context"
	"log/slog"
	"sort"
	"strings"
)

// SearchOptions controls Reciprocal Rank Fusion hybrid search.
type SearchOptions struct {
	RRFK                int
	VectorWeight        float64
	FTSWeight           float64
	CandidateMultiplier int
	MinCandidates       int
}

func (o SearchOptions) withDefaults() SearchOptions {
	if o.RRFK <= 0 {
		o.RRFK = 60
	}
	if o.VectorWeight <= 0 {
		o.VectorWeight = 1.0
	}
	if o.FTSWeight <= 0 {
		o.FTSWeight = 1.0
	}
	if o.CandidateMultiplier <= 0 {
		o.CandidateMultiplier = 4
	}
	if o.MinCandidates <= 0 {
		o.MinCandidates = 40
	}
	return o
}

// HybridSearch executes dense vector + sparse FTS search under acl and merges
// candidates with Reciprocal Rank Fusion. If query embedding fails, it logs a
// warning and degrades gracefully to FTS-only.
func HybridSearch(
	ctx context.Context,
	store ContextStore,
	embedder Embedder,
	query string,
	acl CallerACL,
	sourceIDs []string,
	limit int,
	opts SearchOptions,
	logger *slog.Logger,
) ([]SearchHit, error) {
	q := strings.TrimSpace(query)
	if q == "" || limit <= 0 {
		return nil, nil
	}
	opts = opts.withDefaults()
	candLimit := max(limit*opts.CandidateMultiplier, opts.MinCandidates, limit)

	var vecResults []ScoredChunk
	if embedder != nil {
		embedCtx := ctx
		if strings.TrimSpace(CorrelationFromContext(ctx).TenantID) == "" && strings.TrimSpace(acl.TenantID) != "" {
			corr := CorrelationFromContext(ctx)
			corr.TenantID = acl.TenantID
			embedCtx = WithCorrelation(ctx, corr)
		}
		vecs, err := embedder.Embed(embedCtx, []string{q})
		if err != nil {
			if logger != nil {
				logger.Warn("query embedding failed; falling back to FTS-only search", slog.String("error", err.Error()))
			}
		} else if len(vecs) == 1 && len(vecs[0]) > 0 {
			vecResults, err = store.VectorSearch(ctx, vecs[0], acl, sourceIDs, candLimit)
			if err != nil {
				return nil, err
			}
		}
	}

	ftsResults, err := store.FTSSearch(ctx, q, acl, sourceIDs, candLimit)
	if err != nil {
		return nil, err
	}

	return FuseRRF(vecResults, ftsResults, limit, opts), nil
}

// FuseRRF combines ranked vector and FTS candidate lists with Reciprocal Rank Fusion.
func FuseRRF(vecResults, ftsResults []ScoredChunk, limit int, opts SearchOptions) []SearchHit {
	opts = opts.withDefaults()
	byID := make(map[string]*SearchHit, len(vecResults)+len(ftsResults))

	for idx, sc := range vecResults {
		rank := idx + 1
		score := opts.VectorWeight / float64(opts.RRFK+rank)
		vScore := sc.Score
		hit, exists := byID[sc.Chunk.ID]
		if !exists {
			hit = &SearchHit{
				Chunk:            sc.Chunk,
				DocumentTitle:    sc.DocumentTitle,
				DocumentURI:      sc.DocumentURI,
				DocumentExternal: sc.DocumentExternal,
			}
			byID[sc.Chunk.ID] = hit
		}
		hit.RRFScore += score
		hit.VectorScore = &vScore
	}

	for idx, sc := range ftsResults {
		rank := idx + 1
		score := opts.FTSWeight / float64(opts.RRFK+rank)
		fScore := sc.Score
		hit, exists := byID[sc.Chunk.ID]
		if !exists {
			hit = &SearchHit{
				Chunk:            sc.Chunk,
				DocumentTitle:    sc.DocumentTitle,
				DocumentURI:      sc.DocumentURI,
				DocumentExternal: sc.DocumentExternal,
			}
			byID[sc.Chunk.ID] = hit
		}
		hit.RRFScore += score
		hit.FTSScore = &fScore
	}

	hits := make([]SearchHit, 0, len(byID))
	for _, h := range byID {
		hits = append(hits, *h)
	}
	sort.Slice(hits, func(i, j int) bool {
		if hits[i].RRFScore != hits[j].RRFScore {
			return hits[i].RRFScore > hits[j].RRFScore
		}
		vi, vj := optFloat(hits[i].VectorScore), optFloat(hits[j].VectorScore)
		if vi != vj {
			return vi > vj
		}
		fi, fj := optFloat(hits[i].FTSScore), optFloat(hits[j].FTSScore)
		if fi != fj {
			return fi > fj
		}
		return hits[i].Chunk.ID < hits[j].Chunk.ID
	})
	if limit > 0 && len(hits) > limit {
		hits = hits[:limit]
	}
	return hits
}

func optFloat(p *float64) float64 {
	if p == nil {
		return -1e9
	}
	return *p
}
