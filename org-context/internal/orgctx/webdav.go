package orgctx

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/httpx"
	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

const (
	// DefaultWebDAVMaxDepth caps recursive PROPFIND directory traversal depth.
	DefaultWebDAVMaxDepth = 16
	// DefaultWebDAVMaxCollections caps total WebDAV collections visited in a single space crawl.
	DefaultWebDAVMaxCollections = 500
)

// WebDAVSpaceConfig configures one OpenCloud/WebDAV space for ACL-filtered indexing.
type WebDAVSpaceConfig struct {
	TenantID          string   `json:"tenant_id,omitempty"`
	SpaceID           string   `json:"space_id"`
	WebDAVURL         string   `json:"webdav_url"`
	OwnerPrincipal    string   `json:"owner_principal,omitempty"`
	AllowedGroups     []string `json:"allowed_groups,omitempty"`
	Name              string   `json:"name,omitempty"`
	Subpath           string   `json:"subpath,omitempty"`
	Namespace         string   `json:"namespace,omitempty"`
	IncludeGlobs      []string `json:"include_globs,omitempty"`
	ExcludeGlobs      []string `json:"exclude_globs,omitempty"`
	MaxFileBytes      int      `json:"max_file_bytes,omitempty"`
	MaxChunkChars     int      `json:"max_chunk_chars,omitempty"`
	ChunkOverlapChars int      `json:"chunk_overlap_chars,omitempty"`
	MaxChunkLines     int      `json:"max_chunk_lines,omitempty"`
	ChunkOverlapLines int      `json:"chunk_overlap_lines,omitempty"`
	TokenEnv          string   `json:"token_env,omitempty"`
	TokenFile         string   `json:"token_file,omitempty"`
	MaxDepth          int      `json:"max_depth,omitempty"`
	MaxCollections    int      `json:"max_collections,omitempty"`
}

// LoadWebDAVSpacesConfig parses a JSON array or {"spaces": [...]} / {"webdav_spaces": [...]}.
func LoadWebDAVSpacesConfig(cfgPath string) ([]WebDAVSpaceConfig, error) {
	// #nosec G304 -- explicitly configured WebDAV spaces JSON file
	raw, err := os.ReadFile(cfgPath)
	if err != nil {
		return nil, &IndexerConfigError{Message: fmt.Sprintf("read webdav config %s: %v", cfgPath, err)}
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, nil
	}
	var list []WebDAVSpaceConfig
	if trimmed[0] == '[' {
		if err := json.Unmarshal(trimmed, &list); err != nil {
			return nil, &IndexerConfigError{Message: fmt.Sprintf("parse webdav spaces array: %v", err)}
		}
	} else {
		var wrapper struct {
			Spaces       []WebDAVSpaceConfig `json:"spaces"`
			WebDAVSpaces []WebDAVSpaceConfig `json:"webdav_spaces"`
		}
		if err := json.Unmarshal(trimmed, &wrapper); err != nil {
			return nil, &IndexerConfigError{Message: fmt.Sprintf("parse webdav spaces object: %v", err)}
		}
		list = append(wrapper.Spaces, wrapper.WebDAVSpaces...)
	}
	for i := range list {
		if err := normalizeWebDAVSpace(&list[i]); err != nil {
			return nil, err
		}
	}
	return list, nil
}

func normalizeWebDAVSpace(sp *WebDAVSpaceConfig) error {
	tid, err := ValidateTenantID(sp.TenantID)
	if err != nil {
		return &IndexerConfigError{Message: fmt.Sprintf("space %q: %v", sp.SpaceID, err)}
	}
	sp.TenantID = tid
	id, err := ValidateSpaceID(sp.SpaceID)
	if err != nil {
		return &IndexerConfigError{Message: err.Error()}
	}
	sp.SpaceID = id
	sp.WebDAVURL = strings.TrimRight(strings.TrimSpace(sp.WebDAVURL), "/")
	u, err := url.Parse(sp.WebDAVURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return &IndexerConfigError{Message: fmt.Sprintf("space %q: invalid webdav_url %q", id, sp.WebDAVURL)}
	}
	if u.User != nil {
		return &IndexerConfigError{Message: fmt.Sprintf("space %q: webdav_url must not embed credentials", id)}
	}
	_, _, owner, groups, err := ValidateSpaceACL(SpacePrefix+id, id, sp.OwnerPrincipal, sp.AllowedGroups)
	if err != nil {
		return &IndexerConfigError{Message: fmt.Sprintf("space %q: %v", id, err)}
	}
	sp.OwnerPrincipal = owner
	sp.AllowedGroups = groups
	if strings.TrimSpace(sp.Name) == "" {
		sp.Name = id
	}
	ns, err := ValidateNamespace(defaultStr(sp.Namespace, "files"))
	if err != nil {
		return &IndexerConfigError{Message: fmt.Sprintf("space %q: %v", id, err)}
	}
	sp.Namespace = ns
	cleanSub, err := sanitizeWebDAVSubpath(sp.Subpath)
	if err != nil {
		return &IndexerConfigError{Message: fmt.Sprintf("space %q: %v", id, err)}
	}
	sp.Subpath = cleanSub
	if len(sp.IncludeGlobs) == 0 {
		sp.IncludeGlobs = slices.Clone(DefaultIncludeGlobs)
	}
	if len(sp.ExcludeGlobs) == 0 {
		sp.ExcludeGlobs = slices.Clone(DefaultExcludeGlobs)
	}
	if sp.MaxFileBytes <= 0 {
		sp.MaxFileBytes = DefaultMaxFileBytes
	}
	if sp.MaxChunkChars <= 0 {
		sp.MaxChunkChars = DefaultMaxChunkChars
	}
	if sp.ChunkOverlapChars < 0 {
		sp.ChunkOverlapChars = DefaultChunkOverlapChars
	}
	if sp.MaxChunkLines <= 0 {
		sp.MaxChunkLines = DefaultMaxChunkLines
	}
	if sp.ChunkOverlapLines < 0 {
		sp.ChunkOverlapLines = DefaultChunkOverlapLines
	}
	return nil
}

func sanitizeWebDAVSubpath(raw string) (string, error) {
	s := strings.TrimSpace(raw)
	if s == "" || s == "/" {
		return "", nil
	}
	if strings.Contains(s, "%") || strings.Contains(s, "\\") {
		return "", fmt.Errorf("subpath %q must not contain percent-encoding or backslashes", raw)
	}
	s = strings.Trim(s, "/")
	for seg := range strings.SplitSeq(s, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return "", fmt.Errorf("subpath %q contains invalid traversal segment", raw)
		}
	}
	return s, nil
}

// WebDAVSpaceIndexer indexes OpenCloud/WebDAV spaces with strict ACL sync,
// href confinement, ETag fast-skip, and SHA-256 chunk embedding reuse.
type WebDAVSpaceIndexer struct {
	store      ContextStore
	embedder   Embedder
	env        map[string]string
	redactor   *SecretRedactor
	httpClient *http.Client
	logger     *slog.Logger
}

// NewWebDAVSpaceIndexer creates a WebDAVSpaceIndexer.
func NewWebDAVSpaceIndexer(store ContextStore, embedder Embedder, env map[string]string, redactor *SecretRedactor, httpClient *http.Client, logger *slog.Logger) *WebDAVSpaceIndexer {
	if httpClient == nil {
		httpClient = httpx.NewOutboundClient(httpx.OutboundPolicy{
			Timeout:              30 * time.Second,
			AllowPrivateNetworks: true,
			AllowLoopback:        false,
			RedirectMode:         httpx.RedirectSameOrigin,
		})
	} else {
		cloned := *httpClient
		if cloned.CheckRedirect == nil {
			cloned.CheckRedirect = httpx.SameOriginCheckRedirect(httpx.DefaultMaxRedirects)
		}
		httpClient = &cloned
	}
	if redactor == nil {
		redactor = NewSecretRedactor()
	}
	return &WebDAVSpaceIndexer{
		store:      store,
		embedder:   embedder,
		env:        env,
		redactor:   redactor,
		httpClient: httpClient,
		logger:     logger,
	}
}

// IndexAll indexes all configured WebDAV spaces sequentially.
func (w *WebDAVSpaceIndexer) IndexAll(ctx context.Context, spaces []WebDAVSpaceConfig) ([]IndexReport, error) {
	reports := make([]IndexReport, 0, len(spaces))
	for _, sp := range spaces {
		rep, err := w.IndexSpace(ctx, sp)
		if err != nil {
			rep.SourceID = SpacePrefix + sp.SpaceID
			rep.Error = w.redactor.ScrubText(err.Error())
			reports = append(reports, rep)
			return reports, err
		}
		reports = append(reports, rep)
	}
	return reports, nil
}

type davEntry struct {
	relPath       string
	fullURL       string
	isCollection  bool
	etag          string
	contentLength int64
}

// IndexSpace indexes one WebDAV space and synchronizes its ACLs atomically.
func (w *WebDAVSpaceIndexer) IndexSpace(ctx context.Context, sp WebDAVSpaceConfig) (IndexReport, error) {
	if err := normalizeWebDAVSpace(&sp); err != nil {
		return IndexReport{SourceID: SpacePrefix + sp.SpaceID}, err
	}
	sourceID := SpacePrefix + sp.SpaceID
	rep := IndexReport{SourceID: sourceID}

	// Atomically sync existing ACLs up front so revoked principals/groups immediately lose access.
	if err := w.store.SyncSpaceACL(ctx, sp.TenantID, sp.SpaceID, sp.OwnerPrincipal, sp.AllowedGroups); err != nil {
		return rep, err
	}
	if err := w.store.UpsertSource(ctx, ContextSource{
		TenantID:       sp.TenantID,
		ID:             sourceID,
		Name:           sp.Name,
		SourceType:     "webdav",
		URI:            "files://" + sp.SpaceID,
		ACLScope:       sourceID,
		Namespace:      sp.Namespace,
		SpaceID:        sp.SpaceID,
		OwnerPrincipal: sp.OwnerPrincipal,
		AllowedGroups:  sp.AllowedGroups,
		Metadata: map[string]any{
			"subpath": sp.Subpath,
		},
	}); err != nil {
		return rep, err
	}

	token := w.resolveToken(sp)
	if !token.IsEmpty() {
		w.redactor.AddSecretValues(token)
	}

	rootURL := sp.WebDAVURL
	if sp.Subpath != "" {
		rootURL = rootURL + "/" + sp.Subpath
	}
	entries, err := w.walkWebDAV(ctx, rootURL, token, sp.MaxDepth, sp.MaxCollections)
	if err != nil {
		return rep, err
	}

	existingDocs, err := w.store.ListDocumentsForSource(ctx, sp.TenantID, sourceID)
	if err != nil {
		return rep, err
	}
	existingByID := make(map[string]ContextDocument, len(existingDocs))
	for _, d := range existingDocs {
		existingByID[d.ID] = d
	}

	embedAvailable := w.embedder != nil
	embedKey := "none"
	expectedDim := 0
	if embedAvailable {
		expectedDim = w.embedder.ExpectedDim()
		embedKey = fmt.Sprintf("%s:%d", w.embedder.ModelAlias(), expectedDim)
	}
	chunkCfgHash := computeChunkConfigHash(sp.MaxChunkChars, sp.ChunkOverlapChars, sp.MaxChunkLines, sp.ChunkOverlapLines, embedKey)

	seenDocIDs := make(map[string]struct{}, len(entries))
	reusableVecs := make(map[string][]float64)

	for _, entry := range entries {
		if entry.isCollection || !ShouldIncludePath(entry.relPath, sp.IncludeGlobs, sp.ExcludeGlobs) {
			continue
		}
		if entry.contentLength > int64(sp.MaxFileBytes) {
			continue
		}
		rep.FilesScanned++
		docID := sourceID + "::" + entry.relPath
		seenDocIDs[docID] = struct{}{}

		if prev, ok := existingByID[docID]; ok {
			prevETag, _ := prev.Metadata["etag"].(string)
			prevCfg, _ := prev.Metadata["chunk_config_hash"].(string)
			prevCount := intFromAny(prev.Metadata["chunk_count"])
			if entry.etag != "" && prevETag == entry.etag && prevCfg == chunkCfgHash && prevCount > 0 {
				rep.DocsSkipped++
				continue
			}
			w.collectReusableEmbeddings(ctx, sp.TenantID, docID, embedKey, expectedDim, reusableVecs)
		}

		raw, gerr := w.fetchFile(ctx, entry.fullURL, token, sp.MaxFileBytes)
		if gerr != nil || isBinaryContent(raw) {
			continue
		}
		text := string(raw)
		if strings.TrimSpace(text) == "" {
			delete(seenDocIDs, docID)
			continue
		}

		contentHash := sha256Hex(raw)
		if prev, ok := existingByID[docID]; ok {
			prevCfg, _ := prev.Metadata["chunk_config_hash"].(string)
			prevCount := intFromAny(prev.Metadata["chunk_count"])
			if prev.ContentHash == contentHash && prevCfg == chunkCfgHash && prevCount > 0 {
				rep.DocsSkipped++
				continue
			}
		}

		chunks := ChunkText(entry.relPath, text, sp.MaxChunkChars, sp.ChunkOverlapChars, sp.MaxChunkLines, sp.ChunkOverlapLines)
		if len(chunks) == 0 {
			delete(seenDocIDs, docID)
			continue
		}

		title := ExtractTitle(entry.relPath, text)
		docType := InferDocType(entry.relPath)
		docURI := "files://" + sp.SpaceID + "/" + entry.relPath

		var needTexts []string
		var needIdx []int
		docChunks := make([]ContextChunk, len(chunks))
		for i, ch := range chunks {
			cHash := sha256Hex([]byte(ch.Content))
			meta := map[string]any{
				"path":         entry.relPath,
				"heading":      ch.Heading,
				"start_line":   ch.StartLine,
				"end_line":     ch.EndLine,
				"doc_type":     docType,
				"chunk_sha256": cHash,
				"embed_key":    "none",
			}
			var emb []float64
			if embedAvailable {
				if cached, ok := reusableVecs[cHash]; ok {
					emb = cached
					meta["embed_key"] = embedKey
					rep.EmbeddingsReused++
				} else {
					needTexts = append(needTexts, ch.Content)
					needIdx = append(needIdx, i)
				}
			}
			docChunks[i] = ContextChunk{
				TenantID:       sp.TenantID,
				ID:             fmt.Sprintf("%s::chunk-%d", docID, i),
				DocumentID:     docID,
				SourceID:       sourceID,
				ChunkIndex:     i,
				Content:        ch.Content,
				TokenCount:     EstimateTokens(ch.Content),
				ACLScope:       sourceID,
				Namespace:      sp.Namespace,
				SpaceID:        sp.SpaceID,
				OwnerPrincipal: sp.OwnerPrincipal,
				AllowedGroups:  sp.AllowedGroups,
				Embedding:      emb,
				Metadata:       meta,
			}
		}

		effectiveEmbedKey := embedKey
		if embedAvailable && len(needTexts) > 0 {
			embedCtx := WithCorrelation(ctx, CorrelationAttrs{TenantID: sp.TenantID})
			vecs, eerr := w.embedder.Embed(embedCtx, needTexts)
			if eerr != nil {
				embedAvailable = false
				effectiveEmbedKey = "none"
			} else {
				rep.EmbeddingsCalled += len(vecs)
				for k, cIdx := range needIdx {
					docChunks[cIdx].Embedding = vecs[k]
					docChunks[cIdx].Metadata["embed_key"] = embedKey
					if h, _ := docChunks[cIdx].Metadata["chunk_sha256"].(string); h != "" {
						reusableVecs[h] = vecs[k]
					}
				}
			}
		}
		if !embedAvailable {
			effectiveEmbedKey = "none"
		}
		effCfgHash := computeChunkConfigHash(sp.MaxChunkChars, sp.ChunkOverlapChars, sp.MaxChunkLines, sp.ChunkOverlapLines, effectiveEmbedKey)

		doc := ContextDocument{
			TenantID:       sp.TenantID,
			ID:             docID,
			SourceID:       sourceID,
			ExternalID:     entry.relPath,
			Title:          title,
			URI:            docURI,
			ContentHash:    contentHash,
			ACLScope:       sourceID,
			Namespace:      sp.Namespace,
			SpaceID:        sp.SpaceID,
			OwnerPrincipal: sp.OwnerPrincipal,
			AllowedGroups:  sp.AllowedGroups,
			Metadata: map[string]any{
				"path":              entry.relPath,
				"doc_type":          docType,
				"etag":              entry.etag,
				"chunk_count":       len(docChunks),
				"chunk_config_hash": effCfgHash,
			},
		}
		if err := w.store.UpsertDocumentWithChunks(ctx, doc, docChunks); err != nil {
			return rep, err
		}
		rep.DocsIndexed++
		rep.ChunksWritten += len(docChunks)
	}

	for docID := range existingByID {
		if _, ok := seenDocIDs[docID]; !ok {
			if err := w.store.DeleteDocument(ctx, sp.TenantID, docID); err != nil {
				return rep, err
			}
			rep.DocsDeleted++
		}
	}
	return rep, nil
}

func (w *WebDAVSpaceIndexer) collectReusableEmbeddings(ctx context.Context, tenantID, docID, embedKey string, expectedDim int, cache map[string][]float64) {
	if embedKey == "none" {
		return
	}
	chunks, err := w.store.GetChunksForDocumentUnscoped(ctx, tenantID, docID)
	if err != nil {
		return
	}
	for _, ch := range chunks {
		if len(ch.Embedding) == 0 || (expectedDim > 0 && len(ch.Embedding) != expectedDim) {
			continue
		}
		if ek, _ := ch.Metadata["embed_key"].(string); ek != embedKey {
			continue
		}
		if h, _ := ch.Metadata["chunk_sha256"].(string); h != "" {
			cache[h] = ch.Embedding
		}
	}
}

func (w *WebDAVSpaceIndexer) resolveToken(sp WebDAVSpaceConfig) secret.Secret {
	if sp.TokenFile != "" {
		if tok, err := ReadTokenFromEnvOrFile("", sp.TokenFile); err == nil && !tok.IsEmpty() {
			return tok
		}
	}
	if sp.TokenEnv != "" {
		if tok := strings.TrimSpace(w.env[sp.TokenEnv]); tok != "" {
			return secret.New(tok)
		}
	}
	if tok := strings.TrimSpace(w.env["ORG_CONTEXT_WEBDAV_TOKEN"]); tok != "" {
		return secret.New(tok)
	}
	if f := strings.TrimSpace(w.env["ORG_CONTEXT_WEBDAV_TOKEN_FILE"]); f != "" {
		if tok, err := ReadTokenFromEnvOrFile("", f); err == nil && !tok.IsEmpty() {
			return tok
		}
	}
	return secret.Secret{}
}

const propfindBody = `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:">
  <d:prop>
    <d:resourcetype/>
    <d:getetag/>
    <d:getcontentlength/>
  </d:prop>
</d:propfind>`

type davMultistatus struct {
	Responses []davResponse `xml:"response"`
}

type davResponse struct {
	Href      string        `xml:"href"`
	Propstats []davPropstat `xml:"propstat"`
}

type davPropstat struct {
	Prop   davProp `xml:"prop"`
	Status string  `xml:"status"`
}

type davProp struct {
	ResourceType struct {
		Collection *struct{} `xml:"collection"`
	} `xml:"resourcetype"`
	ETag          string `xml:"getetag"`
	ContentLength int64  `xml:"getcontentlength"`
}

type davQueueItem struct {
	url   string
	depth int
}

func (w *WebDAVSpaceIndexer) walkWebDAV(ctx context.Context, rootURL string, token secret.Secret, maxDepth, maxCollections int) ([]davEntry, error) {
	if maxDepth <= 0 {
		maxDepth = DefaultWebDAVMaxDepth
	}
	if maxCollections <= 0 {
		maxCollections = DefaultWebDAVMaxCollections
	}
	baseURL, err := url.Parse(rootURL)
	if err != nil {
		return nil, &IndexerError{Message: "parse webdav root URL", Err: err}
	}
	rootPath := strings.TrimRight(baseURL.Path, "/")
	queue := []davQueueItem{{url: rootURL, depth: 0}}
	visited := map[string]struct{}{rootPath: {}}
	collectionsVisited := 1
	var files []davEntry

	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]

		req, err := http.NewRequestWithContext(ctx, "PROPFIND", cur.url, strings.NewReader(propfindBody))
		if err != nil {
			return nil, &IndexerError{Message: "build PROPFIND request", Err: err}
		}
		req.Header.Set("Depth", "1")
		req.Header.Set("Content-Type", "application/xml; charset=utf-8")
		if !token.IsEmpty() {
			req.Header.Set("Authorization", "Bearer "+token.Expose())
		}
		resp, err := w.httpClient.Do(req) // #nosec G704 -- operator-configured WebDAV endpoint
		if err != nil {
			return nil, &IndexerError{Message: "PROPFIND failed", Err: err}
		}
		raw, rerr := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
		_ = resp.Body.Close()
		if rerr != nil {
			return nil, &IndexerError{Message: "read PROPFIND response", Err: rerr}
		}
		if resp.StatusCode != http.StatusMultiStatus && resp.StatusCode != http.StatusOK {
			return nil, &IndexerError{Message: fmt.Sprintf("PROPFIND returned HTTP %d", resp.StatusCode)}
		}

		var ms davMultistatus
		if err := xml.Unmarshal(raw, &ms); err != nil {
			return nil, &IndexerError{Message: "parse PROPFIND XML", Err: err}
		}
		curParsed, _ := url.Parse(cur.url)
		curPath := strings.TrimRight(curParsed.Path, "/")

		for _, item := range ms.Responses {
			confined, rel, ok := confineWebDAVHref(baseURL, rootPath, item.Href)
			if !ok {
				continue
			}
			itemPath := strings.TrimRight(confined.Path, "/")
			if itemPath == curPath || rel == "" {
				continue
			}
			var isCol bool
			var etag string
			var size int64
			for _, ps := range item.Propstats {
				if ps.Prop.ResourceType.Collection != nil {
					isCol = true
				}
				if ps.Prop.ETag != "" {
					etag = strings.Trim(strings.TrimSpace(ps.Prop.ETag), `"`)
				}
				if ps.Prop.ContentLength > 0 {
					size = ps.Prop.ContentLength
				}
			}
			if isCol {
				if _, seen := visited[itemPath]; !seen {
					nextDepth := cur.depth + 1
					if nextDepth > maxDepth {
						return nil, &IndexerError{Message: fmt.Sprintf("webdav crawl exceeded maximum depth (%d)", maxDepth)}
					}
					collectionsVisited++
					if collectionsVisited > maxCollections {
						return nil, &IndexerError{Message: fmt.Sprintf("webdav crawl exceeded maximum collections (%d)", maxCollections)}
					}
					visited[itemPath] = struct{}{}
					queue = append(queue, davQueueItem{url: confined.String(), depth: nextDepth})
				}
				continue
			}
			files = append(files, davEntry{
				relPath:       rel,
				fullURL:       confined.String(),
				isCollection:  false,
				etag:          etag,
				contentLength: size,
			})
		}
	}
	return files, nil
}

func confineWebDAVHref(baseURL *url.URL, rootPath, rawHref string) (*url.URL, string, bool) {
	ref, err := url.Parse(strings.TrimSpace(rawHref))
	if err != nil {
		return nil, "", false
	}
	resolved := baseURL.ResolveReference(ref)
	if !strings.EqualFold(resolved.Scheme, baseURL.Scheme) || !strings.EqualFold(resolved.Host, baseURL.Host) {
		return nil, "", false
	}
	decoded, err := url.PathUnescape(resolved.Path)
	if err != nil {
		return nil, "", false
	}
	clean := path.Clean(decoded)
	rootClean := path.Clean(rootPath)
	if rootClean == "." || rootClean == "/" {
		rootClean = ""
	}
	if clean == rootClean {
		return resolved, "", true
	}
	if !strings.HasPrefix(clean, rootClean+"/") {
		return nil, "", false
	}
	rel := strings.TrimPrefix(clean, rootClean+"/")
	if rel == "" || strings.HasPrefix(rel, "..") || strings.Contains(rel, "/../") {
		return nil, "", false
	}
	return resolved, rel, true
}

func (w *WebDAVSpaceIndexer) fetchFile(ctx context.Context, fileURL string, token secret.Secret, maxBytes int) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fileURL, http.NoBody)
	if err != nil {
		return nil, err
	}
	if !token.IsEmpty() {
		req.Header.Set("Authorization", "Bearer "+token.Expose())
	}
	resp, err := w.httpClient.Do(req) // #nosec G704 -- confined to operator-configured WebDAV base URL
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("webdav GET returned HTTP %d", resp.StatusCode)
	}
	limited, err := io.ReadAll(io.LimitReader(resp.Body, int64(maxBytes)+1))
	if err != nil {
		return nil, err
	}
	if len(limited) > maxBytes {
		return nil, fmt.Errorf("file exceeds max_file_bytes %d", maxBytes)
	}
	return limited, nil
}
