package orgctx

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

const (
	DefaultWorkdir           = "/var/lib/org-context/repos"
	DefaultMaxFileBytes      = 524288
	DefaultMaxChunkChars     = 1800
	DefaultChunkOverlapChars = 200
	DefaultMaxChunkLines     = 80
	DefaultChunkOverlapLines = 12
)

// DefaultIncludeGlobs matches the default source files indexed by org-context.
var DefaultIncludeGlobs = []string{
	"*.md", "*.mdx", "*.markdown", "*.rst", "*.txt",
	"*.yaml", "*.yml", "*.json", "*.toml",
	"*.py", "*.go", "*.ts", "*.tsx", "*.js", "*.jsx",
	"*.sql", "*.sh", "*.bash", "*.hcl", "*.tf",
	"*.Dockerfile", "Dockerfile", "Makefile", "*.mk",
}

// DefaultExcludeGlobs matches generated files, tests, CRDs, lockfiles, archives,
// and binaries excluded by default (#376).
var DefaultExcludeGlobs = []string{
	".git/**", "**/node_modules/**", "**/.venv/**", "**/__pycache__/**",
	"**/dist/**", "**/build/**", "**/vendor/**", "**/tests/**",
	"**/__tests__/**", "**/archive/**",
	"*_test.go", "test_*.py", "*_test.py", "*.pb.go", "*_pb2.py", "*.generated.*",
	"crds.yaml", "gotk-components.yaml", "go.sum", "*.lock", "package-lock.json",
	"*.min.js", "*.min.css",
	"*.png", "*.jpg", "*.jpeg", "*.gif", "*.webp", "*.ico", "*.pdf", "*.wasm",
	"*.zip", "*.tar", "*.gz", "*.whl", "*.so", "*.dylib", "*.exe", "*.bin",
	"*.db", "*.sqlite", "*.sqlite3",
}

// IndexerConfigError represents an invalid source configuration.
type IndexerConfigError struct {
	Message string
}

func (e *IndexerConfigError) Error() string { return e.Message }

// IndexerError represents a runtime git or filesystem indexing error.
type IndexerError struct {
	Message string
	Err     error
}

func (e *IndexerError) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("%s: %v", e.Message, e.Err)
	}
	return e.Message
}

func (e *IndexerError) Unwrap() error { return e.Err }

// PathACLRule overrides acl_scope/namespace for files matching Pattern.
type PathACLRule struct {
	Pattern   string `json:"pattern"`
	ACLScope  string `json:"acl_scope"`
	Namespace string `json:"namespace,omitempty"`
}

// GitSourceConfig declares one Git repository source for indexing.
type GitSourceConfig struct {
	TenantID          string        `json:"tenant_id,omitempty"`
	ID                string        `json:"id"`
	RepoURL           string        `json:"repo_url"`
	Name              string        `json:"name,omitempty"`
	Branch            string        `json:"branch,omitempty"`
	SourceType        string        `json:"source_type,omitempty"`
	ACLScope          string        `json:"acl_scope,omitempty"`
	Namespace         string        `json:"namespace,omitempty"`
	IncludeGlobs      []string      `json:"include_globs,omitempty"`
	ExcludeGlobs      []string      `json:"exclude_globs,omitempty"`
	MaxFileBytes      int           `json:"max_file_bytes,omitempty"`
	MaxChunkChars     int           `json:"max_chunk_chars,omitempty"`
	ChunkOverlapChars int           `json:"chunk_overlap_chars,omitempty"`
	MaxChunkLines     int           `json:"max_chunk_lines,omitempty"`
	ChunkOverlapLines int           `json:"chunk_overlap_lines,omitempty"`
	TokenEnv          string        `json:"token_env,omitempty"`
	TokenFile         string        `json:"token_file,omitempty"`
	PathACLRules      []PathACLRule `json:"path_acl_rules,omitempty"`
	WebURLTemplate    string        `json:"web_url_template,omitempty"`
}

// IndexReport summarizes one indexing pass over a single source.
type IndexReport struct {
	SourceID         string `json:"source_id"`
	FilesScanned     int    `json:"files_scanned"`
	DocsIndexed      int    `json:"docs_indexed"`
	DocsSkipped      int    `json:"docs_skipped"`
	DocsDeleted      int    `json:"docs_deleted"`
	ChunksWritten    int    `json:"chunks_written"`
	EmbeddingsReused int    `json:"embeddings_reused"`
	EmbeddingsCalled int    `json:"embeddings_called"`
	Error            string `json:"error,omitempty"`
}

// LoadGitSourcesConfig parses a JSON array or {"sources": [...]} config file.
func LoadGitSourcesConfig(cfgPath string) ([]GitSourceConfig, error) {
	// #nosec G304 -- explicitly configured sources JSON file
	raw, err := os.ReadFile(cfgPath)
	if err != nil {
		return nil, &IndexerConfigError{Message: fmt.Sprintf("read sources config %s: %v", cfgPath, err)}
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, nil
	}
	var list []GitSourceConfig
	if trimmed[0] == '[' {
		if err := json.Unmarshal(trimmed, &list); err != nil {
			return nil, &IndexerConfigError{Message: fmt.Sprintf("parse sources config array: %v", err)}
		}
	} else {
		var wrapper struct {
			Sources []GitSourceConfig `json:"sources"`
		}
		if err := json.Unmarshal(trimmed, &wrapper); err != nil {
			return nil, &IndexerConfigError{Message: fmt.Sprintf("parse sources config object: %v", err)}
		}
		list = wrapper.Sources
	}
	for i := range list {
		if err := normalizeGitSource(&list[i]); err != nil {
			return nil, err
		}
	}
	return list, nil
}

// NormalizeGitSource validates and populates defaults on a GitSourceConfig.
func NormalizeGitSource(src *GitSourceConfig) error {
	return normalizeGitSource(src)
}

func normalizeGitSource(src *GitSourceConfig) error {
	tid, err := ValidateTenantID(src.TenantID)
	if err != nil {
		return &IndexerConfigError{Message: fmt.Sprintf("source %q: %v", src.ID, err)}
	}
	src.TenantID = tid
	src.ID = strings.TrimSpace(src.ID)
	if src.ID == "" || strings.Contains(src.ID, "..") || strings.ContainsAny(src.ID, "/\\") {
		return &IndexerConfigError{Message: fmt.Sprintf("invalid source id %q", src.ID)}
	}
	src.RepoURL = strings.TrimSpace(src.RepoURL)
	if src.RepoURL == "" {
		return &IndexerConfigError{Message: fmt.Sprintf("source %q missing repo_url", src.ID)}
	}
	if parsed, err := url.Parse(src.RepoURL); err == nil && parsed.User != nil {
		return &IndexerConfigError{Message: fmt.Sprintf("source %q repo_url must not contain embedded credentials", src.ID)}
	}
	if strings.TrimSpace(src.Name) == "" {
		src.Name = src.ID
	}
	if strings.TrimSpace(src.SourceType) == "" {
		src.SourceType = "git"
	}
	scope, err := ValidateACLScope(defaultStr(src.ACLScope, ScopePublic))
	if err != nil {
		return &IndexerConfigError{Message: fmt.Sprintf("source %q: %v", src.ID, err)}
	}
	src.ACLScope = scope
	ns, err := ValidateNamespace(defaultStr(src.Namespace, DefaultNamespace))
	if err != nil {
		return &IndexerConfigError{Message: fmt.Sprintf("source %q: %v", src.ID, err)}
	}
	src.Namespace = ns
	for i := range src.PathACLRules {
		rScope, rerr := ValidateACLScope(src.PathACLRules[i].ACLScope)
		if rerr != nil {
			return &IndexerConfigError{Message: fmt.Sprintf("source %q path_acl_rules[%d]: %v", src.ID, i, rerr)}
		}
		src.PathACLRules[i].ACLScope = rScope
		if strings.TrimSpace(src.PathACLRules[i].Namespace) != "" {
			rNS, nerr := ValidateNamespace(src.PathACLRules[i].Namespace)
			if nerr != nil {
				return &IndexerConfigError{Message: fmt.Sprintf("source %q path_acl_rules[%d]: %v", src.ID, i, nerr)}
			}
			src.PathACLRules[i].Namespace = rNS
		}
	}
	if len(src.IncludeGlobs) == 0 {
		src.IncludeGlobs = slices.Clone(DefaultIncludeGlobs)
	}
	if len(src.ExcludeGlobs) == 0 {
		src.ExcludeGlobs = slices.Clone(DefaultExcludeGlobs)
	}
	if src.MaxFileBytes <= 0 {
		src.MaxFileBytes = DefaultMaxFileBytes
	}
	if src.MaxChunkChars <= 0 {
		src.MaxChunkChars = DefaultMaxChunkChars
	}
	if src.ChunkOverlapChars < 0 {
		src.ChunkOverlapChars = DefaultChunkOverlapChars
	}
	if src.MaxChunkLines <= 0 {
		src.MaxChunkLines = DefaultMaxChunkLines
	}
	if src.ChunkOverlapLines < 0 {
		src.ChunkOverlapLines = DefaultChunkOverlapLines
	}
	return nil
}

// GitContextIndexer clones/fetches Git repos, chunks tracked text files, reuses
// SHA-256 cached embeddings, and persists documents/chunks into ContextStore.
type GitContextIndexer struct {
	store    ContextStore
	embedder Embedder
	workdir  string
	env      map[string]string
	redactor *SecretRedactor
	logger   *slog.Logger
}

// NewGitContextIndexer creates a GitContextIndexer.
func NewGitContextIndexer(store ContextStore, embedder Embedder, workdir string, env map[string]string, redactor *SecretRedactor, logger *slog.Logger) *GitContextIndexer {
	if strings.TrimSpace(workdir) == "" {
		workdir = DefaultWorkdir
	}
	if redactor == nil {
		redactor = NewSecretRedactor()
	}
	return &GitContextIndexer{
		store:    store,
		embedder: embedder,
		workdir:  workdir,
		env:      env,
		redactor: redactor,
		logger:   logger,
	}
}

// IndexAll indexes all configured Git sources in sequence.
func (idx *GitContextIndexer) IndexAll(ctx context.Context, sources []GitSourceConfig) ([]IndexReport, error) {
	reports := make([]IndexReport, 0, len(sources))
	for _, src := range sources {
		rep, err := idx.IndexSource(ctx, src)
		if err != nil {
			rep.SourceID = src.ID
			rep.Error = idx.redactor.ScrubText(err.Error())
			reports = append(reports, rep)
			return reports, err
		}
		reports = append(reports, rep)
	}
	return reports, nil
}

// IndexSource syncs and incrementally indexes one Git repository.
func (idx *GitContextIndexer) IndexSource(ctx context.Context, src GitSourceConfig) (IndexReport, error) {
	if err := normalizeGitSource(&src); err != nil {
		return IndexReport{SourceID: src.ID}, err
	}
	rep := IndexReport{SourceID: src.ID}

	repoDir := filepath.Join(idx.workdir, src.TenantID, src.ID)
	if err := os.MkdirAll(filepath.Dir(repoDir), 0o700); err != nil {
		return rep, &IndexerError{Message: "create tenant workdir", Err: err}
	}
	token := idx.resolveGitToken(src)
	if !token.IsEmpty() {
		idx.redactor.AddSecretValues(token)
	}

	commitSHA, err := idx.syncGitRepo(ctx, src, repoDir, token)
	if err != nil {
		return rep, err
	}

	if err := idx.store.UpsertSource(ctx, ContextSource{
		TenantID:   src.TenantID,
		ID:         src.ID,
		Name:       src.Name,
		SourceType: src.SourceType,
		URI:        src.RepoURL,
		ACLScope:   src.ACLScope,
		Namespace:  src.Namespace,
		Metadata: map[string]any{
			"branch": src.Branch,
			"commit": commitSHA,
		},
	}); err != nil {
		return rep, err
	}

	existingDocs, err := idx.store.ListDocumentsForSource(ctx, src.TenantID, src.ID)
	if err != nil {
		return rep, err
	}
	existingByID := make(map[string]ContextDocument, len(existingDocs))
	for _, d := range existingDocs {
		existingByID[d.ID] = d
	}

	files, err := idx.listTrackedFiles(ctx, repoDir)
	if err != nil {
		return rep, err
	}

	embedAvailable := idx.embedder != nil
	embedKey := "none"
	expectedDim := 0
	if embedAvailable {
		expectedDim = idx.embedder.ExpectedDim()
		embedKey = fmt.Sprintf("%s:%d", idx.embedder.ModelAlias(), expectedDim)
	}
	chunkCfgHash := computeChunkConfigHash(src.MaxChunkChars, src.ChunkOverlapChars, src.MaxChunkLines, src.ChunkOverlapLines, embedKey)

	seenDocIDs := make(map[string]struct{}, len(files))
	reusableVecs := make(map[string][]float64)

	// Pre-seed reusable embeddings from documents about to be deleted/renamed.
	trackedSet := make(map[string]struct{}, len(files))
	for _, rel := range files {
		if ShouldIncludePath(rel, src.IncludeGlobs, src.ExcludeGlobs) {
			trackedSet[src.ID+":"+rel] = struct{}{}
		}
	}
	for docID := range existingByID {
		if _, kept := trackedSet[docID]; !kept {
			idx.collectReusableEmbeddings(ctx, src.TenantID, docID, embedKey, expectedDim, reusableVecs)
		}
	}

	for _, relPath := range files {
		if !ShouldIncludePath(relPath, src.IncludeGlobs, src.ExcludeGlobs) {
			continue
		}
		rep.FilesScanned++
		fullPath := filepath.Join(repoDir, filepath.FromSlash(relPath))
		info, serr := os.Stat(fullPath)
		if serr != nil || info.IsDir() || info.Size() > int64(src.MaxFileBytes) {
			continue
		}
		// #nosec G304 -- path derived from git ls-files inside controlled repoDir
		raw, rerr := os.ReadFile(fullPath)
		if rerr != nil || isBinaryContent(raw) {
			continue
		}
		text := string(raw)
		if strings.TrimSpace(text) == "" {
			continue
		}

		docID := src.ID + ":" + relPath
		seenDocIDs[docID] = struct{}{}
		aclScope, ns := resolvePathACL(relPath, src.ACLScope, src.Namespace, src.PathACLRules)
		contentHash := sha256Hex(raw)

		if prev, ok := existingByID[docID]; ok {
			prevCfg, _ := prev.Metadata["chunk_config_hash"].(string)
			prevCount := intFromAny(prev.Metadata["chunk_count"])
			if prev.ContentHash == contentHash && prev.ACLScope == aclScope && prev.Namespace == ns && prevCfg == chunkCfgHash && prevCount > 0 {
				rep.DocsSkipped++
				continue
			}
			idx.collectReusableEmbeddings(ctx, src.TenantID, docID, embedKey, expectedDim, reusableVecs)
		}

		chunks := ChunkText(relPath, text, src.MaxChunkChars, src.ChunkOverlapChars, src.MaxChunkLines, src.ChunkOverlapLines)
		if len(chunks) == 0 {
			delete(seenDocIDs, docID)
			continue
		}

		title := ExtractTitle(relPath, text)
		docType := InferDocType(relPath)
		docURI := buildDocURI(src, relPath, commitSHA)

		var (
			needTexts []string
			needIdx   []int
		)
		docChunks := make([]ContextChunk, len(chunks))
		for i, ch := range chunks {
			cHash := sha256Hex([]byte(ch.Content))
			meta := map[string]any{
				"path":         relPath,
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
				TenantID:   src.TenantID,
				ID:         fmt.Sprintf("%s::chunk-%d", docID, i),
				DocumentID: docID,
				SourceID:   src.ID,
				ChunkIndex: i,
				Content:    ch.Content,
				TokenCount: EstimateTokens(ch.Content),
				ACLScope:   aclScope,
				Namespace:  ns,
				Embedding:  emb,
				Metadata:   meta,
			}
		}

		effectiveEmbedKey := embedKey
		if embedAvailable && len(needTexts) > 0 {
			embedCtx := WithCorrelation(ctx, CorrelationAttrs{TenantID: src.TenantID})
			vecs, eerr := idx.embedder.Embed(embedCtx, needTexts)
			if eerr != nil {
				embedAvailable = false
				effectiveEmbedKey = "none"
				if idx.logger != nil {
					idx.logger.Warn("embedding pass degraded to FTS-only", slog.String("source_id", src.ID), slog.String("error", idx.redactor.ScrubText(eerr.Error())))
				}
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
		effCfgHash := computeChunkConfigHash(src.MaxChunkChars, src.ChunkOverlapChars, src.MaxChunkLines, src.ChunkOverlapLines, effectiveEmbedKey)

		doc := ContextDocument{
			TenantID:    src.TenantID,
			ID:          docID,
			SourceID:    src.ID,
			ExternalID:  relPath,
			Title:       title,
			URI:         docURI,
			ContentHash: contentHash,
			ACLScope:    aclScope,
			Namespace:   ns,
			Metadata: map[string]any{
				"path":              relPath,
				"doc_type":          docType,
				"commit":            commitSHA,
				"chunk_count":       len(docChunks),
				"chunk_config_hash": effCfgHash,
			},
		}
		if err := idx.store.UpsertDocumentWithChunks(ctx, doc, docChunks); err != nil {
			return rep, err
		}
		rep.DocsIndexed++
		rep.ChunksWritten += len(docChunks)
	}

	for docID := range existingByID {
		if _, ok := seenDocIDs[docID]; !ok {
			if err := idx.store.DeleteDocument(ctx, src.TenantID, docID); err != nil {
				return rep, err
			}
			rep.DocsDeleted++
		}
	}

	return rep, nil
}

func (idx *GitContextIndexer) collectReusableEmbeddings(ctx context.Context, tenantID, docID, embedKey string, expectedDim int, cache map[string][]float64) {
	if embedKey == "none" {
		return
	}
	chunks, err := idx.store.GetChunksForDocumentUnscoped(ctx, tenantID, docID)
	if err != nil {
		return
	}
	for _, ch := range chunks {
		if len(ch.Embedding) == 0 {
			continue
		}
		if expectedDim > 0 && len(ch.Embedding) != expectedDim {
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

func (idx *GitContextIndexer) resolveGitToken(src GitSourceConfig) secret.Secret {
	if src.TokenFile != "" {
		if tok, err := ReadTokenFromEnvOrFile("", src.TokenFile); err == nil && !tok.IsEmpty() {
			return tok
		}
	}
	if src.TokenEnv != "" {
		if tok := strings.TrimSpace(idx.env[src.TokenEnv]); tok != "" {
			return secret.New(tok)
		}
	}
	for _, key := range []string{"ORG_CONTEXT_FORGEJO_TOKEN", "ORG_CONTEXT_GIT_TOKEN"} {
		if tok := strings.TrimSpace(idx.env[key]); tok != "" {
			return secret.New(tok)
		}
		if f := strings.TrimSpace(idx.env[key+"_FILE"]); f != "" {
			if tok, err := ReadTokenFromEnvOrFile("", f); err == nil && !tok.IsEmpty() {
				return tok
			}
		}
	}
	return secret.Secret{}
}

func (idx *GitContextIndexer) gitEnv(repoURL string, token secret.Secret) []string {
	env := append([]string{}, os.Environ()...)
	env = append(env, "GIT_TERMINAL_PROMPT=0", "LC_ALL=C")
	count := 1
	env = append(env, "GIT_CONFIG_KEY_0=safe.directory", "GIT_CONFIG_VALUE_0=*")
	if !token.IsEmpty() {
		if u, err := url.Parse(repoURL); err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Host != "" {
			origin := u.Scheme + "://" + u.Host
			env = append(env,
				"ORG_CONTEXT_GIT_ASKPASS_TOKEN="+token.Expose(),
				fmt.Sprintf("GIT_CONFIG_KEY_%d=credential.%s.helper", count, origin),
				fmt.Sprintf(`GIT_CONFIG_VALUE_%d=!f() { echo username=x-access-token; echo "password=$ORG_CONTEXT_GIT_ASKPASS_TOKEN"; }; f`, count),
			)
			count++
		}
	}
	env = append(env, fmt.Sprintf("GIT_CONFIG_COUNT=%d", count))
	return env
}

func (idx *GitContextIndexer) runGit(ctx context.Context, dir, repoURL string, token secret.Secret, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, "git", args...) // #nosec G204 -- controlled git binary and validated args
	if dir != "" {
		cmd.Dir = dir
	}
	cmd.Env = idx.gitEnv(repoURL, token)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		msg := idx.redactor.ScrubText(strings.TrimSpace(stderr.String()))
		return nil, &IndexerError{Message: fmt.Sprintf("git %s failed: %s", strings.Join(args, " "), msg), Err: err}
	}
	return stdout.Bytes(), nil
}

func (idx *GitContextIndexer) syncGitRepo(ctx context.Context, src GitSourceConfig, repoDir string, token secret.Secret) (string, error) {
	if _, err := os.Stat(filepath.Join(repoDir, ".git")); os.IsNotExist(err) {
		_ = os.RemoveAll(repoDir)
		cloneArgs := []string{"clone", "--no-tags", "--depth", "1"}
		if src.Branch != "" {
			cloneArgs = append(cloneArgs, "--branch", src.Branch, "--single-branch")
		}
		cloneArgs = append(cloneArgs, src.RepoURL, repoDir)
		if _, err := idx.runGit(ctx, "", src.RepoURL, token, cloneArgs...); err != nil {
			return "", err
		}
	} else {
		if _, err := idx.runGit(ctx, repoDir, src.RepoURL, token, "remote", "set-url", "origin", src.RepoURL); err != nil {
			return "", err
		}
		if _, err := idx.runGit(ctx, repoDir, src.RepoURL, token, "fetch", "--prune", "--no-tags", "--depth", "1", "origin"); err != nil {
			return "", err
		}
		target := "origin/HEAD"
		if src.Branch != "" {
			target = "origin/" + src.Branch
		}
		if _, err := idx.runGit(ctx, repoDir, src.RepoURL, token, "checkout", "--force", target); err != nil {
			if src.Branch == "" {
				// Fallback to origin/main or origin/master if origin/HEAD is unset.
				if _, err2 := idx.runGit(ctx, repoDir, src.RepoURL, token, "checkout", "--force", "origin/main"); err2 != nil {
					if _, err3 := idx.runGit(ctx, repoDir, src.RepoURL, token, "checkout", "--force", "origin/master"); err3 != nil {
						return "", err
					}
				}
			} else {
				return "", err
			}
		}
		_, _ = idx.runGit(ctx, repoDir, src.RepoURL, token, "clean", "-fd")
	}
	shaBytes, err := idx.runGit(ctx, repoDir, src.RepoURL, token, "rev-parse", "HEAD")
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(shaBytes)), nil
}

func (idx *GitContextIndexer) listTrackedFiles(ctx context.Context, repoDir string) ([]string, error) {
	out, err := idx.runGit(ctx, repoDir, "", secret.Secret{}, "ls-files", "-s", "-z")
	if err != nil {
		return nil, err
	}
	var files []string
	for entry := range bytes.SplitSeq(out, []byte{0}) {
		if len(entry) == 0 {
			continue
		}
		meta, rel, ok := bytes.Cut(entry, []byte{'\t'})
		if !ok || len(rel) == 0 {
			continue
		}
		fields := strings.Fields(string(meta))
		if len(fields) == 0 {
			continue
		}
		mode := fields[0]
		if mode != "100644" && mode != "100755" {
			continue
		}
		relStr := path.Clean(strings.ReplaceAll(string(rel), "\\", "/"))
		if relStr == "." || strings.HasPrefix(relStr, "../") {
			continue
		}
		files = append(files, relStr)
	}
	slices.Sort(files)
	return files, nil
}

// TextChunk holds one chunk produced by ChunkText.
type TextChunk struct {
	Content   string
	Heading   string
	StartLine int
	EndLine   int
}

var reMDHeading = regexp.MustCompile(`^(#{1,6})\s+(.+?)\s*#*$`)

// ChunkText splits Markdown (fence/heading-aware) or plain/code files into
// bounded overlapping chunks.
func ChunkText(relPath, text string, maxChars, overlapChars, maxLines, overlapLines int) []TextChunk {
	if maxChars <= 0 {
		maxChars = DefaultMaxChunkChars
	}
	if maxLines <= 0 {
		maxLines = DefaultMaxChunkLines
	}
	ext := strings.ToLower(path.Ext(relPath))
	if ext == ".md" || ext == ".mdx" || ext == ".markdown" {
		return chunkMarkdown(text, maxChars, overlapChars, maxLines, overlapLines)
	}
	return windowLines(strings.Split(text, "\n"), 1, "", maxChars, overlapChars, maxLines, overlapLines)
}

func chunkMarkdown(text string, maxChars, overlapChars, maxLines, overlapLines int) []TextChunk {
	lines := strings.Split(text, "\n")
	type mdSection struct {
		heading   string
		startLine int
		lines     []string
	}
	var sections []mdSection
	var stack [6]string
	currentHeading := ""
	currentStart := 1
	var currentLines []string
	inFence := false

	flush := func() {
		if len(currentLines) == 0 {
			return
		}
		sections = append(sections, mdSection{
			heading:   currentHeading,
			startLine: currentStart,
			lines:     currentLines,
		})
		currentLines = nil
	}

	for i, line := range lines {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "```") || strings.HasPrefix(trimmed, "~~~") {
			inFence = !inFence
		}
		if !inFence {
			if m := reMDHeading.FindStringSubmatch(trimmed); m != nil {
				flush()
				lvl := len(m[1])
				stack[lvl-1] = strings.TrimSpace(m[2])
				for k := lvl; k < 6; k++ {
					stack[k] = ""
				}
				var parts []string
				for k := range 6 {
					if stack[k] != "" {
						parts = append(parts, stack[k])
					}
				}
				currentHeading = strings.Join(parts, " > ")
				currentStart = i + 1
				currentLines = append(currentLines, line)
				continue
			}
		}
		if len(currentLines) == 0 {
			currentStart = i + 1
		}
		currentLines = append(currentLines, line)
	}
	flush()

	var chunks []TextChunk
	for _, sec := range sections {
		sub := windowLines(sec.lines, sec.startLine, sec.heading, maxChars, overlapChars, maxLines, overlapLines)
		for _, ch := range sub {
			content := ch.Content
			if sec.heading != "" && !strings.HasPrefix(strings.TrimSpace(content), "#") {
				content = "[" + sec.heading + "]\n" + content
			}
			ch.Content = content
			chunks = append(chunks, ch)
		}
	}
	return chunks
}

func windowLines(lines []string, baseLine int, heading string, maxChars, overlapChars, maxLines, overlapLines int) []TextChunk {
	var out []TextChunk
	n := len(lines)
	i := 0
	for i < n {
		var buf []string
		charCount := 0
		start := i
		for i < n && len(buf) < maxLines {
			line := lines[i]
			if len(line) > maxChars && len(buf) == 0 {
				// Split an overly long single line.
				for pos := 0; pos < len(line); {
					end := min(pos+maxChars, len(line))
					seg := strings.TrimSpace(line[pos:end])
					if seg != "" {
						out = append(out, TextChunk{
							Content:   seg,
							Heading:   heading,
							StartLine: baseLine + i,
							EndLine:   baseLine + i,
						})
					}
					if end >= len(line) {
						break
					}
					step := max(maxChars-overlapChars, 1)
					pos += step
				}
				i++
				start = i
				continue
			}
			added := len(line) + 1
			if len(buf) > 0 && charCount+added > maxChars {
				break
			}
			buf = append(buf, line)
			charCount += added
			i++
		}
		if len(buf) == 0 {
			continue
		}
		body := strings.TrimSpace(strings.Join(buf, "\n"))
		if body != "" {
			out = append(out, TextChunk{
				Content:   body,
				Heading:   heading,
				StartLine: baseLine + start,
				EndLine:   baseLine + i - 1,
			})
		}
		if i >= n {
			break
		}
		if overlapLines > 0 && i-start > overlapLines {
			i -= overlapLines
		}
	}
	return out
}

// ExtractTitle derives a document title from YAML frontmatter, first Markdown
// heading, or filename.
func ExtractTitle(relPath, text string) string {
	lines := strings.Split(text, "\n")
	limit := min(len(lines), 80)
	if limit > 2 && strings.TrimSpace(lines[0]) == "---" {
		for i := 1; i < limit; i++ {
			t := strings.TrimSpace(lines[i])
			if t == "---" {
				break
			}
			if after, ok := strings.CutPrefix(strings.ToLower(t), "title:"); ok {
				raw := strings.TrimSpace(t[len("title:"):])
				_ = after
				raw = strings.Trim(raw, `"'`)
				if raw != "" {
					return raw
				}
			}
		}
	}
	firstHeading := ""
	for i := range limit {
		if m := reMDHeading.FindStringSubmatch(strings.TrimSpace(lines[i])); m != nil {
			h := strings.TrimSpace(m[2])
			if len(m[1]) == 1 && h != "" {
				return h
			}
			if firstHeading == "" && h != "" {
				firstHeading = h
			}
		}
	}
	if firstHeading != "" {
		return firstHeading
	}
	return path.Base(relPath)
}

// InferDocType classifies a relative path into adr, runbook, spec, docs, or code.
func InferDocType(relPath string) string {
	low := strings.ToLower(relPath)
	switch {
	case strings.Contains(low, "adr") || strings.Contains(low, "decisions/"):
		return "adr"
	case strings.Contains(low, "runbook"):
		return "runbook"
	case strings.Contains(low, "spec") || strings.Contains(low, "proposal") || strings.Contains(low, "design"):
		return "spec"
	case strings.HasSuffix(low, ".md") || strings.HasSuffix(low, ".mdx") || strings.HasSuffix(low, ".rst") || strings.HasSuffix(low, ".txt"):
		return "docs"
	default:
		return "code"
	}
}

// EstimateTokens estimates token count matching Python's max(words, ceil(len/4)).
func EstimateTokens(text string) int {
	words := len(strings.Fields(text))
	chars := (len(text) + 3) / 4
	return max(words, chars)
}

// ShouldIncludePath evaluates include and exclude globs against a slash-separated path.
func ShouldIncludePath(relPath string, includeGlobs, excludeGlobs []string) bool {
	norm := path.Clean(strings.ReplaceAll(relPath, "\\", "/"))
	for _, pat := range excludeGlobs {
		if MatchGlob(pat, norm) {
			return false
		}
	}
	if len(includeGlobs) == 0 {
		return true
	}
	for _, pat := range includeGlobs {
		if MatchGlob(pat, norm) {
			return true
		}
	}
	return false
}

// MatchGlob matches POSIX-style globs case-insensitively including `**`
// directory wildcards and basename matching when pat contains no `/`.
// Segment matching uses O(P*N) dynamic programming to prevent exponential
// backtracking on patterns containing multiple `**` wildcards.
func MatchGlob(pattern, relPath string) bool {
	pat := strings.ToLower(strings.ReplaceAll(strings.TrimSpace(pattern), "\\", "/"))
	if pat == "" {
		return false
	}
	normPath := strings.ToLower(strings.ReplaceAll(strings.TrimSpace(relPath), "\\", "/"))
	if !strings.Contains(pat, "/") {
		ok, _ := path.Match(pat, path.Base(normPath))
		return ok
	}
	return matchSegmentsDP(strings.Split(pat, "/"), strings.Split(normPath, "/"))
}

func matchSegmentsDP(patSegs, pathSegs []string) bool {
	n := len(pathSegs)
	prev := make([]bool, n+1)
	curr := make([]bool, n+1)
	prev[0] = true

	for _, ps := range patSegs {
		clear(curr)
		if ps == "**" {
			curr[0] = prev[0]
			for j := 1; j <= n; j++ {
				curr[j] = prev[j] || curr[j-1]
			}
		} else {
			for j := 1; j <= n; j++ {
				if prev[j-1] {
					ok, _ := path.Match(ps, pathSegs[j-1])
					curr[j] = ok
				}
			}
		}
		prev, curr = curr, prev
	}
	return prev[n]
}

func resolvePathACL(relPath, defaultScope, defaultNS string, rules []PathACLRule) (string, string) {
	scope := defaultScope
	ns := defaultNS
	for _, r := range rules {
		if MatchGlob(r.Pattern, relPath) {
			scope = r.ACLScope
			if r.Namespace != "" {
				ns = r.Namespace
			}
		}
	}
	return scope, ns
}

func buildDocURI(src GitSourceConfig, relPath, commitSHA string) string {
	if strings.TrimSpace(src.WebURLTemplate) != "" {
		r := strings.NewReplacer("{path}", relPath, "{branch}", defaultStr(src.Branch, "main"), "{commit}", commitSHA)
		return r.Replace(src.WebURLTemplate)
	}
	return strings.TrimRight(src.RepoURL, "/") + "#" + relPath
}

func isBinaryContent(raw []byte) bool {
	sample := raw
	if len(sample) > 8192 {
		sample = sample[:8192]
	}
	if bytes.IndexByte(sample, 0) >= 0 {
		return true
	}
	return !utf8.Valid(raw)
}

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func computeChunkConfigHash(maxChars, overlapChars, maxLines, overlapLines int, embedKey string) string {
	raw := fmt.Sprintf("v1:%d:%d:%d:%d:%s", maxChars, overlapChars, maxLines, overlapLines, embedKey)
	return sha256Hex([]byte(raw))
}

func intFromAny(v any) int {
	switch n := v.(type) {
	case int:
		return n
	case int64:
		return int(n)
	case float64:
		return int(n)
	default:
		return 0
	}
}
