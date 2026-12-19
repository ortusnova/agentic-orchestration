"""Incremental Git repository chunker and SHA-deduplicated indexer for org-context."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import subprocess
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from typing import Any
from urllib.parse import urlparse

from .acl import (
    DEFAULT_NAMESPACE,
    SCOPE_PUBLIC,
    CallerACL,
    validate_acl_scope,
    validate_namespace,
)
from .embeddings import Embedder, EmbeddingError
from .models import ChunkInput, ContextDocument, ContextSource
from .redact import Redactor, collect_env_secrets, sanitize_url
from .store import ContextStore

logger = logging.getLogger(__name__)

ENV_SOURCES_CONFIG = "ORG_CONTEXT_SOURCES_CONFIG"
ENV_WORKDIR = "ORG_CONTEXT_WORKDIR"
ENV_FORGEJO_TOKEN = "ORG_CONTEXT_FORGEJO_TOKEN"
ENV_FORGEJO_TOKEN_FILE = "ORG_CONTEXT_FORGEJO_TOKEN_FILE"
ENV_GIT_TOKEN = "ORG_CONTEXT_GIT_TOKEN"
ENV_GIT_TOKEN_FILE = "ORG_CONTEXT_GIT_TOKEN_FILE"

DEFAULT_WORKDIR = Path("/var/lib/org-context/repos")
DEFAULT_MAX_FILE_BYTES = 512 * 1024
DEFAULT_MAX_CHUNK_CHARS = 1800
DEFAULT_CHUNK_OVERLAP_CHARS = 200
DEFAULT_MAX_CHUNK_LINES = 80
DEFAULT_CHUNK_OVERLAP_LINES = 12

DEFAULT_INCLUDE_GLOBS: tuple[str, ...] = (
    "*.md",
    "*.mdx",
    "*.markdown",
    "*.rst",
    "*.txt",
    "*.yaml",
    "*.yml",
    "*.json",
    "*.toml",
    "*.py",
    "*.go",
    "*.ts",
    "*.tsx",
    "*.js",
    "*.jsx",
    "*.sql",
    "*.sh",
    "*.bash",
    "*.hcl",
    "*.tf",
    "*.Dockerfile",
    "Dockerfile",
    "Makefile",
    "*.mk",
)

DEFAULT_EXCLUDE_GLOBS: tuple[str, ...] = (
    ".git/**",
    "**/node_modules/**",
    "**/.venv/**",
    "**/__pycache__/**",
    "**/dist/**",
    "**/build/**",
    "**/vendor/**",
    "**/tests/**",
    "**/__tests__/**",
    "**/archive/**",
    "*_test.go",
    "test_*.py",
    "*_test.py",
    "*.pb.go",
    "*_pb2.py",
    "*.generated.*",
    "crds.yaml",
    "gotk-components.yaml",
    "go.sum",
    "*.lock",
    "package-lock.json",
    "*.min.js",
    "*.min.css",
    "*.png",
    "*.jpg",
    "*.jpeg",
    "*.gif",
    "*.webp",
    "*.ico",
    "*.pdf",
    "*.wasm",
    "*.zip",
    "*.tar",
    "*.gz",
    "*.whl",
    "*.so",
    "*.dylib",
    "*.exe",
    "*.bin",
    "*.db",
    "*.sqlite",
    "*.sqlite3",
)

_SOURCE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_TOKEN_WORD_RE = re.compile(r"[A-Za-z0-9_]+")
_HEADING_RE = re.compile(r"^(#{1,6})\s+(.+?)\s*#*\s*$")
_FENCE_RE = re.compile(r"^\s*(`{3,}|~{3,})")
_FRONTMATTER_TITLE_RE = re.compile(r"^title\s*:\s*(.+?)\s*$", re.IGNORECASE)
_MARKDOWN_EXTS: frozenset[str] = frozenset({".md", ".mdx", ".markdown"})


class IndexerError(RuntimeError):
    """Raised when Git synchronization or indexing fails."""


class IndexerConfigError(ValueError):
    """Raised when source configuration is invalid or unsafe."""


def validate_source_id(source_id: str) -> str:
    """Validate a Git source identifier to prevent path traversal."""
    if not isinstance(source_id, str):
        raise IndexerConfigError("source_id must be a string")
    cleaned = source_id.strip()
    if not cleaned or ".." in cleaned or not _SOURCE_ID_RE.fullmatch(cleaned):
        raise IndexerConfigError(
            f"Invalid source_id {source_id!r}: must match {_SOURCE_ID_RE.pattern!r} without '..'"
        )
    return cleaned


def _reject_embedded_url_credentials(raw_url: str) -> str:
    cleaned = raw_url.strip()
    if not cleaned:
        raise IndexerConfigError("repo_url must not be empty")
    parsed = urlparse(cleaned)
    if parsed.scheme in ("http", "https", "git", "ssh") and (
        parsed.username is not None or parsed.password is not None
    ):
        raise IndexerConfigError(
            "repo_url must not embed credentials; configure token_env or token_file instead"
        )
    return cleaned


@dataclass(frozen=True)
class PathACLRule:
    """Optional path-glob ACL/namespace override within a repository."""

    pattern: str
    acl_scope: str
    namespace: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.pattern, str) or not self.pattern.strip():
            raise IndexerConfigError("PathACLRule.pattern must be a non-empty string")
        object.__setattr__(self, "pattern", self.pattern.strip())
        object.__setattr__(self, "acl_scope", validate_acl_scope(self.acl_scope))
        if self.namespace is not None:
            object.__setattr__(self, "namespace", validate_namespace(self.namespace))


@dataclass(frozen=True)
class GitSourceConfig:
    """Declarative configuration for a Git repository indexed into org-context."""

    id: str
    repo_url: str
    name: str = ""
    branch: str = ""
    source_type: str = "git"
    acl_scope: str = SCOPE_PUBLIC
    namespace: str = DEFAULT_NAMESPACE
    include_globs: tuple[str, ...] = DEFAULT_INCLUDE_GLOBS
    exclude_globs: tuple[str, ...] = DEFAULT_EXCLUDE_GLOBS
    max_file_bytes: int = DEFAULT_MAX_FILE_BYTES
    max_chunk_chars: int = DEFAULT_MAX_CHUNK_CHARS
    chunk_overlap_chars: int = DEFAULT_CHUNK_OVERLAP_CHARS
    max_chunk_lines: int = DEFAULT_MAX_CHUNK_LINES
    chunk_overlap_lines: int = DEFAULT_CHUNK_OVERLAP_LINES
    token_env: str | None = None
    token_file: str | None = None
    path_acl_rules: tuple[PathACLRule, ...] = ()
    web_url_template: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "id", validate_source_id(self.id))
        object.__setattr__(self, "repo_url", _reject_embedded_url_credentials(self.repo_url))
        object.__setattr__(self, "name", (self.name or self.id).strip())
        object.__setattr__(self, "branch", self.branch.strip())
        if not isinstance(self.source_type, str) or not self.source_type.strip():
            raise IndexerConfigError("source_type must be non-empty")
        object.__setattr__(self, "source_type", self.source_type.strip())
        object.__setattr__(self, "acl_scope", validate_acl_scope(self.acl_scope))
        object.__setattr__(self, "namespace", validate_namespace(self.namespace))

        if self.max_file_bytes < 1:
            raise IndexerConfigError("max_file_bytes must be >= 1")
        if self.max_chunk_chars < 64:
            raise IndexerConfigError("max_chunk_chars must be >= 64")
        if self.chunk_overlap_chars < 0 or self.chunk_overlap_chars >= self.max_chunk_chars:
            raise IndexerConfigError(
                "chunk_overlap_chars must be >= 0 and < max_chunk_chars"
            )
        if self.max_chunk_lines < 1:
            raise IndexerConfigError("max_chunk_lines must be >= 1")
        if self.chunk_overlap_lines < 0 or self.chunk_overlap_lines >= self.max_chunk_lines:
            raise IndexerConfigError(
                "chunk_overlap_lines must be >= 0 and < max_chunk_lines"
            )
        if self.web_url_template is not None:
            _reject_embedded_url_credentials(self.web_url_template)

    @property
    def sanitized_uri(self) -> str:
        """Return a credential-free URI representation for storage and API responses."""
        return sanitize_url(self.repo_url)

    def admin_acl(self) -> CallerACL:
        """Return the exact ACL covering all scopes/namespaces this source can write/prune."""
        scopes = {self.acl_scope, *(rule.acl_scope for rule in self.path_acl_rules)}
        namespaces = {self.namespace}
        for rule in self.path_acl_rules:
            if rule.namespace is not None:
                namespaces.add(rule.namespace)
        return CallerACL.from_scopes(scopes, namespaces=namespaces)

    def resolve_path_acl(self, rel_path: str) -> tuple[str, str]:
        """Resolve effective ``(acl_scope, namespace)`` for ``rel_path``."""
        for rule in self.path_acl_rules:
            if glob_matches(rel_path, rule.pattern):
                return (rule.acl_scope, rule.namespace or self.namespace)
        return (self.acl_scope, self.namespace)

    def chunk_config_hash(self, *, embed_key: str) -> str:
        """Stable fingerprint of chunking and embedding parameters."""
        payload = json.dumps(
            {
                "max_chunk_chars": self.max_chunk_chars,
                "chunk_overlap_chars": self.chunk_overlap_chars,
                "max_chunk_lines": self.max_chunk_lines,
                "chunk_overlap_lines": self.chunk_overlap_lines,
                "embed_key": embed_key,
            },
            sort_keys=True,
        )
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]


def load_sources_config(path: str | Path) -> list[GitSourceConfig]:
    """Load GitSourceConfig entries from a JSON config file."""
    cfg_path = Path(path)
    try:
        raw_text = cfg_path.read_text(encoding="utf-8")
    except OSError as exc:
        raise IndexerConfigError(f"Failed to read sources config {cfg_path}: {exc}") from exc

    try:
        parsed = json.loads(raw_text)
    except json.JSONDecodeError as exc:
        raise IndexerConfigError(f"Invalid JSON in sources config {cfg_path}: {exc}") from exc

    items: Any
    if isinstance(parsed, dict) and isinstance(parsed.get("sources"), list):
        items = parsed["sources"]
    elif isinstance(parsed, list):
        items = parsed
    else:
        raise IndexerConfigError(
            f"Sources config {cfg_path} must be a list or an object with 'sources' array"
        )

    configs: list[GitSourceConfig] = []
    seen_ids: set[str] = set()
    for idx, entry in enumerate(items):
        if not isinstance(entry, dict):
            raise IndexerConfigError(f"Source entry at index {idx} must be an object")
        rules: list[PathACLRule] = []
        raw_rules = entry.get("path_acl_rules") or []
        if not isinstance(raw_rules, list):
            raise IndexerConfigError(f"Source {idx}: path_acl_rules must be a list")
        for r_idx, raw_rule in enumerate(raw_rules):
            if not isinstance(raw_rule, dict):
                raise IndexerConfigError(
                    f"Source {idx} path_acl_rules[{r_idx}] must be an object"
                )
            rules.append(
                PathACLRule(
                    pattern=str(raw_rule.get("pattern", "")),
                    acl_scope=str(raw_rule.get("acl_scope", "")),
                    namespace=(
                        str(raw_rule["namespace"])
                        if raw_rule.get("namespace") is not None
                        else None
                    ),
                )
            )

        include_globs = entry.get("include_globs")
        exclude_globs = entry.get("exclude_globs")
        cfg = GitSourceConfig(
            id=str(entry.get("id", "")),
            repo_url=str(entry.get("repo_url", "")),
            name=str(entry.get("name", "")),
            branch=str(entry.get("branch", "")),
            source_type=str(entry.get("source_type", "git")),
            acl_scope=str(entry.get("acl_scope", SCOPE_PUBLIC)),
            namespace=str(entry.get("namespace", DEFAULT_NAMESPACE)),
            include_globs=(
                tuple(str(g) for g in include_globs)
                if include_globs is not None
                else DEFAULT_INCLUDE_GLOBS
            ),
            exclude_globs=(
                tuple(str(g) for g in exclude_globs)
                if exclude_globs is not None
                else DEFAULT_EXCLUDE_GLOBS
            ),
            max_file_bytes=int(entry.get("max_file_bytes", DEFAULT_MAX_FILE_BYTES)),
            max_chunk_chars=int(entry.get("max_chunk_chars", DEFAULT_MAX_CHUNK_CHARS)),
            chunk_overlap_chars=int(
                entry.get("chunk_overlap_chars", DEFAULT_CHUNK_OVERLAP_CHARS)
            ),
            max_chunk_lines=int(entry.get("max_chunk_lines", DEFAULT_MAX_CHUNK_LINES)),
            chunk_overlap_lines=int(
                entry.get("chunk_overlap_lines", DEFAULT_CHUNK_OVERLAP_LINES)
            ),
            token_env=(
                str(entry["token_env"]) if entry.get("token_env") is not None else None
            ),
            token_file=(
                str(entry["token_file"]) if entry.get("token_file") is not None else None
            ),
            path_acl_rules=tuple(rules),
            web_url_template=(
                str(entry["web_url_template"])
                if entry.get("web_url_template") is not None
                else None
            ),
        )
        if cfg.id in seen_ids:
            raise IndexerConfigError(f"Duplicate source id {cfg.id!r} in {cfg_path}")
        seen_ids.add(cfg.id)
        configs.append(cfg)
    return configs


def _compile_glob(pattern: str) -> re.Pattern[str]:
    clean = pattern.strip().lstrip("/")
    if "/" not in clean:
        clean = f"**/{clean}"
    parts: list[str] = ["^"]
    i = 0
    n = len(clean)
    while i < n:
        if clean[i : i + 3] == "**/":
            parts.append("(?:.*/)?")
            i += 3
        elif clean[i : i + 2] == "**":
            parts.append(".*")
            i += 2
        elif clean[i] == "*":
            parts.append("[^/]*")
            i += 1
        elif clean[i] == "?":
            parts.append("[^/]")
            i += 1
        else:
            parts.append(re.escape(clean[i]))
            i += 1
    parts.append("$")
    return re.compile("".join(parts))


def glob_matches(rel_path: str, pattern: str) -> bool:
    """Match a POSIX relative path against a glob pattern supporting ``**``."""
    normalized = rel_path.strip("/")
    return bool(_compile_glob(pattern).fullmatch(normalized))


def should_index_path(
    rel_path: str,
    *,
    include_globs: Sequence[str] = DEFAULT_INCLUDE_GLOBS,
    exclude_globs: Sequence[str] = DEFAULT_EXCLUDE_GLOBS,
) -> bool:
    """Return True if ``rel_path`` passes include/exclude glob filters."""
    normalized = rel_path.strip("/")
    if not normalized or normalized.startswith(".git/"):
        return False
    if any(glob_matches(normalized, pat) for pat in exclude_globs):
        return False
    if not include_globs:
        return True
    return any(glob_matches(normalized, pat) for pat in include_globs)


def infer_doc_type(rel_path: str) -> str:
    """Classify a tracked file as spec, adr, runbook, docs, or code."""
    lower = rel_path.lower()
    parts = set(PurePosixPath(lower).parts)
    if "adrs" in parts or "adr" in parts or "decisions" in parts or "adr-" in lower:
        return "adr"
    if "runbooks" in parts or "runbook" in parts:
        return "runbook"
    if "openspec" in parts or "specs" in parts:
        return "spec"
    ext = PurePosixPath(lower).suffix
    if ext in _MARKDOWN_EXTS or ext in {".rst", ".txt"}:
        return "docs"
    return "code"


def count_tokens(text: str) -> int:
    """Deterministic lightweight token estimate for chunk accounting."""
    words = len(_TOKEN_WORD_RE.findall(text))
    return max(words, (len(text) + 3) // 4) if text.strip() else 0


@dataclass(frozen=True)
class TextChunk:
    """A single chunk emitted by the document chunker."""

    chunk_index: int
    content: str
    content_sha256: str
    token_count: int
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class ChunkedDocument:
    """Result of chunking a repository file."""

    title: str
    doc_type: str
    chunks: tuple[TextChunk, ...]


def _split_long_line(
    line: str,
    *,
    max_chunk_chars: int,
    overlap_chars: int,
) -> list[str]:
    if len(line) <= max_chunk_chars:
        return [line]
    pieces: list[str] = []
    start = 0
    step = max(1, max_chunk_chars - overlap_chars)
    while start < len(line):
        end = min(len(line), start + max_chunk_chars)
        pieces.append(line[start:end])
        if end >= len(line):
            break
        start += step
    return pieces


def _window_lines(
    lines: Sequence[str],
    *,
    start_line_offset: int,
    max_chunk_chars: int,
    overlap_chars: int,
    max_chunk_lines: int,
    overlap_lines: int,
) -> list[tuple[int, int, str]]:
    """Split ``lines`` into bounded ``(start_line, end_line, text)`` windows."""
    if not lines:
        return []
    windows: list[tuple[int, int, str]] = []
    idx = 0
    n = len(lines)

    while idx < n:
        cur_lines: list[str] = []
        cur_chars = 0
        j = idx

        while j < n and len(cur_lines) < max_chunk_lines:
            line = lines[j]
            if not cur_lines and len(line) > max_chunk_chars:
                for piece in _split_long_line(
                    line,
                    max_chunk_chars=max_chunk_chars,
                    overlap_chars=overlap_chars,
                ):
                    if piece.strip():
                        line_no = start_line_offset + j
                        windows.append((line_no, line_no, piece))
                j += 1
                cur_lines = []
                break

            added = len(line) + (1 if cur_lines else 0)
            if cur_lines and cur_chars + added > max_chunk_chars:
                break
            cur_lines.append(line)
            cur_chars += added
            j += 1

        if cur_lines:
            text = "\n".join(cur_lines).strip()
            if text:
                windows.append(
                    (start_line_offset + idx, start_line_offset + j - 1, text)
                )

        if j >= n:
            break
        if not cur_lines:
            idx = j
            continue

        # Compute line overlap bounded by both overlap_lines and overlap_chars.
        back_lines = 0
        back_chars = 0
        k = j - 1
        while (
            k > idx
            and back_lines < overlap_lines
            and (overlap_chars == 0 or back_chars < overlap_chars)
        ):
            back_chars += len(lines[k]) + 1
            back_lines += 1
            k -= 1
        next_idx = j - back_lines
        idx = next_idx if next_idx > idx else j

    return windows


def _extract_frontmatter(lines: list[str]) -> tuple[str | None, int]:
    """Return ``(title, body_start_idx)`` if YAML frontmatter starts on line 0."""
    if not lines or lines[0].strip() != "---":
        return None, 0
    title: str | None = None
    for idx in range(1, min(len(lines), 80)):
        stripped = lines[idx].strip()
        if stripped in ("---", "..."):
            return title, idx + 1
        m = _FRONTMATTER_TITLE_RE.match(lines[idx])
        if m:
            raw_title = m.group(1).strip().strip("\"'")
            if raw_title:
                title = raw_title
    return None, 0


def _chunk_markdown(
    rel_path: str,
    text: str,
    *,
    doc_type: str,
    max_chunk_chars: int,
    chunk_overlap_chars: int,
    max_chunk_lines: int,
    chunk_overlap_lines: int,
) -> ChunkedDocument:
    lines = text.splitlines()
    fm_title, body_start = _extract_frontmatter(lines)

    sections: list[tuple[str, str, int, int, list[str]]] = []
    heading_stack: list[tuple[int, str]] = []
    cur_lines: list[str] = []
    cur_start = body_start + 1
    in_fence_char = ""
    in_fence_len = 0
    first_h1: str | None = None
    first_heading: str | None = None

    def flush_section(end_line: int) -> None:
        nonlocal cur_lines
        non_empty = [ln for ln in cur_lines if ln.strip()]
        if non_empty:
            # Skip standalone heading-only wrapper lines when body is empty.
            is_single_heading = (
                len(non_empty) == 1
                and bool(_HEADING_RE.match(non_empty[0]))
                and end_line < len(lines)
            )
            if not is_single_heading:
                h_path = " > ".join(h for _, h in heading_stack)
                h_leaf = heading_stack[-1][1] if heading_stack else ""
                sections.append((h_path, h_leaf, cur_start, end_line, list(cur_lines)))
        cur_lines = []

    for idx in range(body_start, len(lines)):
        line = lines[idx]
        line_no = idx + 1
        fence_match = _FENCE_RE.match(line)
        if fence_match:
            marker = fence_match.group(1)
            ch, length = marker[0], len(marker)
            if not in_fence_char:
                in_fence_char, in_fence_len = ch, length
            elif ch == in_fence_char and length >= in_fence_len:
                in_fence_char, in_fence_len = "", 0
            cur_lines.append(line)
            continue

        if not in_fence_char:
            h_match = _HEADING_RE.match(line)
            if h_match:
                flush_section(line_no - 1)
                level = len(h_match.group(1))
                heading_text = h_match.group(2).strip()
                if first_heading is None:
                    first_heading = heading_text
                if level == 1 and first_h1 is None:
                    first_h1 = heading_text
                while heading_stack and heading_stack[-1][0] >= level:
                    heading_stack.pop()
                heading_stack.append((level, heading_text))
                cur_start = line_no
                cur_lines = [line]
                continue

        if not cur_lines:
            cur_start = line_no
        cur_lines.append(line)

    flush_section(len(lines))

    chunks: list[TextChunk] = []
    for h_path, h_leaf, sec_start, _sec_end, sec_lines in sections:
        prefix = f"[{h_path}]\n" if h_path else ""
        effective_max = max(64, max_chunk_chars - len(prefix))
        windows = _window_lines(
            sec_lines,
            start_line_offset=sec_start,
            max_chunk_chars=effective_max,
            overlap_chars=min(chunk_overlap_chars, effective_max - 1),
            max_chunk_lines=max_chunk_lines,
            overlap_lines=chunk_overlap_lines,
        )
        for w_idx, (w_start, w_end, w_text) in enumerate(windows):
            chunk_text = (
                f"{prefix}{w_text}"
                if (prefix and (w_idx > 0 or not w_text.startswith("#")))
                else w_text
            )
            chunk_sha = hashlib.sha256(chunk_text.encode("utf-8")).hexdigest()
            meta: dict[str, Any] = {
                "path": rel_path,
                "doc_type": doc_type,
                "start_line": w_start,
                "end_line": w_end,
                "content_sha256": chunk_sha,
            }
            if h_leaf:
                meta["heading"] = h_leaf
            if h_path:
                meta["heading_path"] = h_path
            chunks.append(
                TextChunk(
                    chunk_index=len(chunks),
                    content=chunk_text,
                    content_sha256=chunk_sha,
                    token_count=count_tokens(chunk_text),
                    metadata=meta,
                )
            )

    title = fm_title or first_h1 or first_heading or PurePosixPath(rel_path).name
    return ChunkedDocument(title=title, doc_type=doc_type, chunks=tuple(chunks))


def chunk_document(
    rel_path: str,
    text: str,
    *,
    max_chunk_chars: int = DEFAULT_MAX_CHUNK_CHARS,
    chunk_overlap_chars: int = DEFAULT_CHUNK_OVERLAP_CHARS,
    max_chunk_lines: int = DEFAULT_MAX_CHUNK_LINES,
    chunk_overlap_lines: int = DEFAULT_CHUNK_OVERLAP_LINES,
) -> ChunkedDocument:
    """Chunk Markdown by heading hierarchy and source/config files by line/char windows."""
    doc_type = infer_doc_type(rel_path)
    ext = PurePosixPath(rel_path.lower()).suffix
    if ext in _MARKDOWN_EXTS:
        return _chunk_markdown(
            rel_path,
            text,
            doc_type=doc_type,
            max_chunk_chars=max_chunk_chars,
            chunk_overlap_chars=chunk_overlap_chars,
            max_chunk_lines=max_chunk_lines,
            chunk_overlap_lines=chunk_overlap_lines,
        )

    lines = text.splitlines()
    windows = _window_lines(
        lines,
        start_line_offset=1,
        max_chunk_chars=max_chunk_chars,
        overlap_chars=chunk_overlap_chars,
        max_chunk_lines=max_chunk_lines,
        overlap_lines=chunk_overlap_lines,
    )
    chunks: list[TextChunk] = []
    for w_start, w_end, w_text in windows:
        chunk_sha = hashlib.sha256(w_text.encode("utf-8")).hexdigest()
        chunks.append(
            TextChunk(
                chunk_index=len(chunks),
                content=w_text,
                content_sha256=chunk_sha,
                token_count=count_tokens(w_text),
                metadata={
                    "path": rel_path,
                    "doc_type": doc_type,
                    "start_line": w_start,
                    "end_line": w_end,
                    "content_sha256": chunk_sha,
                },
            )
        )
    return ChunkedDocument(
        title=PurePosixPath(rel_path).name,
        doc_type=doc_type,
        chunks=tuple(chunks),
    )


def _resolve_source_token(
    source: GitSourceConfig,
    env: Mapping[str, str],
) -> str | None:
    if source.token_file:
        try:
            tok = Path(source.token_file).read_text(encoding="utf-8").strip()
            if tok:
                return tok
        except OSError as exc:
            raise IndexerError(
                f"Failed to read git token file {source.token_file} for {source.id}: {exc}"
            ) from exc

    if source.token_env:
        tok = env.get(source.token_env, "").strip()
        if tok:
            return tok

    for file_var in (ENV_FORGEJO_TOKEN_FILE, ENV_GIT_TOKEN_FILE):
        raw_path = env.get(file_var, "").strip()
        if raw_path:
            try:
                tok = Path(raw_path).read_text(encoding="utf-8").strip()
                if tok:
                    return tok
            except OSError as exc:
                raise IndexerError(f"Failed to read {file_var} ({raw_path}): {exc}") from exc

    for env_var in (ENV_FORGEJO_TOKEN, ENV_GIT_TOKEN):
        tok = env.get(env_var, "").strip()
        if tok:
            return tok

    return None


def _run_git(
    args: Sequence[str],
    *,
    cwd: Path | None,
    repo_url: str,
    token: str | None,
    redactor: Redactor,
) -> subprocess.CompletedProcess[bytes]:
    env = dict(os.environ)
    env["GIT_TERMINAL_PROMPT"] = "0"
    env["LC_ALL"] = "C"

    cfg_entries: list[tuple[str, str]] = [("safe.directory", "*")]
    parsed = urlparse(repo_url)
    if token and parsed.scheme in ("http", "https") and parsed.netloc:
        origin = f"{parsed.scheme}://{parsed.netloc}"
        env["ORG_CONTEXT_GIT_TOKEN"] = token
        cfg_entries.append((f"credential.{origin}.helper", ""))
        cfg_entries.append(
            (
                f"credential.{origin}.helper",
                "!f() { test \"$1\" = get && "
                "printf 'username=x-access-token\\npassword=%s\\n' \"$ORG_CONTEXT_GIT_TOKEN\"; "
                "}; f",
            )
        )

    env["GIT_CONFIG_COUNT"] = str(len(cfg_entries))
    for idx, (key, val) in enumerate(cfg_entries):
        env[f"GIT_CONFIG_KEY_{idx}"] = key
        env[f"GIT_CONFIG_VALUE_{idx}"] = val

    res = subprocess.run(
        ["git", *args],
        cwd=str(cwd) if cwd is not None else None,
        env=env,
        capture_output=True,
        check=False,
    )
    if res.returncode != 0:
        err_text = res.stderr.decode("utf-8", errors="replace").strip()
        out_text = res.stdout.decode("utf-8", errors="replace").strip()
        detail = redactor.scrub_text(err_text or out_text or f"exit {res.returncode}")
        raise IndexerError(f"git {' '.join(args)} failed: {detail}")
    return res


@dataclass(frozen=True)
class GitCheckoutResult:
    """Snapshot of a synced Git repository working tree."""

    checkout_dir: Path
    commit_sha: str
    branch: str
    tracked_files: tuple[str, ...]


def sync_git_repo(
    source: GitSourceConfig,
    workdir: Path,
    *,
    env: Mapping[str, str] | None = None,
    redactor: Redactor | None = None,
) -> GitCheckoutResult:
    """Clone or fetch+checkout ``source`` into ``workdir / source.id``."""
    env_map = os.environ if env is None else env
    token = _resolve_source_token(source, env_map)
    scrubber = (redactor or Redactor()).with_secrets([token] if token else ())

    workdir.mkdir(parents=True, exist_ok=True)
    checkout_dir = (workdir / source.id).resolve()
    if not checkout_dir.is_relative_to(workdir.resolve()):
        raise IndexerConfigError(f"Unsafe checkout directory for source {source.id!r}")

    git_dir = checkout_dir / ".git"
    if not git_dir.exists():
        clone_args = ["clone", "--no-tags"]
        if source.branch:
            clone_args.extend(["--branch", source.branch])
        clone_args.extend([source.repo_url, str(checkout_dir)])
        _run_git(
            clone_args,
            cwd=None,
            repo_url=source.repo_url,
            token=token,
            redactor=scrubber,
        )
    else:
        _run_git(
            ["remote", "set-url", "origin", source.repo_url],
            cwd=checkout_dir,
            repo_url=source.repo_url,
            token=token,
            redactor=scrubber,
        )
        _run_git(
            ["fetch", "--prune", "--no-tags", "origin"],
            cwd=checkout_dir,
            repo_url=source.repo_url,
            token=token,
            redactor=scrubber,
        )
        target_branch = source.branch
        if not target_branch:
            sym = subprocess.run(
                ["git", "symbolic-ref", "--short", "refs/remotes/origin/HEAD"],
                cwd=str(checkout_dir),
                capture_output=True,
                check=False,
            )
            if sym.returncode == 0:
                ref_name = sym.stdout.decode("utf-8", errors="replace").strip()
                target_branch = ref_name.removeprefix("origin/")
            else:
                cur_br = subprocess.run(
                    ["git", "rev-parse", "--abbrev-ref", "HEAD"],
                    cwd=str(checkout_dir),
                    capture_output=True,
                    check=False,
                )
                if cur_br.returncode == 0:
                    candidate = cur_br.stdout.decode("utf-8", errors="replace").strip()
                    if candidate and candidate != "HEAD":
                        has_remote = subprocess.run(
                            ["git", "rev-parse", "--verify", f"origin/{candidate}"],
                            cwd=str(checkout_dir),
                            capture_output=True,
                            check=False,
                        )
                        if has_remote.returncode == 0:
                            target_branch = candidate
        if target_branch:
            _run_git(
                ["checkout", "-f", "-B", target_branch, f"origin/{target_branch}"],
                cwd=checkout_dir,
                repo_url=source.repo_url,
                token=token,
                redactor=scrubber,
            )
            _run_git(
                ["clean", "-fd"],
                cwd=checkout_dir,
                repo_url=source.repo_url,
                token=token,
                redactor=scrubber,
            )

    head_res = subprocess.run(
        ["git", "rev-parse", "--verify", "HEAD"],
        cwd=str(checkout_dir),
        capture_output=True,
        check=False,
    )
    if head_res.returncode != 0:
        return GitCheckoutResult(
            checkout_dir=checkout_dir,
            commit_sha="",
            branch=source.branch,
            tracked_files=(),
        )
    commit_sha = head_res.stdout.decode("utf-8", errors="replace").strip()

    branch_res = subprocess.run(
        ["git", "rev-parse", "--abbrev-ref", "HEAD"],
        cwd=str(checkout_dir),
        capture_output=True,
        check=False,
    )
    resolved_branch = (
        source.branch
        or branch_res.stdout.decode("utf-8", errors="replace").strip()
    )

    ls_res = _run_git(
        ["ls-files", "-s", "-z"],
        cwd=checkout_dir,
        repo_url=source.repo_url,
        token=token,
        redactor=scrubber,
    )
    files: list[str] = []
    for entry in ls_res.stdout.split(b"\0"):
        if not entry:
            continue
        # Format: "<mode> <object> <stage>\t<path>"
        tab_idx = entry.find(b"\t")
        if tab_idx < 0:
            continue
        meta_part = entry[:tab_idx].decode("ascii", errors="replace")
        mode = meta_part.split(" ", 1)[0]
        # Index regular files only (skip symlinks 120000 and gitlinks 160000).
        if mode not in ("100644", "100755"):
            continue
        rel_path = entry[tab_idx + 1 :].decode("utf-8", errors="surrogateescape")
        files.append(rel_path)

    return GitCheckoutResult(
        checkout_dir=checkout_dir,
        commit_sha=commit_sha,
        branch=resolved_branch,
        tracked_files=tuple(sorted(files)),
    )


def _is_binary_bytes(raw: bytes) -> bool:
    if b"\x00" in raw[:8192]:
        return True
    try:
        raw.decode("utf-8")
    except UnicodeDecodeError:
        return True
    return False


def _build_doc_uri(source: GitSourceConfig, branch: str, rel_path: str) -> str:
    if source.web_url_template:
        rendered = source.web_url_template.format(
            branch=branch or "HEAD",
            path=rel_path,
            source_id=source.id,
        )
        return sanitize_url(rendered)
    base = source.sanitized_uri.rstrip("/")
    if not base:
        return rel_path
    return f"{base}/src/branch/{branch or 'HEAD'}/{rel_path}"


def _embedder_identity(embedder: Embedder | None) -> str:
    if embedder is None:
        return "none"
    cfg = getattr(embedder, "config", None)
    model = getattr(cfg, "model", None) or type(embedder).__name__
    dim = embedder.dimension
    return f"{model}:{dim if dim is not None else 'auto'}"


@dataclass(frozen=True)
class SourceIndexStats:
    """Counters emitted for a single indexed Git source."""

    source_id: str
    commit_sha: str
    branch: str
    documents_scanned: int = 0
    documents_indexed: int = 0
    documents_skipped: int = 0
    documents_deleted: int = 0
    chunks_written: int = 0
    chunks_reused: int = 0
    chunks_embedded: int = 0
    duration_seconds: float = 0.0

    def as_dict(self) -> dict[str, Any]:
        return {
            "source_id": self.source_id,
            "commit_sha": self.commit_sha,
            "branch": self.branch,
            "documents_scanned": self.documents_scanned,
            "documents_indexed": self.documents_indexed,
            "documents_skipped": self.documents_skipped,
            "documents_deleted": self.documents_deleted,
            "chunks_written": self.chunks_written,
            "chunks_reused": self.chunks_reused,
            "chunks_embedded": self.chunks_embedded,
            "duration_seconds": round(self.duration_seconds, 4),
        }


@dataclass(frozen=True)
class IndexReport:
    """Aggregate report across all indexed sources."""

    sources: tuple[SourceIndexStats, ...]
    duration_seconds: float

    def as_dict(self) -> dict[str, Any]:
        return {
            "sources": [s.as_dict() for s in self.sources],
            "totals": {
                "documents_scanned": sum(s.documents_scanned for s in self.sources),
                "documents_indexed": sum(s.documents_indexed for s in self.sources),
                "documents_skipped": sum(s.documents_skipped for s in self.sources),
                "documents_deleted": sum(s.documents_deleted for s in self.sources),
                "chunks_written": sum(s.chunks_written for s in self.sources),
                "chunks_reused": sum(s.chunks_reused for s in self.sources),
                "chunks_embedded": sum(s.chunks_embedded for s in self.sources),
            },
            "duration_seconds": round(self.duration_seconds, 4),
        }


class GitIndexer:
    """Incremental SHA-256 deduplicated Git repository chunker and indexer."""

    def __init__(
        self,
        store: ContextStore,
        embedder: Embedder | None = None,
        *,
        workdir: str | Path = DEFAULT_WORKDIR,
        env: Mapping[str, str] | None = None,
        redactor: Redactor | None = None,
    ) -> None:
        self._store = store
        self._embedder = embedder
        self._workdir = Path(workdir)
        self._env = os.environ if env is None else env
        self._redactor = redactor or Redactor(collect_env_secrets(self._env))

    @property
    def store(self) -> ContextStore:
        return self._store

    @property
    def embedder(self) -> Embedder | None:
        return self._embedder

    @property
    def workdir(self) -> Path:
        return self._workdir

    def index_all(self, sources: Sequence[GitSourceConfig]) -> IndexReport:
        """Synchronize and incrementally index all configured Git sources."""
        t0 = time.monotonic()
        results = tuple(self.index_source(src) for src in sources)
        return IndexReport(sources=results, duration_seconds=time.monotonic() - t0)

    def index_source(self, source: GitSourceConfig) -> SourceIndexStats:
        """Synchronize, chunk, SHA-deduplicate, embed, and prune ``source``."""
        t0 = time.monotonic()
        checkout = sync_git_repo(
            source,
            self._workdir,
            env=self._env,
            redactor=self._redactor,
        )

        self._store.upsert_source(
            ContextSource(
                id=source.id,
                name=source.name,
                source_type=source.source_type,
                uri=source.sanitized_uri,
                acl_scope=source.acl_scope,
                namespace=source.namespace,
                metadata={
                    "branch": checkout.branch,
                    "last_commit_sha": checkout.commit_sha,
                },
            )
        )

        admin_acl = self._build_admin_acl(source)
        existing_docs = {
            doc.external_id: doc
            for doc in self._store.list_documents(acl=admin_acl, source_id=source.id)
        }

        embed_key = _embedder_identity(self._embedder)
        cfg_hash = source.chunk_config_hash(embed_key=embed_key)
        no_embed_cfg_hash = source.chunk_config_hash(embed_key="none")
        embed_available = self._embedder is not None
        embed_fallback_warned = False
        expected_dim = self._embedder.dimension if self._embedder is not None else None

        reusable_embeddings: dict[str, tuple[float, ...]] = {}
        current_paths: set[str] = set()
        docs_scanned = 0
        docs_indexed = 0
        docs_skipped = 0
        docs_deleted = 0
        chunks_written = 0
        chunks_reused = 0
        chunks_embedded = 0

        checkout_root = checkout.checkout_dir.resolve()
        candidate_paths = [
            rel_path
            for rel_path in checkout.tracked_files
            if should_index_path(
                rel_path,
                include_globs=source.include_globs,
                exclude_globs=source.exclude_globs,
            )
        ]

        # Seed reusable embedding cache from documents that are about to be deleted
        # (for example, `git mv` renames across the same repository).
        candidate_set = set(candidate_paths)
        stale_paths = [p for p in existing_docs if p not in candidate_set]
        for stale_path in stale_paths:
            stale_doc = existing_docs[stale_path]
            self._collect_chunk_embeddings(
                stale_doc.id,
                acl=admin_acl,
                embed_key=embed_key,
                expected_dim=expected_dim,
                cache=reusable_embeddings,
            )

        for rel_path in candidate_paths:
            full_path = (checkout_root / rel_path).resolve()
            if not full_path.is_relative_to(checkout_root) or not full_path.is_file():
                continue
            try:
                raw_bytes = full_path.read_bytes()
            except OSError:
                continue
            if len(raw_bytes) > source.max_file_bytes or _is_binary_bytes(raw_bytes):
                continue

            docs_scanned += 1
            text = raw_bytes.decode("utf-8")
            doc_sha256 = hashlib.sha256(raw_bytes).hexdigest()
            doc_acl, doc_ns = source.resolve_path_acl(rel_path)
            doc_id = f"{source.id}:{rel_path}"

            prev_doc = existing_docs.get(rel_path)
            prev_cfg = prev_doc.metadata.get("chunk_config_hash") if prev_doc is not None else None
            cfg_matches = (
                prev_cfg == cfg_hash
                or (not embed_available and prev_cfg == no_embed_cfg_hash)
            )
            if (
                prev_doc is not None
                and prev_doc.content_hash == doc_sha256
                and prev_doc.acl_scope == doc_acl
                and prev_doc.namespace == doc_ns
                and cfg_matches
                and int(prev_doc.metadata.get("chunk_count", 0)) > 0
            ):
                current_paths.add(rel_path)
                docs_skipped += 1
                continue

            chunked = chunk_document(
                rel_path,
                text,
                max_chunk_chars=source.max_chunk_chars,
                chunk_overlap_chars=source.chunk_overlap_chars,
                max_chunk_lines=source.max_chunk_lines,
                chunk_overlap_lines=source.chunk_overlap_lines,
            )
            if not chunked.chunks:
                # Empty/whitespace file: let tombstone pruning clean up any prior doc.
                continue

            current_paths.add(rel_path)

            if prev_doc is not None:
                self._collect_chunk_embeddings(
                    prev_doc.id,
                    acl=admin_acl,
                    embed_key=embed_key,
                    expected_dim=expected_dim,
                    cache=reusable_embeddings,
                )

            pending_indices: list[int] = []
            pending_texts: list[str] = []
            prepared_vectors: list[tuple[float, ...] | None] = []

            for idx, chunk in enumerate(chunked.chunks):
                cached_vec = (
                    reusable_embeddings.get(chunk.content_sha256)
                    if self._embedder is not None
                    else None
                )
                if cached_vec is not None:
                    prepared_vectors.append(cached_vec)
                    chunks_reused += 1
                else:
                    prepared_vectors.append(None)
                    if self._embedder is not None:
                        pending_indices.append(idx)
                        pending_texts.append(chunk.content)

            doc_embedded = self._embedder is None or not pending_texts
            if pending_texts and self._embedder is not None and embed_available:
                try:
                    new_vectors = self._embedder.embed_texts(pending_texts)
                except EmbeddingError as exc:
                    embed_available = False
                    if not embed_fallback_warned:
                        logger.warning(
                            "embeddings unavailable for %s; falling back to FTS-only chunks: %s",
                            source.id,
                            self._redactor.scrub_text(str(exc)),
                        )
                        embed_fallback_warned = True
                    # Keep unchanged FTS-only chunks without redundant DB rewrites.
                    if (
                        prev_doc is not None
                        and prev_doc.content_hash == doc_sha256
                        and prev_doc.acl_scope == doc_acl
                        and prev_doc.namespace == doc_ns
                        and prev_cfg == no_embed_cfg_hash
                        and int(prev_doc.metadata.get("chunk_count", 0)) > 0
                    ):
                        docs_skipped += 1
                        continue
                else:
                    for chunk_pos, vec in zip(pending_indices, new_vectors, strict=True):
                        prepared_vectors[chunk_pos] = vec
                        reusable_embeddings[chunked.chunks[chunk_pos].content_sha256] = vec
                    chunks_embedded += len(new_vectors)
                    doc_embedded = True
            elif (
                not embed_available
                and prev_doc is not None
                and prev_doc.content_hash == doc_sha256
                and prev_doc.acl_scope == doc_acl
                and prev_doc.namespace == doc_ns
                and prev_cfg == no_embed_cfg_hash
                and int(prev_doc.metadata.get("chunk_count", 0)) > 0
            ):
                docs_skipped += 1
                continue

            doc_embed_key = embed_key if doc_embedded else "none"
            doc_cfg_hash = cfg_hash if doc_embedded else no_embed_cfg_hash

            self._store.upsert_document(
                ContextDocument(
                    id=doc_id,
                    source_id=source.id,
                    external_id=rel_path,
                    title=chunked.title,
                    uri=_build_doc_uri(source, checkout.branch, rel_path),
                    content_hash=doc_sha256,
                    acl_scope=doc_acl,
                    namespace=doc_ns,
                    metadata={
                        "path": rel_path,
                        "branch": checkout.branch,
                        "commit_sha": checkout.commit_sha,
                        "doc_type": chunked.doc_type,
                        "size_bytes": len(raw_bytes),
                        "chunk_count": len(chunked.chunks),
                        "chunk_config_hash": doc_cfg_hash,
                        "embed_key": doc_embed_key,
                    },
                )
            )

            chunk_inputs: list[ChunkInput] = []
            for chunk, vec in zip(chunked.chunks, prepared_vectors, strict=True):
                chunk_meta = dict(chunk.metadata)
                chunk_meta["commit_sha"] = checkout.commit_sha
                chunk_meta["embed_key"] = embed_key if vec is not None else "none"
                chunk_inputs.append(
                    ChunkInput(
                        chunk_index=chunk.chunk_index,
                        content=chunk.content,
                        embedding=vec,
                        token_count=chunk.token_count,
                        acl_scope=doc_acl,
                        namespace=doc_ns,
                        metadata=chunk_meta,
                    )
                )

            persisted = self._store.upsert_chunks(
                doc_id,
                chunk_inputs,
                replace_existing=True,
            )
            chunks_written += len(persisted)
            docs_indexed += 1

        # Prune deleted, newly-excluded, or emptied files.
        for ext_path, prev_doc in existing_docs.items():
            if ext_path not in current_paths and self._store.delete_document(
                prev_doc.id,
                acl=admin_acl,
            ):
                docs_deleted += 1

        return SourceIndexStats(
            source_id=source.id,
            commit_sha=checkout.commit_sha,
            branch=checkout.branch,
            documents_scanned=docs_scanned,
            documents_indexed=docs_indexed,
            documents_skipped=docs_skipped,
            documents_deleted=docs_deleted,
            chunks_written=chunks_written,
            chunks_reused=chunks_reused,
            chunks_embedded=chunks_embedded,
            duration_seconds=time.monotonic() - t0,
        )

    def _build_admin_acl(self, source: GitSourceConfig) -> CallerACL:
        base_acl = source.admin_acl()
        scopes = set(base_acl.scopes) | {SCOPE_PUBLIC, "operator-private"}
        return CallerACL.from_scopes(scopes, namespaces=None)

    def _collect_chunk_embeddings(
        self,
        document_id: str,
        *,
        acl: CallerACL,
        embed_key: str,
        expected_dim: int | None,
        cache: dict[str, tuple[float, ...]],
    ) -> None:
        for existing_chunk in self._store.list_chunks(document_id, acl=acl):
            sha = existing_chunk.metadata.get("content_sha256")
            chunk_embed_key = existing_chunk.metadata.get("embed_key")
            if (
                isinstance(sha, str)
                and sha
                and chunk_embed_key == embed_key
                and existing_chunk.embedding is not None
                and (expected_dim is None or len(existing_chunk.embedding) == expected_dim)
            ):
                cache[sha] = existing_chunk.embedding
