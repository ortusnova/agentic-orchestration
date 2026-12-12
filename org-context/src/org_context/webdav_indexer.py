"""Incremental WebDAV/OpenCloud Space chunker and ACL-tagged indexer for org-context."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import posixpath
import time
import xml.etree.ElementTree as ET
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import quote, unquote, urlsplit

import httpx

from .acl import (
    CallerACL,
    normalize_principal,
    space_scope,
    validate_allowed_groups,
    validate_namespace,
    validate_space_id,
)
from .embeddings import Embedder, EmbeddingError
from .indexer import (
    DEFAULT_CHUNK_OVERLAP_CHARS,
    DEFAULT_CHUNK_OVERLAP_LINES,
    DEFAULT_EXCLUDE_GLOBS,
    DEFAULT_INCLUDE_GLOBS,
    DEFAULT_MAX_CHUNK_CHARS,
    DEFAULT_MAX_CHUNK_LINES,
    DEFAULT_MAX_FILE_BYTES,
    IndexerConfigError,
    IndexerError,
    chunk_document,
    should_index_path,
)
from .models import ChunkInput, ContextDocument, ContextSource
from .redact import Redactor, collect_env_secrets, sanitize_url
from .store import ContextStore

logger = logging.getLogger(__name__)

ENV_WEBDAV_SPACES_CONFIG = "ORG_CONTEXT_WEBDAV_SPACES_CONFIG"
ENV_WEBDAV_TOKEN = "ORG_CONTEXT_WEBDAV_TOKEN"
ENV_WEBDAV_TOKEN_FILE = "ORG_CONTEXT_WEBDAV_TOKEN_FILE"
DEFAULT_WEBDAV_NAMESPACE = "files"
DEFAULT_WEBDAV_TIMEOUT = 30.0

_PROPFIND_BODY = (
    '<?xml version="1.0" encoding="utf-8"?>'
    '<D:propfind xmlns:D="DAV:">'
    "<D:prop>"
    "<D:resourcetype/>"
    "<D:getetag/>"
    "<D:getcontentlength/>"
    "<D:getlastmodified/>"
    "</D:prop>"
    "</D:propfind>"
)


def _reject_embedded_url_credentials(raw_url: str) -> str:
    cleaned = raw_url.strip().rstrip("/")
    parsed = urlsplit(cleaned)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise IndexerConfigError(
            f"webdav_url must be an http(s) URL, got {raw_url!r}"
        )
    if parsed.username is not None or parsed.password is not None:
        raise IndexerConfigError(
            "webdav_url must not embed credentials; configure token_env or token_file instead"
        )
    if parsed.query or parsed.fragment:
        raise IndexerConfigError("webdav_url must not contain query strings or fragments")
    return cleaned


def _validate_subpath(subpath: str) -> str:
    cleaned = subpath.strip().strip("/")
    if not cleaned:
        return ""
    lower = cleaned.lower()
    if any(seq in lower for seq in ("%2e", "%2f", "%5c", "%00", "%25")) or "\\" in cleaned:
        raise IndexerConfigError(f"Unsafe WebDAV subpath {subpath!r}")
    if "//" in cleaned:
        raise IndexerConfigError(f"Empty path segment in WebDAV subpath {subpath!r}")
    for seg in cleaned.split("/"):
        if seg in ("", ".", ".."):
            raise IndexerConfigError(f"Forbidden traversal segment in WebDAV subpath {subpath!r}")
    if posixpath.normpath("/" + cleaned) != "/" + cleaned:
        raise IndexerConfigError(f"Non-canonical WebDAV subpath {subpath!r}")
    return cleaned


@dataclass(frozen=True)
class WebDAVSpaceConfig:
    """Declarative configuration for an OpenCloud/WebDAV Space indexed into org-context."""

    space_id: str
    webdav_url: str
    owner_principal: str = ""
    allowed_groups: tuple[str, ...] = ()
    name: str = ""
    subpath: str = ""
    namespace: str = DEFAULT_WEBDAV_NAMESPACE
    include_globs: tuple[str, ...] = DEFAULT_INCLUDE_GLOBS
    exclude_globs: tuple[str, ...] = DEFAULT_EXCLUDE_GLOBS
    max_file_bytes: int = DEFAULT_MAX_FILE_BYTES
    max_chunk_chars: int = DEFAULT_MAX_CHUNK_CHARS
    chunk_overlap_chars: int = DEFAULT_CHUNK_OVERLAP_CHARS
    max_chunk_lines: int = DEFAULT_MAX_CHUNK_LINES
    chunk_overlap_lines: int = DEFAULT_CHUNK_OVERLAP_LINES
    token_env: str | None = None
    token_file: str | None = None

    def __post_init__(self) -> None:
        sp_id = validate_space_id(self.space_id)
        object.__setattr__(self, "space_id", sp_id)
        object.__setattr__(self, "webdav_url", _reject_embedded_url_credentials(self.webdav_url))
        owner = normalize_principal(self.owner_principal) if self.owner_principal.strip() else ""
        groups = validate_allowed_groups(self.allowed_groups)
        if not owner and not groups:
            raise IndexerConfigError(
                f"WebDAV space {sp_id!r} must declare owner_principal and/or allowed_groups"
            )
        object.__setattr__(self, "owner_principal", owner)
        object.__setattr__(self, "allowed_groups", groups)
        object.__setattr__(self, "name", (self.name or sp_id).strip())
        object.__setattr__(self, "subpath", _validate_subpath(self.subpath))
        object.__setattr__(self, "namespace", validate_namespace(self.namespace))

        if self.max_file_bytes < 1:
            raise IndexerConfigError("max_file_bytes must be >= 1")
        if self.max_chunk_chars < 64:
            raise IndexerConfigError("max_chunk_chars must be >= 64")
        if self.chunk_overlap_chars < 0 or self.chunk_overlap_chars >= self.max_chunk_chars:
            raise IndexerConfigError("chunk_overlap_chars must be >= 0 and < max_chunk_chars")
        if self.max_chunk_lines < 1:
            raise IndexerConfigError("max_chunk_lines must be >= 1")
        if self.chunk_overlap_lines < 0 or self.chunk_overlap_lines >= self.max_chunk_lines:
            raise IndexerConfigError("chunk_overlap_lines must be >= 0 and < max_chunk_lines")

    @property
    def source_id(self) -> str:
        return f"space:{self.space_id}"

    @property
    def acl_scope(self) -> str:
        return space_scope(self.space_id)

    @property
    def canonical_files_uri(self) -> str:
        if self.subpath:
            return f"files://{self.space_id}/{self.subpath}"
        return f"files://{self.space_id}"

    @property
    def root_webdav_url(self) -> str:
        if not self.subpath:
            return self.webdav_url
        encoded = "/".join(quote(seg, safe="") for seg in self.subpath.split("/"))
        return f"{self.webdav_url}/{encoded}"

    def admin_acl(self) -> CallerACL:
        """Return the exact CallerACL covering this space for indexer bookkeeping/pruning."""
        return CallerACL(
            scopes=frozenset(),
            namespaces=frozenset({self.namespace}),
            principal=self.owner_principal,
            groups=frozenset(self.allowed_groups),
            space_ids=frozenset({self.space_id}),
        )

    def chunk_config_hash(self, *, embed_key: str) -> str:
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


def load_webdav_spaces_config(path: str | Path) -> list[WebDAVSpaceConfig]:
    """Load ``WebDAVSpaceConfig`` entries from a JSON config file."""
    cfg_path = Path(path)
    try:
        raw_text = cfg_path.read_text(encoding="utf-8")
    except OSError as exc:
        raise IndexerConfigError(f"Failed to read WebDAV spaces config {cfg_path}: {exc}") from exc

    try:
        parsed = json.loads(raw_text)
    except json.JSONDecodeError as exc:
        raise IndexerConfigError(f"Invalid JSON in WebDAV spaces config {cfg_path}: {exc}") from exc

    items: Any
    if isinstance(parsed, dict) and isinstance(parsed.get("spaces"), list):
        items = parsed["spaces"]
    elif isinstance(parsed, dict) and isinstance(parsed.get("webdav_spaces"), list):
        items = parsed["webdav_spaces"]
    elif isinstance(parsed, list):
        items = parsed
    else:
        raise IndexerConfigError(
            f"WebDAV spaces config {cfg_path} must be a list or object with 'spaces' array"
        )

    configs: list[WebDAVSpaceConfig] = []
    seen: set[str] = set()
    for idx, entry in enumerate(items):
        if not isinstance(entry, dict):
            raise IndexerConfigError(f"WebDAV space entry at index {idx} must be an object")
        raw_groups = entry.get("allowed_groups") or ()
        if isinstance(raw_groups, str) or not isinstance(raw_groups, (list, tuple)):
            raise IndexerConfigError(f"WebDAV space {idx}: allowed_groups must be a list")
        include_globs = entry.get("include_globs")
        exclude_globs = entry.get("exclude_globs")
        cfg = WebDAVSpaceConfig(
            space_id=str(entry.get("space_id") or entry.get("id") or ""),
            webdav_url=str(entry.get("webdav_url") or entry.get("url") or ""),
            owner_principal=str(entry.get("owner_principal") or ""),
            allowed_groups=tuple(str(g) for g in raw_groups),
            name=str(entry.get("name") or ""),
            subpath=str(entry.get("subpath") or ""),
            namespace=str(entry.get("namespace") or DEFAULT_WEBDAV_NAMESPACE),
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
        )
        if cfg.space_id in seen:
            raise IndexerConfigError(f"Duplicate WebDAV space_id {cfg.space_id!r} in {cfg_path}")
        seen.add(cfg.space_id)
        configs.append(cfg)
    return configs


@dataclass(frozen=True)
class WebDAVResource:
    """A single WebDAV resource discovered during recursive PROPFIND."""

    rel_path: str
    is_dir: bool
    etag: str = ""
    content_length: int = 0
    last_modified: str = ""


@dataclass
class SpaceIndexStats:
    """Summary counters for a single incremental OpenCloud Space indexing pass."""

    space_id: str
    source_id: str
    owner_principal: str
    allowed_groups: tuple[str, ...]
    documents_scanned: int = 0
    documents_indexed: int = 0
    documents_skipped: int = 0
    documents_acl_updated: int = 0
    documents_deleted: int = 0
    documents_ignored: int = 0
    chunks_written: int = 0
    chunks_embedded: int = 0
    chunks_reused: int = 0
    duration_seconds: float = 0.0

    def as_dict(self) -> dict[str, Any]:
        return {
            "space_id": self.space_id,
            "source_id": self.source_id,
            "owner_principal": self.owner_principal,
            "allowed_groups": list(self.allowed_groups),
            "documents_scanned": self.documents_scanned,
            "documents_indexed": self.documents_indexed,
            "documents_skipped": self.documents_skipped,
            "documents_acl_updated": self.documents_acl_updated,
            "documents_deleted": self.documents_deleted,
            "documents_ignored": self.documents_ignored,
            "chunks_written": self.chunks_written,
            "chunks_embedded": self.chunks_embedded,
            "chunks_reused": self.chunks_reused,
            "duration_seconds": round(self.duration_seconds, 4),
        }


@dataclass
class WebDAVIndexReport:
    """Aggregate report returned by ``WebDAVSpaceIndexer.index_all``."""

    spaces: list[SpaceIndexStats] = field(default_factory=list)

    def as_dict(self) -> dict[str, Any]:
        return {
            "spaces": [s.as_dict() for s in self.spaces],
            "totals": {
                "documents_scanned": sum(s.documents_scanned for s in self.spaces),
                "documents_indexed": sum(s.documents_indexed for s in self.spaces),
                "documents_skipped": sum(s.documents_skipped for s in self.spaces),
                "documents_acl_updated": sum(s.documents_acl_updated for s in self.spaces),
                "documents_deleted": sum(s.documents_deleted for s in self.spaces),
                "documents_ignored": sum(s.documents_ignored for s in self.spaces),
                "chunks_written": sum(s.chunks_written for s in self.spaces),
                "chunks_embedded": sum(s.chunks_embedded for s in self.spaces),
                "chunks_reused": sum(s.chunks_reused for s in self.spaces),
            },
        }


def _local_tag(tag: str) -> str:
    if "}" in tag:
        return tag.split("}", 1)[1].lower()
    return tag.lower()


def _confine_href(scope_path: str, raw_href: str) -> tuple[str, bool]:
    """Confine a WebDAV PROPFIND ``<D:href>`` strictly within ``scope_path``.

    Returns ``(rel_path, is_self)`` or raises ``IndexerError`` on traversal/escape.
    """
    href = raw_href.strip()
    if not href:
        raise IndexerError("Empty WebDAV href in PROPFIND response")
    lower = href.lower()
    if (
        any(seq in lower for seq in ("%2e", "%2f", "%5c", "%00", "%25"))
        or "\\" in href
        or any(ord(c) < 0x20 for c in href)
    ):
        raise IndexerError(f"Refusing unsafe WebDAV href {raw_href!r}")

    parsed = urlsplit(href)
    raw_path = parsed.path
    if not raw_path:
        raise IndexerError(f"Empty path in WebDAV href {raw_href!r}")

    norm_scope = "/" + scope_path.strip("/")
    if norm_scope == "/":
        norm_scope = ""

    trimmed = raw_path.rstrip("/")
    if not trimmed:
        trimmed = "/"
    decoded_parts: list[str] = []
    for seg in trimmed.lstrip("/").split("/"):
        if not seg:
            if trimmed == "/":
                continue
            raise IndexerError(f"Empty segment in WebDAV href {raw_href!r}")
        dec = unquote(seg)
        if dec in ("", ".", "..") or "/" in dec or "\\" in dec:
            raise IndexerError(f"Path traversal segment {dec!r} in WebDAV href {raw_href!r}")
        decoded_parts.append(dec)

    decoded_path = "/" + "/".join(decoded_parts)
    if norm_scope == "":
        if decoded_path == "/":
            return ("", True)
        return (decoded_path.lstrip("/"), False)

    if decoded_path == norm_scope:
        return ("", True)
    prefix = norm_scope + "/"
    if not decoded_path.startswith(prefix):
        raise IndexerError(
            f"WebDAV href {raw_href!r} escapes bound space scope {norm_scope!r}"
        )
    rel = decoded_path[len(prefix) :]
    if posixpath.normpath("/" + rel) != "/" + rel:
        raise IndexerError(f"Non-canonical WebDAV relative path {rel!r}")
    return (rel, False)


def _parse_propfind_xml(
    xml_bytes: bytes,
    scope_path: str,
) -> list[tuple[str, bool, WebDAVResource]]:
    try:
        root = ET.fromstring(xml_bytes)
    except ET.ParseError as exc:
        raise IndexerError(f"Invalid WebDAV PROPFIND XML: {exc}") from exc

    results: list[tuple[str, bool, WebDAVResource]] = []
    for elem in root:
        if _local_tag(elem.tag) != "response":
            continue
        href = ""
        is_dir = False
        etag = ""
        content_len = 0
        last_mod = ""
        for child in elem:
            ctag = _local_tag(child.tag)
            if ctag == "href":
                href = (child.text or "").strip()
            elif ctag == "propstat":
                status_text = ""
                prop_el = None
                for ps_child in child:
                    pstag = _local_tag(ps_child.tag)
                    if pstag == "status":
                        status_text = (ps_child.text or "").strip()
                    elif pstag == "prop":
                        prop_el = ps_child
                if status_text and " 200 " not in status_text:
                    continue
                if prop_el is None:
                    continue
                for prop in prop_el:
                    ptag = _local_tag(prop.tag)
                    if ptag == "resourcetype":
                        for rt in prop:
                            if _local_tag(rt.tag) == "collection":
                                is_dir = True
                    elif ptag == "getetag" and prop.text:
                        etag = prop.text.strip()
                    elif ptag == "getcontentlength" and prop.text:
                        try:
                            val = int(prop.text.strip())
                            if val >= 0:
                                content_len = val
                        except ValueError:
                            pass
                    elif ptag == "getlastmodified" and prop.text:
                        last_mod = prop.text.strip()
        if not href:
            continue
        rel, is_self = _confine_href(scope_path, href)
        results.append(
            (
                rel,
                is_self,
                WebDAVResource(
                    rel_path=rel,
                    is_dir=is_dir,
                    etag=etag,
                    content_length=content_len,
                    last_modified=last_mod,
                ),
            )
        )
    return results


def _resolve_webdav_token(
    space: WebDAVSpaceConfig,
    env: Mapping[str, str],
) -> str | None:
    if space.token_file:
        try:
            tok = Path(space.token_file).read_text(encoding="utf-8").strip()
            if tok:
                return tok
        except OSError as exc:
            raise IndexerError(
                f"Failed to read WebDAV token file {space.token_file} "
                f"for space {space.space_id}: {exc}"
            ) from exc
    if space.token_env:
        tok = env.get(space.token_env, "").strip()
        if tok:
            return tok
    raw_file = env.get(ENV_WEBDAV_TOKEN_FILE, "").strip()
    if raw_file:
        try:
            tok = Path(raw_file).read_text(encoding="utf-8").strip()
            if tok:
                return tok
        except OSError as exc:
            raise IndexerError(f"Failed to read {ENV_WEBDAV_TOKEN_FILE}: {exc}") from exc
    tok = env.get(ENV_WEBDAV_TOKEN, "").strip()
    return tok or None


def _encode_rel_url(base_url: str, rel_path: str, *, trailing_slash: bool = False) -> str:
    clean = base_url.rstrip("/")
    if rel_path:
        encoded = "/".join(quote(seg, safe="") for seg in rel_path.split("/"))
        url = f"{clean}/{encoded}"
    else:
        url = clean
    if trailing_slash and not url.endswith("/"):
        url += "/"
    return url


class WebDAVSpaceIndexer:
    """Incremental OpenCloud/WebDAV Space indexer storing ACL-tagged chunks in ContextStore."""

    def __init__(
        self,
        store: ContextStore,
        *,
        embedder: Embedder | None = None,
        env: Mapping[str, str] | None = None,
        redactor: Redactor | None = None,
        client: httpx.Client | None = None,
        transport: httpx.BaseTransport | None = None,
        timeout_seconds: float = DEFAULT_WEBDAV_TIMEOUT,
    ) -> None:
        self._store = store
        self._embedder = embedder
        self._env = dict(os.environ if env is None else env)
        self._redactor = (redactor or Redactor()).with_secrets(collect_env_secrets(self._env))
        self._owns_client = client is None
        self._client = (
            client
            if client is not None
            else httpx.Client(timeout=timeout_seconds, transport=transport)
        )

    def close(self) -> None:
        if self._owns_client:
            self._client.close()

    def __enter__(self) -> WebDAVSpaceIndexer:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def _embed_key(self) -> str:
        if self._embedder is None:
            return "none"
        model = getattr(self._embedder, "model", self._embedder.__class__.__name__)
        dim = getattr(self._embedder, "dimension", None)
        return f"{model}:{dim}"

    def _list_space_files(
        self,
        space: WebDAVSpaceConfig,
        token: str | None,
    ) -> list[WebDAVResource]:
        root_url = space.root_webdav_url
        scope_path = urlsplit(root_url).path
        headers: dict[str, str] = {
            "Depth": "1",
            "Content-Type": "application/xml; charset=utf-8",
        }
        if token:
            headers["Authorization"] = f"Bearer {token}"

        queue: list[str] = [""]
        visited_dirs: set[str] = {""}
        files: list[WebDAVResource] = []

        while queue:
            cur_rel = queue.pop(0)
            target_url = _encode_rel_url(root_url, cur_rel, trailing_slash=True)
            try:
                resp = self._client.request(
                    "PROPFIND",
                    target_url,
                    content=_PROPFIND_BODY.encode("utf-8"),
                    headers=headers,
                )
            except httpx.HTTPError as exc:
                raise IndexerError(
                    self._redactor.scrub_text(
                        f"WebDAV PROPFIND failed for space {space.space_id} ({cur_rel!r}): {exc}"
                    )
                ) from exc

            if resp.status_code not in (200, 207):
                raise IndexerError(
                    f"WebDAV PROPFIND for space {space.space_id} ({cur_rel!r}) "
                    f"returned HTTP {resp.status_code}"
                )

            entries = _parse_propfind_xml(resp.content, scope_path)
            for rel, is_self, res in entries:
                if is_self or rel == cur_rel:
                    continue
                if cur_rel and not rel.startswith(cur_rel + "/"):
                    raise IndexerError(
                        f"WebDAV entry {rel!r} outside queried folder {cur_rel!r}"
                    )
                if res.is_dir:
                    if rel not in visited_dirs:
                        visited_dirs.add(rel)
                        queue.append(rel)
                else:
                    files.append(res)

        files.sort(key=lambda r: r.rel_path)
        return files

    def _download_file(
        self,
        space: WebDAVSpaceConfig,
        rel_path: str,
        token: str | None,
    ) -> tuple[bytes, str] | None:
        url = _encode_rel_url(space.root_webdav_url, rel_path, trailing_slash=False)
        headers: dict[str, str] = {}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        try:
            with self._client.stream("GET", url, headers=headers) as resp:
                if resp.status_code != 200:
                    raise IndexerError(
                        f"WebDAV GET for {space.space_id}/{rel_path} "
                        f"returned HTTP {resp.status_code}"
                    )
                cl_hdr = resp.headers.get("Content-Length")
                if cl_hdr:
                    try:
                        if int(cl_hdr) > space.max_file_bytes:
                            return None
                    except ValueError:
                        pass
                chunks: list[bytes] = []
                total = 0
                for part in resp.iter_bytes():
                    total += len(part)
                    if total > space.max_file_bytes:
                        return None
                    chunks.append(part)
                etag = resp.headers.get("ETag", "").strip()
                return b"".join(chunks), etag
        except httpx.HTTPError as exc:
            raise IndexerError(
                self._redactor.scrub_text(
                    f"WebDAV GET failed for {space.space_id}/{rel_path}: {exc}"
                )
            ) from exc

    def index_space(self, space: WebDAVSpaceConfig) -> SpaceIndexStats:
        """Incrementally index one OpenCloud/WebDAV space with strict owner/group ACL tags."""
        started = time.monotonic()
        token = _resolve_webdav_token(space, self._env)
        redactor = self._redactor.with_secrets([token] if token else ())

        stats = SpaceIndexStats(
            space_id=space.space_id,
            source_id=space.source_id,
            owner_principal=space.owner_principal,
            allowed_groups=space.allowed_groups,
        )

        # Upsert source tagged with (space_id, owner_principal, allowed_groups), no creds.
        self._store.upsert_source(
            ContextSource(
                id=space.source_id,
                name=space.name,
                source_type="webdav",
                uri=sanitize_url(space.canonical_files_uri),
                acl_scope=space.acl_scope,
                namespace=space.namespace,
                space_id=space.space_id,
                owner_principal=space.owner_principal,
                allowed_groups=space.allowed_groups,
                metadata={
                    "space_id": space.space_id,
                    "owner_principal": space.owner_principal,
                    "allowed_groups": list(space.allowed_groups),
                    "subpath": space.subpath,
                    "webdav_url": sanitize_url(space.webdav_url),
                },
            )
        )

        # Propagate any space ACL changes atomically across all existing documents
        # and chunks before listing/pruning so revoked groups/owners immediately lose
        # access and deleted files never remain orphaned under stale ACLs.
        stats.documents_acl_updated = self._store.sync_space_acl(
            source_id=space.source_id,
            space_id=space.space_id,
            owner_principal=space.owner_principal,
            allowed_groups=space.allowed_groups,
            namespace=space.namespace,
        )

        admin_acl = space.admin_acl()
        existing_docs = {
            doc.external_id: doc
            for doc in self._store.list_documents(acl=admin_acl, source_id=space.source_id)
        }

        remote_files = self._list_space_files(space, token)
        cfg_hash = space.chunk_config_hash(embed_key=self._embed_key())
        seen_paths: set[str] = set()

        for remote in remote_files:
            rel_path = remote.rel_path
            if not should_index_path(
                rel_path,
                include_globs=space.include_globs,
                exclude_globs=space.exclude_globs,
            ):
                stats.documents_ignored += 1
                continue
            if remote.content_length > space.max_file_bytes:
                stats.documents_ignored += 1
                continue

            stats.documents_scanned += 1
            seen_paths.add(rel_path)

            existing = existing_docs.get(rel_path)
            doc_id = f"{space.source_id}::{rel_path}"
            acl_changed = (
                existing is not None
                and (
                    existing.owner_principal != space.owner_principal
                    or existing.allowed_groups != space.allowed_groups
                    or existing.namespace != space.namespace
                )
            )

            # Fast incremental ETag skip: avoid downloading unchanged files!
            if (
                existing is not None
                and not acl_changed
                and remote.etag
                and existing.metadata.get("etag") == remote.etag
                and existing.metadata.get("chunk_config_hash") == cfg_hash
            ):
                stats.documents_skipped += 1
                continue

            downloaded = self._download_file(space, rel_path, token)
            if downloaded is None:
                stats.documents_ignored += 1
                seen_paths.discard(rel_path)
                continue
            raw_bytes, get_etag = downloaded
            if b"\x00" in raw_bytes:
                stats.documents_ignored += 1
                seen_paths.discard(rel_path)
                continue

            eff_etag = get_etag or remote.etag
            text = raw_bytes.decode("utf-8", errors="replace")
            if not text.strip():
                stats.documents_ignored += 1
                seen_paths.discard(rel_path)
                continue

            content_hash = hashlib.sha256(raw_bytes).hexdigest()
            doc_uri = (
                f"files://{space.space_id}/{space.subpath}/{rel_path}"
                if space.subpath
                else f"files://{space.space_id}/{rel_path}"
            )

            # Content hash unchanged (e.g. server rotated ETag or ACL changed).
            if (
                existing is not None
                and existing.content_hash == content_hash
                and existing.metadata.get("chunk_config_hash") == cfg_hash
            ):
                updated_meta = dict(existing.metadata)
                updated_meta.update(
                    {
                        "etag": eff_etag,
                        "space_id": space.space_id,
                        "owner_principal": space.owner_principal,
                        "allowed_groups": list(space.allowed_groups),
                        "last_modified": remote.last_modified,
                    }
                )
                self._store.upsert_document(
                    ContextDocument(
                        id=doc_id,
                        source_id=space.source_id,
                        external_id=rel_path,
                        title=existing.title,
                        uri=doc_uri,
                        content_hash=content_hash,
                        acl_scope=space.acl_scope,
                        namespace=space.namespace,
                        space_id=space.space_id,
                        owner_principal=space.owner_principal,
                        allowed_groups=space.allowed_groups,
                        metadata=updated_meta,
                    )
                )
                if acl_changed:
                    prior_chunks = self._store.list_chunks(doc_id, acl=admin_acl)
                    if prior_chunks:
                        retagged = [
                            ChunkInput(
                                id=ch.id,
                                chunk_index=ch.chunk_index,
                                content=ch.content,
                                embedding=ch.embedding,
                                token_count=ch.token_count,
                                acl_scope=space.acl_scope,
                                namespace=space.namespace,
                                space_id=space.space_id,
                                owner_principal=space.owner_principal,
                                allowed_groups=space.allowed_groups,
                                metadata={
                                    **ch.metadata,
                                    "space_id": space.space_id,
                                    "owner_principal": space.owner_principal,
                                    "allowed_groups": list(space.allowed_groups),
                                },
                            )
                            for ch in prior_chunks
                        ]
                        self._store.upsert_chunks(doc_id, retagged, replace_existing=False)
                    stats.documents_acl_updated += 1
                else:
                    stats.documents_skipped += 1
                continue

            # Chunk document and reuse embeddings for unchanged chunk hashes.
            chunked = chunk_document(
                rel_path,
                text,
                max_chunk_chars=space.max_chunk_chars,
                chunk_overlap_chars=space.chunk_overlap_chars,
                max_chunk_lines=space.max_chunk_lines,
                chunk_overlap_lines=space.chunk_overlap_lines,
            )
            if not chunked.chunks:
                stats.documents_ignored += 1
                seen_paths.discard(rel_path)
                continue

            prior_embeddings: dict[str, tuple[float, ...]] = {}
            if existing is not None:
                for old_chunk in self._store.list_chunks(doc_id, acl=admin_acl):
                    sha = str(old_chunk.metadata.get("content_sha256", ""))
                    if sha and old_chunk.embedding is not None:
                        prior_embeddings[sha] = old_chunk.embedding

            embeddings_by_idx: dict[int, Sequence[float]] = {}
            to_embed_indices: list[int] = []
            to_embed_texts: list[str] = []
            for ch in chunked.chunks:
                reused = prior_embeddings.get(ch.content_sha256)
                if reused is not None:
                    embeddings_by_idx[ch.chunk_index] = reused
                    stats.chunks_reused += 1
                elif self._embedder is not None:
                    to_embed_indices.append(ch.chunk_index)
                    to_embed_texts.append(ch.content)

            if to_embed_texts and self._embedder is not None:
                try:
                    vectors = self._embedder.embed_texts(to_embed_texts)
                    for idx, vec in zip(to_embed_indices, vectors, strict=True):
                        embeddings_by_idx[idx] = vec
                    stats.chunks_embedded += len(vectors)
                except EmbeddingError as exc:
                    logger.warning(
                        "webdav embedding unavailable for %s/%s; indexing FTS only: %s",
                        space.space_id,
                        rel_path,
                        redactor.scrub_text(str(exc)),
                    )

            self._store.upsert_document(
                ContextDocument(
                    id=doc_id,
                    source_id=space.source_id,
                    external_id=rel_path,
                    title=chunked.title,
                    uri=doc_uri,
                    content_hash=content_hash,
                    acl_scope=space.acl_scope,
                    namespace=space.namespace,
                    space_id=space.space_id,
                    owner_principal=space.owner_principal,
                    allowed_groups=space.allowed_groups,
                    metadata={
                        "path": rel_path,
                        "doc_type": chunked.doc_type,
                        "etag": eff_etag,
                        "last_modified": remote.last_modified,
                        "chunk_config_hash": cfg_hash,
                        "space_id": space.space_id,
                        "owner_principal": space.owner_principal,
                        "allowed_groups": list(space.allowed_groups),
                    },
                )
            )

            chunk_inputs = [
                ChunkInput(
                    id=f"{doc_id}::chunk-{ch.chunk_index}",
                    chunk_index=ch.chunk_index,
                    content=ch.content,
                    embedding=embeddings_by_idx.get(ch.chunk_index),
                    token_count=ch.token_count,
                    acl_scope=space.acl_scope,
                    namespace=space.namespace,
                    space_id=space.space_id,
                    owner_principal=space.owner_principal,
                    allowed_groups=space.allowed_groups,
                    metadata={
                        **ch.metadata,
                        "etag": eff_etag,
                        "space_id": space.space_id,
                        "owner_principal": space.owner_principal,
                        "allowed_groups": list(space.allowed_groups),
                    },
                )
                for ch in chunked.chunks
            ]
            self._store.upsert_chunks(doc_id, chunk_inputs, replace_existing=True)
            stats.documents_indexed += 1
            stats.chunks_written += len(chunk_inputs)

        # Tombstone prune deleted or newly excluded files.
        for old_path, old_doc in existing_docs.items():
            if old_path not in seen_paths and self._store.delete_document(
                old_doc.id, acl=admin_acl
            ):
                stats.documents_deleted += 1

        stats.duration_seconds = time.monotonic() - started
        return stats

    def index_all(self, spaces: Sequence[WebDAVSpaceConfig]) -> WebDAVIndexReport:
        """Incrementally index all configured OpenCloud/WebDAV Spaces."""
        report = WebDAVIndexReport()
        for space in spaces:
            report.spaces.append(self.index_space(space))
        return report
