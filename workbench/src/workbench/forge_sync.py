"""Event-driven GitHub/Forgejo merge ingestion and incremental cursor-backed poll sync.

Combines:
1. Authenticated webhook ingestion verifying ``X-Hub-Signature-256`` (GitHub)
   and ``X-Forgejo-Signature`` / ``X-Gitea-Signature`` (Forgejo) HMAC-SHA256
   signatures with strict idempotent replay deduplication via
   ``forge_webhook_events``.
2. Incremental cursor-backed poll sync reading and advancing ``forge_sync_state``
   so missed webhooks or transient outages are recovered automatically.

Both paths attribute merged pull requests to stories via ``sortie/<change>--<story>``
branches or ``Story: <change>/<story>`` trailers (in PR body or merge commit
message) and record deliveries idempotently in CNPG ``deliveries`` without
modifying any Git YAML files.
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import threading
import time
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable

import httpx
from planlib.forge import (
    BRANCH_PREFIX,
    ForgeError,
    ForgeRateLimitError,
    Forgejo,
    GitHub,
    _inline_merge_commit_message,
    _is_merged,
    _raise_for_forge_error,
    plan_key_of,
    resolve_commit_messages,
    story_trailers,
)

from .config import Config
from .execution_store import ExecutionStore

log = logging.getLogger(__name__)

MAX_WEBHOOK_BODY = 2 * 1024 * 1024
_DEFAULT_RATE_LIMIT_BACKOFF_SECONDS = 300.0
_MAX_RATE_LIMIT_BACKOFF_SECONDS = 3600.0


class WebhookAuthError(Exception):
    """Raised when webhook HMAC verification fails or no secret is configured."""

    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code
        self.message = message


class WebhookPayloadError(Exception):
    """Raised when a webhook payload cannot be parsed."""


def _header(headers: Mapping[str, str], name: str) -> str:
    target = name.lower()
    for k, v in headers.items():
        if k.lower() == target:
            return v.strip()
    return ""


def sign_github_webhook(secret: str, raw_body: bytes) -> str:
    """Compute a GitHub ``X-Hub-Signature-256`` header value."""
    digest = hmac.new(secret.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()
    return f"sha256={digest}"


def sign_forgejo_webhook(secret: str, raw_body: bytes) -> str:
    """Compute a Forgejo ``X-Forgejo-Signature`` hex digest header value."""
    return hmac.new(secret.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()


def verify_webhook_signature(
    raw_body: bytes,
    headers: Mapping[str, str],
    secret: str,
    *,
    forge_hint: str = "",
) -> str:
    """Verify GitHub ``X-Hub-Signature-256`` and/or Forgejo ``X-Forgejo-Signature`` HMAC.

    Returns the detected forge kind (``"github"`` or ``"forgejo"``).
    Raises :class:`WebhookAuthError` if the secret is unconfigured, no
    signature header is provided, or any provided signature header is invalid.
    """
    if not secret:
        raise WebhookAuthError("webhook_not_configured", "forge webhook secret is not configured")

    expected = hmac.new(secret.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()
    hub_sig = _header(headers, "X-Hub-Signature-256")
    forgejo_sig = _header(headers, "X-Forgejo-Signature") or _header(headers, "X-Gitea-Signature")

    if not hub_sig and not forgejo_sig:
        raise WebhookAuthError("missing_signature", "missing X-Hub-Signature-256 or X-Forgejo-Signature header")

    if hub_sig:
        if not hub_sig.lower().startswith("sha256="):
            raise WebhookAuthError("invalid_signature", "X-Hub-Signature-256 must start with sha256=")
        got_hub = hub_sig[7:].strip().lower()
        if not got_hub or not hmac.compare_digest(got_hub, expected):
            raise WebhookAuthError("invalid_signature", "X-Hub-Signature-256 verification failed")

    if forgejo_sig:
        raw_sig = forgejo_sig[7:].strip().lower() if forgejo_sig.lower().startswith("sha256=") else forgejo_sig.lower()
        if not raw_sig or not hmac.compare_digest(raw_sig, expected):
            raise WebhookAuthError("invalid_signature", "X-Forgejo-Signature verification failed")

    hint = forge_hint.strip().lower()
    if hint in ("github", "forgejo"):
        return hint
    if (
        forgejo_sig
        or _header(headers, "X-Forgejo-Event")
        or _header(headers, "X-Forgejo-Delivery")
        or _header(headers, "X-Gitea-Event")
        or _header(headers, "X-Gitea-Delivery")
    ):
        return "forgejo"
    return "github"


def extract_pr_story_attributions(
    pr: dict[str, Any],
    repository: str,
    *,
    commit_message: str = "",
    delivered_by_map: Mapping[str, set[str]] | None = None,
) -> list[tuple[str, str]]:
    """Return deduplicated ``[(plan_key, attribution), ...]`` for a merged PR.

    Checks in order:
    1. ``sortie/<change>--<story>`` head branch name (``attribution="branch"``)
    2. ``Story: <change>/<story>`` trailers in PR body or merge commit message (``attribution="trailer"``)
    3. Explicit ``delivered_by`` mapping matching ``owner/repo#number`` (``attribution="delivered_by"``)
    """
    if not _is_merged(pr):
        return []

    found: dict[str, str] = {}

    head = pr.get("head")
    head_branch = str(head.get("ref") or "").strip() if isinstance(head, dict) else ""
    if head_branch.startswith(BRANCH_PREFIX):
        key = plan_key_of(head_branch[len(BRANCH_PREFIX):])
        if key:
            found.setdefault(key.lower(), "branch")

    for key in story_trailers(pr.get("body")):
        found.setdefault(key.lower(), "trailer")

    inline_msg = _inline_merge_commit_message(pr)
    if inline_msg:
        for key in story_trailers(inline_msg):
            found.setdefault(key.lower(), "trailer")

    if commit_message:
        for key in story_trailers(commit_message):
            found.setdefault(key.lower(), "trailer")

    number = pr.get("number")
    if delivered_by_map and isinstance(number, int) and number > 0:
        ref = f"{repository}#{number}"
        for key in sorted(delivered_by_map.get(ref) or ()):
            found.setdefault(key.lower(), "delivered_by")

    return list(found.items())


def _pr_timestamp(pr: dict[str, Any]) -> str:
    for field in ("updated_at", "merged_at", "closed_at"):
        val = pr.get(field)
        if isinstance(val, str) and val.strip():
            return val.strip()
    return ""


def _ts_order_key(ts: str) -> tuple[int, float, str]:
    """Return a UTC-normalized sort/comparison key for RFC3339/ISO-8601 timestamps."""
    text = ts.strip()
    if not text:
        return (0, 0.0, "")
    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return (1, dt.timestamp(), text)
    except ValueError:
        return (0, 0.0, text)


def _ts_compare(left: str, right: str) -> int:
    """Compare two timestamps: -1 if left < right, 0 if equal, 1 if left > right."""
    lk, rk = _ts_order_key(left), _ts_order_key(right)
    if lk[0] == 1 and rk[0] == 1:
        if lk[1] < rk[1]:
            return -1
        if lk[1] > rk[1]:
            return 1
        return 0
    if left < right:
        return -1
    if left > right:
        return 1
    return 0


@dataclass
class IncrementalGitHub(GitHub):
    """GitHub forge client with cursor-aware incremental closed-PR pagination."""

    def pulls_since(self, repo: str, since: str = "") -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        url: str | None = f"/repos/{repo}/pulls"
        query: dict[str, str] | None = {
            "state": "closed",
            "sort": "updated",
            "direction": "desc",
            "per_page": "100",
        }
        with self._client() as c:
            while url:
                try:
                    r = c.get(url, params=query)
                except httpx.HTTPError as exc:
                    raise ForgeError(f"GitHub is unreachable: {exc or type(exc).__name__}") from exc
                if r.status_code >= 400:
                    _raise_for_forge_error("GitHub", r, f"/repos/{repo}/pulls")
                body = r.json()
                if not isinstance(body, list):
                    raise ForgeError(f"GitHub answered /repos/{repo}/pulls with no list")
                items = [p for p in body if isinstance(p, dict)]
                if not items:
                    break
                reached_cursor = False
                for p in items:
                    ts = _pr_timestamp(p)
                    if since and ts and _ts_compare(ts, since) < 0:
                        reached_cursor = True
                        break
                    out.append(p)
                if reached_cursor:
                    break
                url = r.links.get("next", {}).get("url")
                query = None
        return out


@dataclass
class IncrementalForgejo(Forgejo):
    """Forgejo forge client with cursor-aware incremental closed-PR pagination."""

    def pulls_since(self, repo: str, since: str = "") -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        path = f"/repos/{repo}/pulls"
        page = 1
        prev_items: list[dict[str, Any]] | None = None
        with self._client() as c:
            while True:
                query = {
                    "state": "closed",
                    "sort": "recentupdate",
                    "limit": str(self.page_size),
                    "page": str(page),
                }
                try:
                    r = c.get(path, params=query)
                except httpx.HTTPError as exc:
                    raise ForgeError(f"Forgejo is unreachable: {exc or type(exc).__name__}") from exc
                if r.status_code >= 400:
                    _raise_for_forge_error("Forgejo", r, path)
                body = r.json()
                if not isinstance(body, list):
                    raise ForgeError(f"Forgejo answered {path} with no list")
                items = [p for p in body if isinstance(p, dict)]
                if not items or (prev_items is not None and items == prev_items):
                    break
                prev_items = items
                reached_cursor = False
                for p in items:
                    ts = _pr_timestamp(p)
                    if since and ts and _ts_compare(ts, since) < 0:
                        reached_cursor = True
                        break
                    out.append(p)
                if reached_cursor or len(body) < self.page_size:
                    break
                page += 1
        return out


def build_forge_client(config: Config) -> tuple[str, IncrementalGitHub | IncrementalForgejo]:
    """Build the configured GitHub or Forgejo client from :class:`Config`."""
    kind = (config.forge_kind or "").strip().lower()
    url = (config.forge_url or "").strip()
    token = config.forge_token or config.github_token
    if kind == "forgejo" or (not kind and url and "github.com" not in url.lower()):
        if not url:
            raise ForgeError("WORKBENCH_FORGE_KIND=forgejo requires WORKBENCH_FORGE_URL")
        return "forgejo", IncrementalForgejo(api_url=url, token=token)
    api_url = (url if kind == "github" else "") or config.github_api_url or "https://api.github.com"
    return "github", IncrementalGitHub(token=token, api_url=api_url)


class ForgeSyncService:
    """Handles GitHub/Forgejo merge webhooks and incremental cursor-backed polling."""

    def __init__(
        self,
        store: ExecutionStore,
        *,
        config: Config,
        forge: Any | None = None,
        forge_kind: str | None = None,
        delivered_by_provider: Callable[[], dict[str, set[str]]] | None = None,
        project_for_plan_key: Callable[[str, str], str] | None = None,
        on_deliveries_changed: Callable[[set[str]], None] | None = None,
        clock: Callable[[], float] = time.time,
    ):
        self.store = store
        self.config = config
        self._forge = forge
        self._forge_kind = (forge_kind or config.forge_kind or "").strip().lower()
        self._delivered_by_provider = delivered_by_provider or (lambda: {})
        self._project_for_plan_key = project_for_plan_key or (lambda _k, _r: "")
        self._on_deliveries_changed = on_deliveries_changed or (lambda _keys: None)
        self.clock = clock
        self._rate_limit_lock = threading.Lock()
        self._rate_limit_until: dict[str, float] = {}
        self._consecutive_rate_limits: dict[str, int] = {}

    def rate_limit_remaining(self, forge_kind: str | None = None) -> float:
        """Return seconds remaining in rate-limit backoff (0.0 when not backed off)."""
        now = self.clock()
        with self._rate_limit_lock:
            if forge_kind:
                until = self._rate_limit_until.get(forge_kind.strip().lower(), 0.0)
                return max(0.0, until - now)
            if not self._rate_limit_until:
                return 0.0
            return max(0.0, max(self._rate_limit_until.values()) - now)

    def _record_rate_limit(
        self,
        forge_kind: str,
        repository: str,
        exc: ForgeRateLimitError,
        now: float,
    ) -> float:
        kind = forge_kind.strip().lower()
        with self._rate_limit_lock:
            streak = self._consecutive_rate_limits.get(kind, 0) + 1
            self._consecutive_rate_limits[kind] = streak
            if exc.retry_after is not None and exc.retry_after > 0:
                delay = exc.retry_after
            elif exc.reset_at is not None and exc.reset_at > now:
                delay = exc.reset_at - now
            else:
                delay = _DEFAULT_RATE_LIMIT_BACKOFF_SECONDS * (2 ** (streak - 1))
            delay = max(1.0, min(float(delay), _MAX_RATE_LIMIT_BACKOFF_SECONDS))
            deadline = max(self._rate_limit_until.get(kind, 0.0), now + delay)
            self._rate_limit_until[kind] = deadline
        remaining = deadline - now
        log.warning(
            "forge %s rate-limited on %s; backing off for %.0fs (until %.0f): %s",
            kind,
            repository,
            remaining,
            deadline,
            exc,
        )
        return remaining

    def _clear_rate_limit(self, forge_kind: str) -> None:
        kind = forge_kind.strip().lower()
        with self._rate_limit_lock:
            self._rate_limit_until.pop(kind, None)
            self._consecutive_rate_limits.pop(kind, None)

    def _get_forge(self) -> tuple[str, Any]:
        if self._forge is not None:
            kind = self._forge_kind
            if kind not in ("github", "forgejo"):
                kind = "forgejo" if isinstance(self._forge, Forgejo) else "github"
            return kind, self._forge
        return build_forge_client(self.config)

    def configured_repositories(self) -> list[str]:
        repos = set(self.config.plan_repositories.values())
        if self.config.plan_default_repository:
            repos.add(self.config.plan_default_repository)
        return sorted(r for r in repos if "/" in r)

    def handle_webhook(
        self,
        raw_body: bytes,
        headers: Mapping[str, str],
        *,
        forge_hint: str = "",
    ) -> dict[str, Any]:
        """Authenticate, deduplicate, and ingest a GitHub or Forgejo webhook."""
        forge_kind = verify_webhook_signature(
            raw_body,
            headers,
            self.config.forge_webhook_secret,
            forge_hint=forge_hint,
        )
        try:
            payload = json.loads(raw_body.decode("utf-8"))
        except (UnicodeDecodeError, ValueError) as exc:
            raise WebhookPayloadError(f"invalid JSON payload: {exc}") from exc
        if not isinstance(payload, dict):
            raise WebhookPayloadError("webhook payload must be a JSON object")

        event_type = (
            _header(headers, "X-Forgejo-Event")
            or _header(headers, "X-Gitea-Event")
            or _header(headers, "X-GitHub-Event")
            or ("pull_request" if isinstance(payload.get("pull_request"), dict) else "")
        ).lower()
        body_sha = hashlib.sha256(raw_body).hexdigest()
        delivery_id = (
            _header(headers, "X-Forgejo-Delivery")
            or _header(headers, "X-Gitea-Delivery")
            or _header(headers, "X-GitHub-Delivery")
            or f"sha256:{body_sha}"
        )

        repo_obj = payload.get("repository")
        repository = str(repo_obj.get("full_name") or "").strip() if isinstance(repo_obj, dict) else ""

        is_new = self.store.record_webhook_event(
            forge_kind,
            delivery_id,
            event_type=event_type,
            repository=repository,
            payload_sha256=body_sha,
        )
        if not is_new:
            return {
                "status": "duplicate",
                "replayed": True,
                "forge": forge_kind,
                "delivery_id": delivery_id,
                "repository": repository,
                "recorded": [],
                "created_count": 0,
            }

        if event_type and event_type != "pull_request":
            return {
                "status": "ignored",
                "replayed": False,
                "forge": forge_kind,
                "delivery_id": delivery_id,
                "repository": repository,
                "reason": f"event {event_type!r} is not pull_request",
                "recorded": [],
                "created_count": 0,
            }

        pr = payload.get("pull_request")
        action = str(payload.get("action") or "").strip().lower()
        if not isinstance(pr, dict):
            return {
                "status": "ignored",
                "replayed": False,
                "forge": forge_kind,
                "delivery_id": delivery_id,
                "repository": repository,
                "reason": "payload has no pull_request object",
                "recorded": [],
                "created_count": 0,
            }
        if action not in ("closed", "merged", "") or not _is_merged(pr):
            return {
                "status": "ignored",
                "replayed": False,
                "forge": forge_kind,
                "delivery_id": delivery_id,
                "repository": repository,
                "reason": "pull request is not merged",
                "recorded": [],
                "created_count": 0,
            }

        if not repository:
            base_repo = (pr.get("base") or {}).get("repo") if isinstance(pr.get("base"), dict) else None
            if isinstance(base_repo, dict):
                repository = str(base_repo.get("full_name") or "").strip()
        if "/" not in repository:
            raise WebhookPayloadError("merged pull_request payload is missing repository.full_name")

        pr_number = pr.get("number")
        if not isinstance(pr_number, int) or pr_number <= 0:
            raise WebhookPayloadError("merged pull_request payload has invalid pull_request.number")

        commit_msg = ""
        sha = str(pr.get("merge_commit_sha") or "").strip()
        can_read_commit = (
            self._forge is not None
            or bool(self.config.forge_url or self.config.forge_token or self.config.github_token)
        )
        if sha and not _inline_merge_commit_message(pr) and can_read_commit:
            try:
                _kind, forge_client = self._get_forge()
                reader = getattr(forge_client, "commit_message", None)
                if callable(reader):
                    commit_msg = reader(repository, sha) or ""
            except ForgeError as exc:
                log.warning("could not fetch merge commit %s@%s during webhook: %s", repository, sha, exc)

        attributions = extract_pr_story_attributions(
            pr,
            repository,
            commit_message=commit_msg,
            delivered_by_map=self._delivered_by_provider(),
        )
        now = self.clock()
        recorded: list[dict[str, Any]] = []
        created_keys: set[str] = set()
        head_branch = str((pr.get("head") or {}).get("ref") or "").strip() if isinstance(pr.get("head"), dict) else ""
        pr_url = str(pr.get("html_url") or pr.get("url") or "").strip()
        pr_title = str(pr.get("title") or "").strip()
        merged_at = str(pr.get("merged_at") or "").strip()

        for plan_key, attribution in attributions:
            proj = self._project_for_plan_key(plan_key, repository)
            rec, created = self.store.record_delivery(
                plan_key=plan_key,
                repository=repository,
                pr_number=pr_number,
                attribution=attribution,
                source="webhook",
                forge_kind=forge_kind,
                project=proj,
                pr_url=pr_url,
                pr_title=pr_title,
                head_branch=head_branch,
                merge_commit_sha=sha,
                delivery_id=delivery_id,
                merged_at=merged_at,
                metadata={"event_type": event_type or "pull_request", "action": action},
            )
            recorded.append(rec)
            if created:
                created_keys.add(plan_key)

        # Record webhook activity in forge_sync_state WITHOUT advancing the
        # incremental poll cursor (cursor_updated_at / last_pr_number): a single
        # webhook does not prove earlier PRs were delivered, so poll recovery
        # must still scan down to its own cursor to catch missed webhooks.
        self.store.update_sync_state(
            forge_kind,
            repository,
            last_delivery_id=delivery_id,
            last_webhook_at=now,
            synced_delta=len(created_keys),
        )

        if created_keys:
            self._on_deliveries_changed(created_keys)

        return {
            "status": "recorded" if created_keys else "processed",
            "replayed": False,
            "forge": forge_kind,
            "delivery_id": delivery_id,
            "repository": repository,
            "pr_number": pr_number,
            "recorded": recorded,
            "created_count": len(created_keys),
        }

    def poll_repository(
        self,
        repository: str,
        *,
        forge: Any | None = None,
        forge_kind: str | None = None,
        ignore_backoff: bool = False,
    ) -> dict[str, Any]:
        """Incrementally sync merged PRs for ``repository`` using ``forge_sync_state``."""
        if forge is not None:
            kind = (forge_kind or self._forge_kind or ("forgejo" if isinstance(forge, Forgejo) else "github")).lower()
            client = forge
        else:
            kind, client = self._get_forge()
            if forge_kind:
                kind = forge_kind.strip().lower()

        now = self.clock()
        if not ignore_backoff:
            backoff_remaining = self.rate_limit_remaining(kind)
            if backoff_remaining > 0:
                log.debug(
                    "skipping forge poll for %s (%s): rate-limit backoff %.0fs remaining",
                    repository,
                    kind,
                    backoff_remaining,
                )
                return {
                    "forge": kind,
                    "repository": repository,
                    "checked_pulls": 0,
                    "recorded": [],
                    "created_count": 0,
                    "skipped": True,
                    "rate_limited": True,
                    "retry_after": round(backoff_remaining, 1),
                }

        state = self.store.get_sync_state(kind, repository)
        cursor_ts = (state or {}).get("cursor_updated_at") or ""
        last_pr = int((state or {}).get("last_pr_number") or 0)

        try:
            pulls_since = getattr(client, "pulls_since", None)
            if callable(pulls_since):
                pulls = pulls_since(repository, cursor_ts)
            else:
                pulls = client.pulls(repository)
        except ForgeError as exc:
            if isinstance(exc, ForgeRateLimitError):
                self._record_rate_limit(kind, repository, exc, now)
            self.store.update_sync_state(kind, repository, last_poll_at=now, last_error=str(exc))
            raise

        candidates: list[tuple[str, int, dict[str, Any]]] = []
        for pr in pulls:
            if not isinstance(pr, dict) or not _is_merged(pr):
                continue
            num = pr.get("number")
            if not isinstance(num, int) or num <= 0:
                continue
            ts = _pr_timestamp(pr)
            if cursor_ts:
                if ts:
                    cmp = _ts_compare(ts, cursor_ts)
                    if cmp < 0:
                        continue
                    if cmp == 0 and num <= last_pr:
                        continue
                elif num <= last_pr:
                    continue
            elif last_pr and not ts and num <= last_pr:
                continue
            candidates.append((ts, num, pr))

        # Process oldest-to-newest so partial failures never skip earlier PRs.
        candidates.sort(key=lambda item: (_ts_order_key(item[0]), item[1]))

        delivered_by_map = self._delivered_by_provider()
        needed_shas = [
            sha
            for _ts, _num, pr in candidates
            if (sha := str(pr.get("merge_commit_sha") or "").strip())
            and not _inline_merge_commit_message(pr)
        ]
        commit_msgs: dict[str, str] = {}
        batch_error: ForgeError | None = None
        if needed_shas:
            try:
                commit_msgs = resolve_commit_messages(
                    client,
                    repository,
                    needed_shas,
                    partial_out=commit_msgs,
                )
            except ForgeError as exc:
                batch_error = exc
                if isinstance(exc, ForgeRateLimitError):
                    self._record_rate_limit(kind, repository, exc, now)

        recorded: list[dict[str, Any]] = []
        created_keys: set[str] = set()
        max_ts = cursor_ts
        max_pr = last_pr

        for ts, num, pr in candidates:
            sha = str(pr.get("merge_commit_sha") or "").strip()
            needs_commit = bool(sha and not _inline_merge_commit_message(pr))
            if needs_commit and batch_error is not None and sha not in commit_msgs:
                # Persist progress made so far without skipping this unresolved PR.
                self.store.update_sync_state(
                    kind,
                    repository,
                    cursor_updated_at=max_ts or None,
                    last_pr_number=max_pr if max_pr else None,
                    last_poll_at=now,
                    last_error=str(batch_error),
                    synced_delta=len(created_keys),
                )
                if created_keys:
                    self._on_deliveries_changed(created_keys)
                raise batch_error
            commit_msg = commit_msgs.get(sha, "") if needs_commit else ""

            attributions = extract_pr_story_attributions(
                pr,
                repository,
                commit_message=commit_msg,
                delivered_by_map=delivered_by_map,
            )
            head_branch = str((pr.get("head") or {}).get("ref") or "").strip() if isinstance(pr.get("head"), dict) else ""
            pr_url = str(pr.get("html_url") or pr.get("url") or "").strip()
            pr_title = str(pr.get("title") or "").strip()
            merged_at = str(pr.get("merged_at") or "").strip()

            for plan_key, attribution in attributions:
                proj = self._project_for_plan_key(plan_key, repository)
                rec, created = self.store.record_delivery(
                    plan_key=plan_key,
                    repository=repository,
                    pr_number=num,
                    attribution=attribution,
                    source="poll",
                    forge_kind=kind,
                    project=proj,
                    pr_url=pr_url,
                    pr_title=pr_title,
                    head_branch=head_branch,
                    merge_commit_sha=sha,
                    merged_at=merged_at,
                )
                recorded.append(rec)
                if created:
                    created_keys.add(plan_key)

            if ts:
                if not max_ts or _ts_compare(ts, max_ts) > 0:
                    max_ts = ts
                    max_pr = num
                elif _ts_compare(ts, max_ts) == 0 and num > max_pr:
                    max_pr = num
            elif not max_ts and num > max_pr:
                max_pr = num

        if batch_error is not None:
            self.store.update_sync_state(
                kind,
                repository,
                cursor_updated_at=max_ts or None,
                last_pr_number=max_pr if max_pr else None,
                last_poll_at=now,
                last_error=str(batch_error),
                synced_delta=len(created_keys),
            )
            if created_keys:
                self._on_deliveries_changed(created_keys)
            raise batch_error

        self._clear_rate_limit(kind)
        sync_state = self.store.update_sync_state(
            kind,
            repository,
            cursor_updated_at=max_ts or None,
            last_pr_number=max_pr if max_pr else None,
            last_poll_at=now,
            last_error="",
            synced_delta=len(created_keys),
        )

        if created_keys:
            self._on_deliveries_changed(created_keys)

        return {
            "forge": kind,
            "repository": repository,
            "checked_pulls": len(candidates),
            "recorded": recorded,
            "created_count": len(created_keys),
            "sync_state": sync_state,
        }

    def poll_all(self, repositories: list[str] | None = None) -> list[dict[str, Any]]:
        """Run incremental poll sync across all configured (or specified) repositories."""
        repos = repositories if repositories is not None else self.configured_repositories()
        results: list[dict[str, Any]] = []
        for repo in repos:
            try:
                results.append(self.poll_repository(repo))
            except ForgeRateLimitError as exc:
                results.append(
                    {
                        "repository": repo,
                        "error": str(exc),
                        "rate_limited": True,
                        "retry_after": round(self.rate_limit_remaining(), 1),
                        "created_count": 0,
                        "recorded": [],
                    }
                )
            except ForgeError as exc:
                log.warning("forge poll failed for %s: %s", repo, exc)
                results.append({"repository": repo, "error": str(exc), "created_count": 0, "recorded": []})
        return results

    def _next_poll_delay(self, interval: float) -> float:
        base = max(1.0, float(interval))
        try:
            kind, _client = self._get_forge()
        except ForgeError:
            kind = self._forge_kind or None
        remaining = self.rate_limit_remaining(kind)
        return max(base, remaining)

    async def poll_loop(self, interval: float, stop: asyncio.Event) -> None:
        """Background incremental poll loop recovering any missed webhook deliveries."""
        while not stop.is_set():
            repos = self.configured_repositories()
            if repos:
                try:
                    await asyncio.to_thread(self.poll_all, repos)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    log.exception("forge poll loop iteration failed")
            wait_seconds = self._next_poll_delay(interval)
            try:
                await asyncio.wait_for(stop.wait(), timeout=wait_seconds)
            except TimeoutError:
                pass
