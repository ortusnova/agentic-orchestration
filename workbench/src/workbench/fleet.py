"""What each worker host is doing and what waits on it
(agent-platform/run-supervision).

The workbench reads the state of every Sortie it knows: p1's, and any
other, such as taichi's homelab Sortie. A Sortie that runs its agents on
its own host (environment kind smolvm) is one worker; one that hands jobs
to worker daemons (kind remote) lists its workers in ``workers``. From
those states this module builds the fleet document: per worker its
capacity and use, its agent slots as lanes, its jobs with their phase and
the step they report, what waits on it and why, the machines no Sortie
started, and every open pull request of a story with what it waits on.

Everything here is computed from the states alone; nothing here writes.
Fields Sortie may not serve yet are read where they are and skipped where
they are not, so an older Sortie still gives slots, jobs and holds.
"""

from __future__ import annotations

import re
import time
from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any, Iterable

from .egress import (
    VALID_QUOTA_CONFIDENCE,
    _as_int,
    _as_opt_float,
    _confidence_for_samples,
    extract_billing_modes,
    extract_subscription_quotas,
    match_subscription_quota,
    merge_billing_modes,
    normalize_billing_mode,
    normalize_usage_subjects,
)
from .leases import clock, expired_text, waiting_text
from .timeline import past_runs, project

PHASES = ("build", "review", "fix", "live_proof", "deploy")
PHASE_TEXT = {"build": "build", "review": "review", "fix": "fix", "live_proof": "live proof", "deploy": "deploy"}
# How long a job of each phase is expected to run when Sortie gives no
# estimate, in seconds: the length of its box in the lanes.
PHASE_ESTIMATE = {"build": 3600.0, "review": 900.0, "fix": 1800.0, "live_proof": 2700.0, "deploy": 900.0}
# A pull request that waits on nothing for this long is stuck: nothing merges it.
READY_STUCK_SECONDS = 600.0

# What a pull request may wait on, and its words.
PULL_WAITS = {"review": "its review", "ci": "CI", "conflict": "a merge conflict", "live_proof": "a live proof",
              "person": "a person", "none": "nothing: ready to merge"}

# The reaction kinds that make a run a fix, and what the pull request then waits on.
_FIX_REACTIONS = {"ci_failure": "ci", "ci": "ci", "review_comments": "review", "review": "review",
                  "conflict": "conflict", "merge_conflict": "conflict"}


def ts(v: Any) -> float | None:
    """A time in Unix seconds, from seconds, milliseconds or an ISO string."""
    if isinstance(v, bool) or v is None:
        return None
    if isinstance(v, (int, float)):
        return float(v) / 1000 if v > 1e10 else float(v)
    if isinstance(v, str) and v.strip():
        try:
            t = datetime.fromisoformat(v.strip().replace("Z", "+00:00")).timestamp()
        except ValueError:
            return None
        # Go's zero time is no time.
        return t if t > 0 else None
    return None


def _words(code: str | None) -> str:
    return (code or "").replace("_", " ").strip()


def phase_of(entry: dict[str, Any]) -> str:
    """A run's phase: Sortie's, the job's own, or read from its rule and reaction."""
    for v in (entry.get("phase"), (entry.get("step") or {}).get("phase") if isinstance(entry.get("step"), dict) else None):
        if isinstance(v, str) and v.strip():
            p = v.strip().lower().replace(" ", "_").replace("-", "_")
            if p in PHASES:
                return p
    if entry.get("reaction_kind"):
        return "fix"
    rule = " ".join(str(x or "") for x in (entry.get("rule_name"), (entry.get("stage_position") or {}).get("current"))).lower()
    for word, phase in (("proof", "live_proof"), ("deploy", "deploy"), ("fix", "fix"), ("review", "review")):
        if word in rule:
            return phase
    return "build"


def run_phases(states: Iterable[dict[str, Any] | None]) -> dict[str, str]:
    """The phase of each issue's run, by tracker identifier: one that runs,
    or that waits to run again after a retry or a budget hold."""
    out: dict[str, str] = {}
    for state in states:
        for key in ("running", "retrying", "budget_exhausted"):
            for r in (state or {}).get(key) or []:
                if isinstance(r, dict) and r.get("issue_identifier"):
                    out.setdefault(r["issue_identifier"], phase_of(r))
    return out


def merge_waits(states: Iterable[dict[str, Any] | None]) -> set[str]:
    """The issues whose pull request Sortie's merge watch holds: their
    review passed, and Sortie merges them once what is left passes."""
    return {p["issue_identifier"] for state in states for p in (state or {}).get("pending_reactions") or []
            if isinstance(p, dict) and p.get("kind") == "merge" and p.get("issue_identifier")}


def step_of(entry: dict[str, Any]) -> tuple[str | None, float | None]:
    """The step the job reports, and when it reported it."""
    step = entry.get("step")
    if isinstance(step, dict):
        name = step.get("name") or step.get("step")
        return (name.strip() if isinstance(name, str) and name.strip() else None), ts(step.get("at") or step.get("step_at"))
    if isinstance(step, str) and step.strip():
        return step.strip(), ts(entry.get("step_at"))
    return None, None


def _size(v: Any) -> dict[str, float] | None:
    if not isinstance(v, dict):
        return None
    out = {}
    for k in ("cpu", "mem_gib", "disk_gib"):
        x = v.get(k)
        if isinstance(x, (int, float)) and not isinstance(x, bool):
            out[k] = float(x)
    return out or None


def _sum(a: dict[str, float] | None, b: dict[str, float] | None) -> dict[str, float] | None:
    if a is None or b is None:
        return None
    return {k: a.get(k, 0.0) + b.get(k, 0.0) for k in ("cpu", "mem_gib", "disk_gib")}


def _plural(n: int, one: str, many: str | None = None) -> str:
    return f"{n} {one if n == 1 else (many or one + 's')}"


def _ago(seconds: float | None) -> str:
    if seconds is None:
        return "for an unknown time"
    s = max(0, int(seconds))
    if s < 90:
        return f"{s} s"
    if s < 5400:
        return f"{round(s / 60)} min"
    if s < 172800:
        return f"{s / 3600:.1f} h"
    return f"{round(s / 86400)} d"


class _Stories:
    """The project's stories, by tracker identifier."""

    def __init__(self, nodes: Iterable[dict[str, Any]]):
        self.by_ident: dict[str, dict[str, Any]] = {}
        for n in nodes:
            ident = (n.get("tracker") or {}).get("identifier")
            if n.get("kind") == "story" and ident:
                self.by_ident[ident] = n

    def ref(self, ident: str | None, title: str | None = None) -> dict[str, Any]:
        n = self.by_ident.get(ident or "")
        key = n["plan_key"] if n else None
        return {"identifier": ident, "key": key, "label": key.split("/", 1)[-1] if key else ident,
                "title": (n or {}).get("title") or title or ident}

    def ours(self, ident: str | None) -> bool:
        return bool(ident) and ident in self.by_ident


def _pull(entry: dict[str, Any] | None) -> dict[str, Any] | None:
    pr = (entry or {}).get("pull_request")
    if not isinstance(pr, dict) or not pr.get("number"):
        return None
    return {"number": pr.get("number"), "repository": pr.get("repository") or None, "url": pr.get("url") or None}


class _Worker:
    def __init__(self, name: str, sortie: str, *, slots: int | None, used: dict | None = None, free: dict | None = None,
                 capacity: dict | None = None, last_seen: float | None = None, unmanaged: list | None = None,
                 capabilities: list[str] | None = None, remote: bool = False, gone: bool = False):
        self.name = name
        self.sortie = sortie
        self.slots = slots
        self.used = used
        self.capacity = capacity or _sum(used, free)
        self.last_seen = last_seen
        self.unmanaged = unmanaged or []
        self.capabilities = capabilities or []
        self.remote = remote
        self.gone = gone
        self.jobs: list[dict[str, Any]] = []
        self.stuck: list[dict[str, Any]] = []
        self.waits: list[dict[str, Any]] = []
        self.reasons: list[dict[str, Any]] = []
        self.draining: dict[str, Any] | None = None
        # Its Sortie's cap on agents at once, every worker's together:
        # {"limit", "running"}, or None when the Sortie does not report it.
        self.cap: dict[str, int] | None = None
        # Whether its Sortie serves its use, its unmanaged machines and its jobs' steps.
        self.known = {"use": used is not None, "unmanaged": unmanaged is not None, "steps": True}


# The Sortie state fields the view reads that an older Sortie may not
# serve, and what the view cannot show without each.
MISSING_TEXT = {
    "host": "its host's capacity and use, and the machines it did not start",
    "workers[].declaration.used": "each worker's use of its capacity",
    "workers[].declaration.unmanaged": "the machines on each worker that no Sortie started",
    "running[].step": "the step each job reports",
    "waits": "what waits on a worker beyond its slot holds and queue",
    "pulls": "what each open pull request waits on, beyond those of running or parked stories",
}


def missing_fields(state: dict[str, Any]) -> list[dict[str, str]]:
    """The fields of MISSING_TEXT this Sortie's state lacks: the view says
    so plainly instead of showing them as empty."""
    out = []
    remote = state.get("workers")
    listed = remote.get("workers") if isinstance(remote, dict) and isinstance(remote.get("workers"), list) else []
    if listed:
        decls = [(w, w.get("declaration") or {}) for w in listed if isinstance(w, dict)]
        if any("used" not in d for _, d in decls):
            out.append("workers[].declaration.used")
        if any("unmanaged" not in d and "unmanaged" not in w for w, d in decls):
            out.append("workers[].declaration.unmanaged")
    elif not isinstance(state.get("host"), dict):
        out.append("host")
    running = [r for r in state.get("running") or [] if isinstance(r, dict)]
    leases = [x for x in (remote.get("leases") or []) if isinstance(x, dict)] if isinstance(remote, dict) else []
    # Sortie serves a job's step only from a worker daemon's heartbeat
    # (kind remote): on its own host there is no step to serve.
    if listed and running and not any("step" in r for r in running) and not any("step" in x for x in leases):
        out.append("running[].step")
    for key in ("waits", "pulls"):
        if key not in state:
            out.append(key)
    return [{"field": f, "text": MISSING_TEXT[f]} for f in out]


def _workers_of(name: str, state: dict[str, Any], now: float) -> list[_Worker]:
    """The worker hosts one Sortie's state names: those of kind remote, or
    the Sortie's own host."""
    remote = state.get("workers")
    if isinstance(remote, dict) and isinstance(remote.get("workers"), list):
        out = []
        for w in remote["workers"]:
            d = w.get("declaration") or {}
            caps = [c for c in [d.get("os"), d.get("arch"), "kvm" if d.get("kvm") else None,
                                "nested" if d.get("nested") else None, *(d.get("backends") or [])] if c]
            out.append(_Worker(w.get("id") or "worker", name, slots=d.get("run_slots"), used=_size(d.get("used")),
                               free=_size(d.get("free")), last_seen=ts(w.get("last_check_in")),
                               unmanaged=d.get("unmanaged", w.get("unmanaged")), capabilities=caps, remote=True,
                               gone=bool(w.get("gone"))))
        if out:
            return out
    host = state.get("host") if isinstance(state.get("host"), dict) else {}
    cap = ((state.get("config") or {}).get("agent") or {}).get("max_concurrent_agents")
    return [_Worker(host.get("name") or name, name, slots=cap if isinstance(cap, int) and cap > 0 else None,
                    used=_size(host.get("used")), free=_size(host.get("free")), capacity=_size(host.get("capacity")),
                    last_seen=ts(state.get("generated_at")) or now, unmanaged=host.get("unmanaged"))]


def _cap_of(state: dict[str, Any], running: list[dict[str, Any]]) -> dict[str, int] | None:
    """A Sortie's cap on agents at once and how many run now, every
    project's and worker's together, as its dispatch counts them."""
    limit = ((state.get("config") or {}).get("agent") or {}).get("max_concurrent_agents")
    if not isinstance(limit, int) or isinstance(limit, bool) or limit <= 0:
        return None
    return {"limit": limit, "running": len(running)}


def _cap_room(cap: dict[str, int] | None) -> int | None:
    """How many more agents a Sortie's cap lets start; None when unknown."""
    return None if cap is None else max(0, cap["limit"] - cap["running"])


def _cap_text(n: int, cap: dict[str, int]) -> str:
    return (f"{_plural(n, 'story', 'stories')} wait for a slot: Sortie runs {cap['running']} agents, "
            f"its cap of {cap['limit']} at once (agent.max_concurrent_agents)")


def _pick(workers: list[_Worker], name: str | None) -> _Worker:
    if name:
        for w in workers:
            if w.name == name:
                return w
    return workers[0]


def _hold(r: dict[str, Any]) -> dict[str, Any] | None:
    if not r.get("held"):
        return None
    reason = _words(r.get("hold_reason")) or "held"
    return {"kind": "permission", "reason": f"held: {reason}" + (f", by {r['holder']}" if r.get("holder") else ""),
            "since": ts(r.get("held_since")), "action": "open"}


_BILLING_SIGNAL_KEYS = (
    "billing_mode",
    "cost_usd",
    "total_tokens",
    "tokens",
    "input_tokens",
    "output_tokens",
    "estimated_quota_used_pct",
    "window_tokens_used",
    "tokens_consumed_in_window",
)

_RUN_BILLING_FIELDS = (
    "billing_mode",
    "cost_usd",
    "total_tokens",
    "estimated_quota_used_pct",
    "calibration_samples",
    "confidence",
    "window_tokens_used",
    "provider",
    "account",
    "model",
)


def _billing_sources(entry: Mapping[str, Any], lease: Mapping[str, Any] | None = None,
                     egress_job: Mapping[str, Any] | None = None) -> list[Mapping[str, Any]]:
    """Ordered candidate mappings that may carry billing/token telemetry for a run."""
    sources: list[Mapping[str, Any]] = []
    if isinstance(egress_job, Mapping):
        sources.append(egress_job)
    for obj in (entry, lease):
        if not isinstance(obj, Mapping):
            continue
        sources.append(obj)
        for nested in ("billing", "usage"):
            sub = obj.get(nested)
            if isinstance(sub, Mapping):
                sources.append(sub)
    return sources


def _first_present(sources: Sequence[Mapping[str, Any]], *keys: str) -> Any:
    for src in sources:
        for key in keys:
            if key in src and src[key] is not None:
                return src[key]
    return None


def _billing_of(
    entry: Mapping[str, Any],
    *,
    lease: Mapping[str, Any] | None = None,
    egress_job: Mapping[str, Any] | None = None,
    quotas: Sequence[Mapping[str, Any]] | None = None,
) -> dict[str, Any] | None:
    """Extract normalized billing-mode telemetry for one run without coercing null cost_usd to 0."""
    sources = _billing_sources(entry, lease, egress_job)
    has_signal = any(
        any(k in src and src[k] is not None for k in _BILLING_SIGNAL_KEYS)
        for src in sources
    )
    if not has_signal:
        return None

    raw_mode = _first_present(sources, "billing_mode")
    mode = normalize_billing_mode(raw_mode, default="api")

    in_tok = max(0, _as_int(_first_present(sources, "input_tokens")))
    out_tok = max(0, _as_int(_first_present(sources, "output_tokens")))
    cr_tok = max(0, _as_int(_first_present(sources, "cache_read_tokens")))
    cw_tok = max(0, _as_int(_first_present(sources, "cache_write_tokens")))
    computed_total = in_tok + out_tok + cr_tok + cw_tok
    raw_total = _first_present(sources, "total_tokens", "tokens")
    total_tokens = max(0, _as_int(raw_total, computed_total))
    cost_usd = None if mode in ("subscription", "local") else _as_opt_float(_first_present(sources, "cost_usd"))

    # A running job with no declared billing_mode and zero observed tokens/cost/quota has no real
    # telemetry yet; avoid fabricating a misleading `api 0 tok` pill for subscription/ACP runs.
    if (
        raw_mode is None
        and total_tokens == 0
        and cost_usd is None
        and _first_present(sources, "estimated_quota_used_pct") is None
    ):
        return None

    out: dict[str, Any] = {
        "billing_mode": mode,
        "cost_usd": cost_usd,
        "total_tokens": total_tokens,
    }
    provider = _first_present(sources, "provider")
    account = _first_present(sources, "account")
    model = _first_present(sources, "model")
    if isinstance(provider, str) and provider.strip():
        out["provider"] = provider.strip()
    if isinstance(account, str) and account.strip():
        out["account"] = account.strip()
    if isinstance(model, str) and model.strip():
        out["model"] = model.strip()

    if mode == "subscription":
        matched = match_subscription_quota(out, quotas)
        raw_pct = _first_present(sources, "estimated_quota_used_pct")
        if raw_pct is None and matched is not None:
            raw_pct = matched.get("estimated_quota_used_pct")
        pct = _as_opt_float(raw_pct)
        raw_samples = _first_present(sources, "calibration_samples")
        if raw_samples is None and matched is not None:
            raw_samples = matched.get("calibration_samples")
        samples = max(0, _as_int(raw_samples))
        raw_conf = _first_present(sources, "confidence")
        if raw_conf is None and matched is not None:
            raw_conf = matched.get("confidence")
        conf_str = str(raw_conf or "").strip().lower()
        confidence = conf_str if conf_str in VALID_QUOTA_CONFIDENCE else _confidence_for_samples(samples)
        raw_win = _first_present(sources, "window_tokens_used", "tokens_consumed_in_window")
        if raw_win is None and matched is not None:
            raw_win = matched.get("window_tokens_used")
            if raw_win is None:
                raw_win = matched.get("tokens_consumed_in_window")
        window_tokens_used = max(0, _as_int(raw_win, total_tokens))
        out["estimated_quota_used_pct"] = round(pct, 2) if pct is not None else None
        out["calibration_samples"] = samples
        out["confidence"] = confidence
        out["window_tokens_used"] = window_tokens_used
    return out


def _copy_billing(src: Mapping[str, Any]) -> dict[str, Any]:
    return {k: src[k] for k in _RUN_BILLING_FIELDS if k in src}


def build_fleet(states: list[tuple[str, dict[str, Any] | None, str | None]], nodes: list[dict[str, Any]],
                statements: dict[str, str] | None = None, now: float | None = None,
                leases: dict[str, dict[str, Any]] | None = None, history: Any = None,
                egress: Mapping[str, Any] | None = None) -> dict[str, Any]:
    """The fleet document. ``states`` holds, per Sortie, its name, its state
    (None when it could not be read) and why not; ``nodes`` the merged
    graph's nodes; ``statements`` the full question of each parked story;
    ``leases`` the supervisor's leases, by identifier (leases.leases_of). A
    story under a live lease waits on the supervisor, not on a person, so
    its park is no question; one whose lease expired is stuck for a person.
    ``history`` (timeline.RunHistory) gives each Sortie's recent runs and its
    rules' medians: the lanes' past and the forecast of their future."""
    now = time.time() if now is None else now
    stories = _Stories(nodes)
    statements = statements or {}
    supervised = leases or {}
    workers: list[_Worker] = []
    pulls: list[dict[str, Any]] = []
    sorties: list[dict[str, Any]] = []
    where: dict[str, str] = {}
    # Per Sortie: the jobs that wait for a slot, in the order they began to
    # wait, and what estimates their length.
    forecasts: dict[str, dict[str, Any]] = {}
    egress_jobs = normalize_usage_subjects((egress or {}).get("jobs"), default_scope="job")
    subscription_quotas: list[dict[str, Any]] = extract_subscription_quotas(egress)
    billing_mode_sources: list[dict[str, dict[str, Any]]] = []
    if egress:
        bm = extract_billing_modes(egress)
        if bm:
            billing_mode_sources.append(bm)
    for name, state, _error in states:
        if not isinstance(state, Mapping):
            continue
        sq = extract_subscription_quotas(state, source=name)
        if sq:
            subscription_quotas.extend(sq)
        bm = extract_billing_modes(state)
        if bm:
            billing_mode_sources.append(bm)
    subscription_quotas.sort(key=lambda q: (q.get("source", ""), q["provider"], q["account"], q["model"]))

    for name, state, error in states:
        if state is None:
            sorties.append({"name": name, "reachable": False, "error": error, "missing": []})
            continue
        missing = missing_fields(state)
        running = [r for r in state.get("running") or [] if isinstance(r, dict)]
        cap = _cap_of(state, running)
        sorties.append({"name": name, "reachable": True, "error": None, "missing": missing, "cap": cap})
        mine = _workers_of(name, state, now)
        for w in mine:
            w.cap = cap
        if running and not any(r.get("step") for r in running):
            for w in mine:
                w.known["steps"] = False
        workers += mine
        leases = {l.get("job"): l for l in ((state.get("workers") or {}).get("leases") or []) if isinstance(l, dict)}
        # Sortie's waits[] already holds its slot holds, its queue and its
        # drain; built again from held[], workers.queue[] and dispatch_paused
        # they would show twice. Those are read only from a Sortie without it.
        served_waits = isinstance(state.get("waits"), list)
        if isinstance(state.get("dispatch_paused"), dict) and not served_waits:
            for w in mine:
                w.draining = {"reason": state["dispatch_paused"].get("reason") or None,
                              "since": ts(state["dispatch_paused"].get("paused_at") or state["dispatch_paused"].get("since"))}

        def ours(ident: str | None) -> bool:
            # The Sortie that dispatches the project lists only its issues;
            # another may run issues of other projects too.
            return stories.ours(ident)

        queue: dict[str, dict[str, Any]] = {}

        def enqueue(ident: str | None, kind: str, eligible: list[str] | None, reason: str | None,
                    release: str | None, since: float | None, title: str | None = None) -> None:
            if not ident or ident in queue:
                return
            if eligible is None and kind == "slot" and history is not None:
                # A retry names no worker; its repository's jobs may need one.
                eligible = history.workers.eligible(name, ident)
            queue[ident] = {**stories.ref(ident, title), "kind": kind, "eligible": eligible, "reason": reason,
                            "release": release, "since": since, "not_before": None}

        forecasts[name] = {"queue": queue, "state": state}

        # A job in Sortie's queue is in running[] too, as Sortie counts it
        # against its cap, but no worker took it: it waits for a slot, and
        # runs on no worker's lane.
        queued = {((q.get("job") or {}).get("issue") or {}).get("identifier") or (q.get("job") or {}).get("id")
                  for q in (state.get("workers") or {}).get("queue") or [] if isinstance(q, dict)}
        for r in state.get("running") or []:
            ident = r.get("issue_identifier")
            if not ours(ident):
                continue
            where[ident] = name
            lease = leases.get(ident) or {}
            if ident in queued and not r.get("worker") and not lease:
                continue
            w = _pick(mine, r.get("worker") or lease.get("worker"))
            step, step_at = step_of(r)
            if step is None:
                step, step_at = step_of(lease)
            phase = phase_of({**lease, **r} if lease.get("phase") and not r.get("phase") else r)
            started = ts(r.get("started_at")) or ts(r.get("dispatched_at")) or now
            ends = ts(r.get("estimated_end"))
            billing = _billing_of(r, lease=lease, egress_job=egress_jobs.get(ident), quotas=subscription_quotas)
            w.jobs.append({
                **stories.ref(ident, r.get("issue_title")), "sortie": name, "worker": w.name,
                "phase": phase, "phase_text": PHASE_TEXT[phase], "stage": r.get("rule_name") or None,
                "step": step, "step_at": step_at, "started_at": started, "elapsed": max(0.0, now - started),
                "ends_at": ends if ends else started + PHASE_ESTIMATE[phase], "estimated": not ends,
                "session_id": r.get("session_id") or None, "watchable": bool((r.get("broker") or {}).get("http_url")),
                "hold": _hold(r), "pull": _pull(r), "turn": r.get("turn_count") or None,
                "status_text": r.get("status_text") or r.get("last_message") or None,
                **(billing or {}),
            })

        for ident, held in supervised.items():
            if held["sortie"] != name or not ours(ident):
                continue
            where[ident] = name
            w = mine[0]
            if held["expired"]:
                w.stuck.append({**stories.ref(ident), "sortie": name, "worker": w.name, "kind": "hold_expired",
                                "since": held["expired_at"] or held["until"], "phase": None,
                                "reason": expired_text(held), "lease": held, "action": "story"})
            else:
                w.waits.append({**stories.ref(ident), "sortie": name, "kind": "supervisor", "reason": waiting_text(held),
                                "release": f"the supervisor, who renews its lease by {clock(held['until'])} "
                                           f"or the story turns stuck for a person",
                                "since": held["held_since"], "lease": held})

        for p in state.get("parked") or []:
            ident = p.get("issue_identifier")
            if not ours(ident) or ident in supervised:
                continue
            where[ident] = name
            w = _pick(mine, p.get("worker"))
            q = statements.get(ident) or p.get("statement") or ""
            asks = p.get("reason") in (None, "", "agent_blocked")
            stopped = _words(p.get("reason")) or "parked"
            w.stuck.append({**stories.ref(ident, p.get("issue_title")), "sortie": name, "worker": w.name,
                            "kind": "question", "since": ts(p.get("parked_at")), "phase": phase_of(p),
                            "reason": (f"asks: {q}" if asks else f"stopped ({stopped}): {q}") if q
                                      else "stopped for a person without saying why",
                            "question": q or None, "action": "answer"})
        for b in state.get("budget_exhausted") or []:
            ident = b.get("issue_identifier")
            if not ours(ident):
                continue
            where[ident] = name
            w = _pick(mine, b.get("worker"))
            used, budget = b.get("used_sessions"), b.get("budget_sessions")
            # Sortie's reason: session_budget, token_budget or money_budget.
            # A grant of sessions releases a session budget only.
            sessions = b.get("reason") == "session_budget"
            reason = _words(b.get("reason")) or "budget exhausted"
            if sessions and isinstance(used, int) and isinstance(budget, int):
                reason = f"used {used} of its {budget} sessions"
            elif not sessions:
                reason = f"{reason} exhausted"
            billing = _billing_of(b, egress_job=egress_jobs.get(ident), quotas=subscription_quotas)
            w.stuck.append({**stories.ref(ident, b.get("issue_title")), "sortie": name, "worker": w.name,
                            "kind": "budget", "since": ts(b.get("exhausted_at")), "phase": phase_of(b),
                            "reason": reason, "budget": {"used_sessions": used, "budget_sessions": budget,
                                                         "session_budget": sessions},
                            "action": "sessions" if sessions else "story",
                            **(billing or {})})
        for r in state.get("retrying") or []:
            ident = r.get("issue_identifier")
            if ours(ident):
                where.setdefault(ident, name)

        # What waits on a worker: Sortie's own waits, its slot holds, and
        # its queue of jobs no worker took.
        for x in state.get("waits") or []:
            ident = x.get("issue_identifier")
            if ident and not ours(ident):
                continue
            w = _pick(mine, x.get("worker"))
            if x.get("kind") == "drain":
                # A paused dispatch: the jobs on the worker end, and it takes no new one.
                w.draining = {"reason": x.get("reason") or None, "since": ts(x.get("since"))}
                if not ident:
                    w.waits.append({"identifier": None, "key": None, "label": "deploy", "title": "A deploy", "sortie": name,
                                    "kind": "drain", "reason": x.get("reason") or "waits for the host to drain",
                                    "release": x.get("release") or None, "since": ts(x.get("since"))})
                    continue
            kind = x.get("kind") or "slot"
            if kind in ("slot", "capability"):
                enqueue(ident, kind, [x["worker"]] if x.get("worker") else None,
                        x.get("reason") or x.get("reason_text"), x.get("release") or x.get("release_text"), ts(x.get("since")))
            # A slot wait that names no worker waits for any of them, as a
            # queued job does: each worker's free lane could take it.
            for t in mine if kind == "slot" and not x.get("worker") else [w]:
                t.waits.append({**stories.ref(ident), "sortie": name, "kind": kind,
                                "reason": x.get("reason") or x.get("reason_text") or _words(x.get("kind")),
                                "release": x.get("release") or x.get("release_text") or None, "since": ts(x.get("since"))})
        for h in [] if served_waits else state.get("held") or []:
            ident = h.get("issue_identifier")
            hold = h.get("hold") or {}
            if not ours(ident) or hold.get("reason") != "agent_slots_full":
                continue
            w = _pick(mine, h.get("worker"))
            slot = hold.get("slot") or {}
            enqueue(ident, "slot", [h["worker"]] if h.get("worker") else None, hold.get("reason_text"),
                    hold.get("release_text"), ts(hold.get("held_since")), h.get("issue_title"))
            w.waits.append({**stories.ref(ident, h.get("issue_title")), "sortie": name, "kind": "slot",
                            "reason": hold.get("reason_text") or f"waits for an agent slot ({slot.get('used')} of {slot.get('limit')} busy)",
                            "release": hold.get("release_text") or "a slot frees", "since": ts(hold.get("held_since"))})
        for q in [] if served_waits else ((state.get("workers") or {}).get("queue") or []):
            job = q.get("job") or {}
            ident = (job.get("issue") or {}).get("identifier") or job.get("id")
            if not ours(ident):
                continue
            waiting = [str(s) for s in q.get("waiting") or []]
            caps = (job.get("requires") or {}).get("capabilities") or []
            lacking = [c for c in caps if not any(c in w.capabilities for w in mine)]
            kind = "capability" if lacking or any("capab" in s for s in waiting) else "slot"
            reason = "; ".join(waiting) or (f"no worker has {', '.join(lacking)}" if lacking else "waits for a worker with a free slot")
            targets = [w for w in mine if q.get("worker") == w.name] or (
                [w for w in mine if all(c in w.capabilities for c in caps)] if kind == "slot" else mine) or mine
            enqueue(ident, kind, [w.name for w in targets] if kind == "slot" else None, reason,
                    "a worker with it checks in" if kind == "capability" else "a slot frees", ts(q.get("queued_at")),
                    (job.get("issue") or {}).get("title"))
            for w in targets:
                w.waits.append({**stories.ref(ident, (job.get("issue") or {}).get("title")), "sortie": name, "kind": kind,
                                "reason": reason, "release": "a worker with it checks in" if kind == "capability" else "a slot frees",
                                "since": ts(q.get("queued_at"))})

        # A run that failed waits for its retry to come due, then for a slot.
        for r in state.get("retrying") or []:
            ident = r.get("issue_identifier")
            due = ts(r.get("due_at"))
            if ours(ident) and ident not in queue:
                caps = (r.get("worker_wait") or {}).get("capabilities") if isinstance(r.get("worker_wait"), dict) else None
                able = [w.name for w in mine if all(c in w.capabilities for c in caps)] if caps else None
                enqueue(ident, "slot" if able is None or able else "capability", able or None,
                        f"retry {r.get('attempt') or ''}".strip() + " comes due" if able is None or able
                        else f"no worker has {', '.join(caps or [])}", None,
                        ts(r.get("dispatched_at")) or due or now, r.get("issue_title"))
                queue[ident]["not_before"] = due
        if isinstance(state.get("dispatch_paused"), dict):
            # Paused for a deploy: it applies once the runs end, and the queue then resumes.
            forecasts[name]["paused"] = True

        # Every open pull request of a story, and what it waits on.
        seen_pulls = set()
        for p in state.get("pulls") or []:
            ident = p.get("issue_identifier")
            if not ours(ident):
                continue
            waits_on = p.get("waits_on") if p.get("waits_on") in PULL_WAITS else "review"
            w = _pick(mine, p.get("worker"))
            pull = _pull_doc(stories.ref(ident), p, waits_on, p.get("reason"), ts(p.get("since")), name, w.name, now)
            pulls.append(pull)
            seen_pulls.add(ident)
        for r in state.get("running") or []:
            ident = r.get("issue_identifier")
            pr = _pull(r)
            if not ours(ident) or pr is None or ident in seen_pulls:
                continue
            phase = phase_of(r)
            waits_on = _FIX_REACTIONS.get(r.get("reaction_kind") or "", "review" if phase in ("review", "fix") else
                                          ("live_proof" if phase == "live_proof" else "review"))
            w = _pick(mine, r.get("worker") or (leases.get(ident) or {}).get("worker"))
            pulls.append(_pull_doc(stories.ref(ident), pr, waits_on, f"{PHASE_TEXT[phase]} runs now", ts(r.get("started_at")),
                                   name, w.name, now))
            seen_pulls.add(ident)
        for p in state.get("parked") or []:
            ident = p.get("issue_identifier")
            pr = _pull(p)
            if ours(ident) and pr and ident not in seen_pulls and ident not in supervised:
                pulls.append(_pull_doc(stories.ref(ident), pr, "person", "its agent asks a person", ts(p.get("parked_at")),
                                       name, _pick(mine, p.get("worker")).name, now))

    by_name = {(w.sortie, w.name): w for w in workers}
    for pull in pulls:
        w = by_name.get((pull["sortie"], pull["worker"]))
        if w is None:
            continue
        if pull["waits_on"] == "live_proof":
            if not any(x["identifier"] == pull["identifier"] and x["kind"] == "live_proof" for x in w.waits):
                w.waits.append({"identifier": pull["identifier"], "key": pull["key"], "label": pull["label"], "title": pull["title"],
                                "sortie": pull["sortie"], "kind": "live_proof", "pull": _pr_ref(pull),
                                "reason": pull["reason"] or "its pull request waits for a live proof",
                                "release": "the live proof running here passes", "since": pull["since"]})
        if pull["stuck"]:
            w.reasons.append({"code": "ready_to_merge", "identifier": pull["identifier"], "key": pull["key"],
                              "text": f"{pull['label']}'s pull request #{pull['number']} is ready to merge and has waited "
                                      f"{_ago(now - pull['since'] if pull['since'] else None)} with nothing merging it",
                              "action": "pull", "url": pull["url"]})
    for w in workers:
        for x in w.waits:
            if x["kind"] == "live_proof" and "pull" not in x:
                p = next((p for p in pulls if p["identifier"] == x["identifier"]), None)
                x["pull"] = _pr_ref(p) if p else None
        if w.draining and not any(x["kind"] == "drain" for x in w.waits):
            w.waits.append({"identifier": None, "key": None, "label": "deploy", "title": "A deploy", "sortie": w.sortie,
                            "kind": "drain", "since": w.draining["since"], "release": "the jobs running here end",
                            "reason": "waits for the host to drain" + (f": {w.draining['reason']}" if w.draining["reason"] else "")
                                      + (f", {_plural(len(w.jobs), 'job')} still running" if w.jobs else "")})

    docs = [_worker_doc(w, now) for w in workers]
    waiting: list[dict[str, Any]] = []
    for s in sorties:
        f = forecasts.get(s["name"])
        if f is None:
            continue
        running = {r.get("dispatch_id") for r in f["state"].get("running") or [] if isinstance(r, dict) and r.get("dispatch_id")}
        if history is not None:
            s["unattributed"] = past_runs(s["name"], history.recent.get(s["name"]) or [], docs, history.workers,
                                          stories, now, running)
        else:
            for w in docs:
                for lane in w["lanes"]:
                    lane.setdefault("past", [])
        # A job on a lane already runs, whatever else lists it.
        placed = {j["identifier"] for w in docs if w["sortie"] == s["name"] for j in w["jobs"]}
        placed |= {x["identifier"] for w in docs if w["sortie"] == s["name"] for x in w["stuck"]}
        # In the order Sortie takes them: a retry once it comes due, to the
        # minute, so that one whose due time Sortie moves by seconds keeps its
        # place; then the first to wait first.
        queue = sorted((q for q in f["queue"].values() if q["identifier"] not in placed),
                       key=lambda q: (max(now, q["not_before"] or now) // 60,
                                      q["since"] if q["since"] is not None else float("inf"), q["identifier"] or ""))
        estimate = _estimator(f["state"], (history.medians.get(s["name"]) if history is not None else None) or {})
        for q in queue:
            q["rule"] = estimate.rule_of(q["identifier"])
        resume = None
        if f.get("paused"):
            resume = max([now] + [j["ends_at"] for w in docs if w["sortie"] == s["name"] for j in w["jobs"]])
        waiting += project(s["name"], queue, docs, estimate, now, resume_at=resume)

    billing_modes = merge_billing_modes(*billing_mode_sources) if billing_mode_sources else {}
    if not billing_modes:
        run_entries: dict[str, dict[str, Any]] = {}
        for w in workers:
            for item in (*w.jobs, *w.stuck):
                if "billing_mode" in item:
                    key = f"{item.get('sortie', '')}:{item.get('identifier') or len(run_entries)}"
                    run_entries[key] = item
        if run_entries:
            billing_modes = extract_billing_modes({"jobs": run_entries})

    fleet_doc: dict[str, Any] = {
        "generated_at": now, "sorties": sorties, "workers": docs, "pulls": pulls, "where": where,
        "waiting": waiting,
    }
    if billing_modes:
        fleet_doc["billing_modes"] = billing_modes
    if subscription_quotas:
        fleet_doc["subscription_quotas"] = subscription_quotas
    return fleet_doc


class _estimator:
    """How long a queued job of a Sortie is expected to run: the median of
    its rule's newest succeeded runs, as Sortie estimates a running job's
    end; else Sortie's own estimate of a running job of the rule; else a
    default for the rule's phase."""

    def __init__(self, state: dict[str, Any], medians: dict[str, tuple[float, int]]):
        self.medians = medians
        self.rules: dict[str, str] = {}
        self.labels: dict[str, list[str]] = {}
        for k in ("retrying", "running", "held", "parked", "budget_exhausted"):
            for r in state.get(k) or []:
                if isinstance(r, dict) and r.get("issue_identifier"):
                    if r.get("rule_name"):
                        self.rules.setdefault(r["issue_identifier"], r["rule_name"])
                    self.labels.setdefault(r["issue_identifier"], [str(x) for x in r.get("issue_labels") or []])
        self.sortie: dict[str, float] = {}
        for r in state.get("running") or []:
            start, end = ts((r or {}).get("started_at")), ts((r or {}).get("estimated_end"))
            if start is not None and end is not None and end > start and r.get("rule_name"):
                self.sortie.setdefault(r["rule_name"], end - start)
        rules = ((state.get("config") or {}).get("dispatch") or {}).get("rules") or []
        self.default = next((r.get("name") for r in rules if isinstance(r, dict) and r.get("selected_by") == "catch_all"
                             and r.get("name")), None) or "build"
        self.stages = {r.get("stage"): r.get("name") for r in rules if isinstance(r, dict) and r.get("stage") and r.get("name")}

    def rule_of(self, ident: str | None) -> str:
        if ident in self.rules:
            return self.rules[ident]
        for label in self.labels.get(ident or "") or []:
            if label in self.stages:
                return self.stages[label]
            if label.startswith("sortie-stage:"):
                return label.split(":", 1)[1]
        return self.default

    def __call__(self, item: dict[str, Any]) -> tuple[float, str]:
        rule = item.get("rule") or self.default
        if rule in self.medians and self.medians[rule][0] > 0:
            seconds, n = self.medians[rule]
            return seconds, f"the median of {_plural(n, f'succeeded {rule} run')}"
        if rule in self.sortie:
            return self.sortie[rule], f"Sortie's estimate of a {rule} run"
        phase = phase_of({"rule_name": rule})
        return PHASE_ESTIMATE[phase], f"no succeeded {rule} run yet: a {PHASE_TEXT[phase]} default"


def _pr_ref(p: dict[str, Any]) -> dict[str, Any]:
    return {"number": p["number"], "repository": p["repository"], "url": p["url"], "waits_on": p["waits_on"]}


def _pull_doc(ref: dict[str, Any], p: dict[str, Any], waits_on: str, reason: Any, since: float | None,
              sortie: str, worker: str, now: float) -> dict[str, Any]:
    stuck = waits_on == "none" and since is not None and now - since >= READY_STUCK_SECONDS
    text = PULL_WAITS[waits_on]
    return {**ref, "number": p.get("number"), "repository": p.get("repository") or None, "url": p.get("url") or None,
            "waits_on": waits_on, "waits_text": "ready to merge" if waits_on == "none" else f"waits on {text}",
            "reason": (reason if isinstance(reason, str) and reason.strip() else None), "since": since,
            "sortie": sortie, "worker": worker, "stuck": stuck}


def _worker_doc(w: _Worker, now: float) -> dict[str, Any]:
    jobs = sorted(w.jobs, key=lambda j: (j["started_at"], j["identifier"] or ""))
    slots = w.slots if isinstance(w.slots, int) and w.slots > 0 else max(1, len(jobs))
    lanes: list[dict[str, Any]] = []
    for i in range(max(slots, len(jobs))):
        job = jobs[i] if i < len(jobs) else None
        if job is not None:
            job["slot"] = i + 1
        lanes.append({"slot": i + 1, "job": job, "stuck": None, "extra": i >= slots, "past": [], "next": []})
    # A story that stopped for a person or a budget holds the next free lane
    # in sight, so the lane reads stuck, with why, where its slot is.
    free = [lane for lane in lanes if lane["job"] is None]
    overflow = []
    for s in sorted(w.stuck, key=lambda s: (s["since"] or 0.0, s["identifier"] or "")):
        if free:
            lane = free.pop(0)
            lane["stuck"] = s
            s["slot"] = lane["slot"]
        else:
            s["slot"] = None
            overflow.append(s)
    for lane in lanes:
        j = lane["job"]
        if j is not None and j["hold"]:
            lane["stuck"] = {**{k: j[k] for k in ("identifier", "key", "label", "title", "sortie", "worker", "phase")},
                             **j["hold"], "slot": lane["slot"]}

    busy = len(jobs)
    reasons = list(w.reasons)
    for lane in lanes:
        s = lane["stuck"]
        if s:
            reasons.insert(0, {"code": s["kind"], "identifier": s["identifier"], "key": s["key"],
                               "text": f"slot {lane['slot']}: {s['label']} {s['reason']}", "action": s["action"]})
    for s in overflow:
        reasons.append({"code": s["kind"], "identifier": s["identifier"], "key": s["key"],
                        "text": f"{s['label']} {s['reason']}", "action": s["action"]})
    slot_waits = [x for x in w.waits if x["kind"] == "slot"]
    # A story Sortie keeps back because this worker lacks the CPU, memory
    # or disk it requires waits on the worker's resources, not on a free
    # lane: its run slots follow its capacity, so a slot can be free while
    # what runs, or another program on the host, holds the rest.
    short = {id(x): r for x in slot_waits if (r := _short_of(x.get("reason"), w.name))}
    open_waits = [x for x in slot_waits if id(x) not in short]
    idle_lanes = [lane for lane in lanes if lane["job"] is None and lane["stuck"] is None and not lane["extra"]]
    # A free lane takes a story only while its Sortie's cap has room: at
    # the cap the stories wait on the cap, not on a stuck worker.
    room = _cap_room(w.cap)
    free_slots = len(idle_lanes) if room is None else min(len(idle_lanes), room)
    capped = bool(slot_waits and idle_lanes and room == 0 and not w.draining)
    if open_waits and free_slots and not w.draining:
        reasons.append({"code": "slot_idle", "identifier": open_waits[0]["identifier"], "key": open_waits[0]["key"],
                        "text": f"{_plural(len(open_waits), 'story', 'stories')} wait for a slot while "
                                f"{_plural(free_slots, 'slot')} {'is' if free_slots == 1 else 'are'} free", "action": "story"})
    if reasons:
        verdict = "stuck"
    elif w.draining:
        verdict = "draining"
        reasons.append({"code": "draining", "text": "draining for a deploy: it takes no new job" + (
            f" ({w.draining['reason']})" if w.draining["reason"] else ""), "identifier": None, "key": None, "action": None})
    elif busy:
        verdict = "moving"
        reasons.append({"code": "moving", "identifier": None, "key": None, "action": None,
                        "text": f"{_plural(busy, 'job')} running in {_plural(slots, 'slot')}"
                                + (f", {_plural(len(w.waits), 'item')} waiting" if w.waits else "")})
    else:
        verdict = "idle"
        reasons.append({"code": "idle", "identifier": None, "key": None, "action": None,
                        "text": "nothing runs and nothing waits" if not w.waits else f"nothing runs; {_plural(len(w.waits), 'item')} waiting"})
    if short and free_slots and not w.draining:
        first = next(x for x in slot_waits if id(x) in short)
        reasons.append({"code": "resources_full", "identifier": first["identifier"], "key": first["key"], "action": None,
                        "text": f"{_plural(len(short), 'story', 'stories')} wait for this worker's resources, not a slot: "
                                f"{short[id(first)]}"})
    if capped and verdict != "stuck" and w.cap is not None:
        reasons.append({"code": "cap_full", "identifier": None, "key": None, "action": None,
                        "text": _cap_text(len(slot_waits), w.cap)})
    order = {"slot": 0, "capability": 1, "live_proof": 2, "supervisor": 3, "drain": 4}
    waits = sorted(w.waits, key=lambda x: (order.get(x["kind"], 9), x["since"] or 0.0, x["identifier"] or ""))
    nxt = [x for x in waits if x["kind"] in ("slot", "live_proof") and x["identifier"]]
    unmanaged = []
    for m in w.unmanaged:
        if not isinstance(m, dict) or not m.get("name"):
            continue
        since = ts(m.get("since") or m.get("created_at"))
        unmanaged.append({"name": m["name"], "since": since, "age": (now - since) if since else None,
                          "age_text": _ago(now - since) if since else "age unknown", "state": m.get("state") or None})
    return {
        "name": w.name, "sortie": w.sortie, "remote": w.remote, "last_seen": w.last_seen, "gone": w.gone,
        "slots": slots, "slots_known": isinstance(w.slots, int) and w.slots > 0, "busy": busy,
        "capacity": w.capacity, "used": w.used,
        "verdict": verdict, "reasons": reasons, "lanes": lanes, "jobs": jobs, "stuck": sorted(w.stuck, key=lambda s: s["slot"] or 99),
        "waits": waits, "next": nxt[:3], "unmanaged": unmanaged, "draining": w.draining, "known": dict(w.known),
        "capped": capped, "later": 0, "past_hidden": 0,
    }


def _short_of(reason: Any, worker: str) -> str | None:
    """What this worker lacks for a waiting job, from the reason Sortie
    gives (sortie Matcher.Placeable: "worker NAME: WHY, WHY; worker ..."),
    when only CPU, memory or disk keep it back; None when the worker's run
    slots are in use too, or the reason does not name the worker."""
    if not isinstance(reason, str):
        return None
    for part in reason.split("; "):
        name, sep, why = part.partition(": ")
        if sep and name == f"worker {worker}":
            whys = [y.strip() for y in why.split(", ") if y.strip()]
            if whys and all(re.search(r"\b(CPUs|GiB memory|GiB disk) free$", y) for y in whys):
                return ", ".join(whys)
            return None
    return None


def lanes_summary(fleet: dict[str, Any], health: dict[str, Any] | None) -> dict[str, Any]:
    """What the home's slot lanes say above the lanes: whether work moves or
    is stuck and why, and how many slots are busy. The count of what needs a
    person is the Needs a person section's, not this."""
    workers = fleet.get("workers") or []
    reasons: list[dict[str, Any]] = []
    for s in fleet.get("sorties") or []:
        if not s["reachable"]:
            reasons.append({"code": "sortie_unreachable", "text": f"{s['name']}'s Sortie is unreachable: {s['error'] or 'no answer'}",
                            "worker": s["name"], "key": None, "identifier": None, "action": None})
    for w in workers:
        if w["verdict"] == "stuck":
            for r in w["reasons"]:
                reasons.append({**r, "worker": w["name"], "text": f"{w['name']} {r['text']}"})
    for r in (health or {}).get("reasons") or []:
        # Sortie and sync failures are the project's, and so are the stories
        # that wait on people while slots are free; the held runs the lanes already say.
        if r.get("code") in ("sync_failed", "state_unavailable", "waiting") or (r.get("code") == "sortie_unreachable" and not fleet.get("sorties")):
            reasons.append({**r, "worker": None, "identifier": None, "action": None})
    busy = sum(w["busy"] for w in workers)
    slots = sum(w["slots"] for w in workers if w["slots_known"]) or None
    # A Sortie at its cap with stories waiting for a slot is full: the cap
    # holds them, not a stuck worker, even where a worker's lane is free.
    full = []
    for s in fleet.get("sorties") or []:
        cap = s.get("cap")
        waiting = {x["identifier"] for w in workers if w["sortie"] == s["name"] for x in w["waits"] if x["kind"] == "slot"}
        if s["reachable"] and cap and _cap_room(cap) == 0 and waiting:
            full.append({"code": "cap_full", "text": f"{s['name']}: " + _cap_text(len(waiting), cap),
                         "worker": None, "key": None, "identifier": None, "action": None})
    if reasons:
        verdict = "stuck"
    elif full:
        verdict = "full"
        reasons = full + [{**r, "worker": None, "identifier": None, "action": None} for r in (health or {}).get("reasons") or []
                          if r.get("code") not in ("enough", "short", "idle")]
    else:
        verdict = (health or {}).get("verdict") or ("healthy" if busy else None)
        reasons = [{**r, "worker": None, "identifier": None, "action": None} for r in (health or {}).get("reasons") or []]
    missing = [{**m, "sortie": s["name"]} for s in fleet.get("sorties") or [] for m in s.get("missing") or []]
    caps = [s["cap"]["limit"] for s in fleet.get("sorties") or [] if s.get("cap")]
    summary = {"verdict": verdict, "reasons": reasons, "busy": busy, "slots": slots, "cap": sum(caps) if caps else None, "missing": missing,
               "runway": (health or {}).get("runway"), "generated_at": fleet.get("generated_at"),
               "waiting": fleet.get("waiting") or [],
               "unattributed": sum(s.get("unattributed") or 0 for s in fleet.get("sorties") or [])}
    if fleet.get("billing_modes"):
        summary["billing_modes"] = fleet["billing_modes"]
    if fleet.get("subscription_quotas"):
        summary["subscription_quotas"] = fleet["subscription_quotas"]
    return summary


def _release(s: dict[str, Any]) -> str | None:
    """What releases a stuck story."""
    if s["kind"] == "budget":
        return "more sessions" if s.get("action") == "sessions" else "a larger budget in its workflow"
    if s["kind"] == "hold_expired":
        return "a person releasing the hold in Sortie, or the supervisor placing a new one with new evidence"
    return {"question": "your answer", "permission": "a person in its session"}.get(s["kind"])


def story_states(fleet: dict[str, Any], held: dict[str, dict[str, Any]] | None = None) -> dict[str, dict[str, Any]]:
    """Each story's run state, by tracker identifier: where it runs or why it
    waits, what releases it, its pull request and what that waits on, and
    the action that unblocks it. ``held`` holds Sortie's hold rows of the
    stories it keeps back, by identifier."""
    out: dict[str, dict[str, Any]] = {}
    pulls = {p["identifier"]: p for p in fleet.get("pulls") or []}

    def put(ident: str | None, doc: dict[str, Any]) -> None:
        if ident and ident not in out:
            p = pulls.get(ident)
            out[ident] = {**doc, "pull": ({**_pr_ref(p), "waits_text": p["waits_text"], "reason": p["reason"], "stuck": p["stuck"]}
                                           if p else None)}

    for w in fleet.get("workers") or []:
        for lane in w["lanes"]:
            s = lane["stuck"]
            if s:
                put(s["identifier"], {"status": "stuck", "worker": w["name"], "sortie": s["sortie"], "slot": lane["slot"],
                                      "why": s["reason"], "release": _release(s), "lease": s.get("lease"),
                                      "kind": s["kind"], "action": s["action"], "phase": s.get("phase"), "step": None,
                                      **_copy_billing(s)})
        for s in w["stuck"]:
            if s["slot"] is None:
                put(s["identifier"], {"status": "stuck", "worker": w["name"], "sortie": s["sortie"], "slot": None, "why": s["reason"],
                                      "release": _release(s), "lease": s.get("lease"),
                                      "kind": s["kind"], "action": s["action"], "phase": s.get("phase"), "step": None,
                                      **_copy_billing(s)})
        for j in w["jobs"]:
            put(j["identifier"], {"status": "running", "worker": w["name"], "sortie": j["sortie"], "slot": j.get("slot"),
                                  "why": f"{j['phase_text']} runs on {w['name']}" + (f", at {j['step']}" if j["step"] else ""),
                                  "release": None, "kind": None, "action": "open", "phase": j["phase"], "step": j["step"],
                                  "started_at": j["started_at"], **_copy_billing(j)})
        for x in w["waits"]:
            if x["kind"] == "drain":
                continue
            put(x["identifier"], {"status": "waiting", "worker": w["name"], "sortie": x["sortie"], "slot": None,
                                  "why": x["reason"], "release": x["release"], "kind": x["kind"], "lease": x.get("lease"),
                                  "action": "pull" if x["kind"] == "live_proof" else None, "phase": None, "step": None})
    for ident, h in (held or {}).items():
        hold = h.get("hold") or {}
        put(ident, {"status": "waiting", "worker": None, "sortie": h.get("sortie"), "slot": None,
                    "why": hold.get("reason_text") or _words(hold.get("reason")) or "held back",
                    "release": hold.get("release_text") or None, "kind": hold.get("reason") or None,
                    "action": None, "phase": None, "step": None})
    for ident, p in pulls.items():
        put(ident, {"status": "pull", "worker": p["worker"], "sortie": p["sortie"], "slot": None,
                    "why": f"its pull request #{p['number']} {p['waits_text']}", "release": None, "kind": p["waits_on"],
                    "action": "pull", "phase": None, "step": None})
    return out
