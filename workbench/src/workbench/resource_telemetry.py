"""Closed-loop resource telemetry: admission deferrals and {min, max} range
calibration from real runs (adaptive-resource-allocation).

The workbench reads two streams and never writes:

- worker pressure and deferral state, from the Sortie states the fleet view
  already reads (``workers[].declaration``: ``pressure``,
  ``pressure_gate_open``, ``deferral_reason``) and from worker-daemon's
  structured logs (``resource_event=attempt_resources``, ``yield_reason=…``);
- run telemetry: what each attempt requested as ``{min, max}`` bounds, what
  it was allocated, and the peak it actually used (``peak_cpu``,
  ``peak_mem_gib``, ``peak_disk_gib``), from Sortie's state/runs and from
  OpenObserve's JSON.

From them it aggregates admission-deferral counts by typed reason
(``psi_mem``, ``non_sandbox_cpu``, ``reserve_mem``, …) and computes the p50
and p95 of the observed peaks against the requested bounds, to recommend
calibrated ``{min, max}`` bounds: a min that most runs reach, and a max that
nearly every run stays under.

Everything here is computed from the records alone and is independent of
metrics.py.
"""

from __future__ import annotations

import json
import math  # arithmetic: isfinite, floor, ceil, nan
import re
from dataclasses import dataclass, field
from typing import Any, Iterable

# The resource axes this module calibrates.
AXES = ("cpu", "mem_gib", "disk_gib")


def _plain(label: Any) -> str:
    """A member's label, without the quotes a serializer kept around it."""
    if not isinstance(label, str):
        return ""
    s = label
    if len(s) >= 2 and s[0] == s[-1] and s[0] in "'\"":
        s = s[1:-1]
    return s


def _entry_of(pair: Any) -> tuple[str, Any]:
    """One (label, value) pair of a document: its label, without
    surrounding quotes, and its value."""
    if not isinstance(pair, tuple) or len(pair) != 2:
        return "", None
    return _plain(pair[0]), pair[1]


def _get(v: Any, key: Any) -> Any:
    """v[key], and the same member when its label kept quotes around it."""
    if not isinstance(v, dict):
        return None
    want = _plain(key)
    out: Any = None
    for pair in v.items():
        label, value = _entry_of(pair)
        if label == want:
            out = value
    return out


def _value(v: Any, key: Any) -> float | None:
    """v[key] as a number, read by its name without quotes."""
    return _num(_get(v, key))


_PEAK_KEYS = {
    "cpu": ("peak_cpu", "cpu_peak"),
    "mem_gib": ("peak_mem_gib", "mem_peak_gib"),
    "disk_gib": ("peak_disk_gib", "disk_peak_gib"),
}

# The fields a run's peak is read from, and the axis each one names.

# The typed admission-deferral reasons a worker or solver reports, and what
# each means in words. A reason this table does not know is still counted,
# under its own name.
DEFERRAL_TEXT = {
    "psi_cpu": "CPU is stalled on the host (host pressure)",
    "psi_mem": "memory is stalled on the host (host pressure)",
    "psi_io": "disk I/O is stalled on the host (host pressure)",
    "swap_in": "memory pages are swapping in on the host (host thrashing)",
    "reserve_cpu": "the job's CPU does not fit above the host's reserve",
    "non_sandbox_cpu": "the job's CPU does not fit outside the CPUs reserved from sandboxes",
    "reserve_mem": "the job's memory does not fit above the host's reserve",
    "reserve_disk": "the job's disk does not fit above the host's floor",
    "invalid_requires": "the job's {min, max} bounds are malformed",
    "slot_full": "the worker has no free run slot",
    "run_slots": "the worker has no free run slot",
    "capability": "no worker has the capability the job needs",
}

# The share of observed peaks a recommended min must hold for: p95 of the
# peaks is what a min should admit without deferring the run.
MIN_PERCENTILE = 95
# A recommendation never falls below this share of the demanded min, so a
# mistyped, tiny bound cannot shrink a job's range to nothing.
MIN_FLOOR_SHARE = 0.5


def _num(v: Any) -> float | None:
    """A finite, non-negative number, or None."""
    f = 0.0
    if isinstance(v, int) and not isinstance(v, bool):
        f = float(v)
    elif isinstance(v, float):
        f = v
    elif isinstance(v, str) and v.strip():
        try:
            f = float(v)
        except ValueError:
            return None
    else:
        return None
    if math.isfinite(f) and f >= 0:
        return f
    return None


def percentile(values: Iterable[float], p: float) -> float | None:
    """The p-th percentile (0..100) of values, by linear interpolation
    between the closest ranks, as numpy's default methods compute it. None
    for no values."""
    ordered = sorted(float(v) for v in values if _num(v) is not None)
    if not ordered:
        return None
    if len(ordered) == 1:
        return ordered[0]
    p = min(max(float(p), 0.0), 100.0)
    rank = (p / 100.0) * (len(ordered) - 1)
    lo = math.floor(rank)
    hi = math.ceil(rank)
    if lo == hi:
        return ordered[lo]
    frac = rank - lo
    return ordered[lo] + (ordered[hi] - ordered[lo]) * frac


@dataclass
class Observation:
    """One attempt's closed-loop resource record: what it requested, what it
    was allocated, and the peak it used, per axis."""

    run: str | None = None
    attempt: int | None = None
    worker: str | None = None
    deploy_env: str | None = None
    outcome: str | None = None
    yielded: bool = False
    yield_reason: str | None = None
    requested_min: dict[str, float] = field(default_factory=dict)
    requested_max: dict[str, float] = field(default_factory=dict)
    allocated: dict[str, float] = field(default_factory=dict)
    peak: dict[str, float] = field(default_factory=dict)


@dataclass
class Deferral:
    """One admission deferral (or a worker's own deferral) and its reason."""

    reason: str
    worker: str | None = None
    run: str | None = None
    axis: str | None = None


def _term(v: Any) -> dict[str, float]:
    """A {cpu, mem_gib, disk_gib} object as floats, keeping only the axes
    it names with a finite, non-negative number. A peak object's
    peak_cpu/cpu_peak, peak_mem_gib/mem_peak_gib and
    peak_disk_gib/disk_peak_gib members read too."""
    if not isinstance(v, dict):
        return {}
    out: dict[str, float] = {}
    for axis in AXES:
        n: float | None = None
        for key in (*_PEAK_KEYS[axis], axis):
            n = _value(v, key)
            if n is not None:
                break
        if n is not None:
            out[axis] = n
    return out


def _bounds(v: Any) -> tuple[dict[str, float], dict[str, float]]:
    """One axis's bounds, written either as a flat scalar (min == max) or as
    a {"min", "max"} object. Returns (min, max) per axis."""
    least: dict[str, float] = {}
    most: dict[str, float] = {}
    if not isinstance(v, dict):
        return least, most
    for axis in AXES:
        raw = _get(v, axis)
        if isinstance(raw, dict):
            lo, hi = _value(raw, "min"), _value(raw, "max")
            if lo is None:
                lo = hi
            if hi is None:
                hi = lo
            if lo is not None:
                least[axis] = lo
            if hi is not None:
                most[axis] = hi
        else:
            n = _num(raw)
            if n is not None:
                least[axis] = n
                most[axis] = n
    return least, most


def _first(record: dict[str, Any], keys: Iterable[str]) -> Any:
    for k in keys:
        val = _get(record, k)
        if val is not None:
            return val
    return None


def _requested(record: dict[str, Any]) -> tuple[dict[str, float], dict[str, float]]:
    """A record's requested {min, max}: an explicit ``requested``/``bounds``
    object of {min, max} per axis, a flat ``requires`` of cpu, mem_gib,
    disk_gib, min_cpu… and max_cpu… members, or a log line's
    requested.cpu and max.cpu members."""
    for raw in (_first(record, ("requested", "request", "bounds")), _first(record, ("requires",))):
        least, most = _bounds(raw)
        if least or most:
            return least, most
    least, most = {}, {}
    for axis in AXES:
        flat = _value(record, "min_" + axis)
        if flat is None:
            flat = _value(record, axis)
        if flat is None:
            flat = _value(record, "requested." + axis)
        if flat is not None:
            least[axis] = flat
        hi = _value(record, "max_" + axis)
        if hi is None:
            hi = _value(record, "max." + axis)
        if hi is not None:
            most[axis] = hi
        elif flat is not None:
            most[axis] = flat
    return least, most





def _as_bool(v: Any) -> bool:
    if isinstance(v, bool):
        return v
    if isinstance(v, (int, float)) and not isinstance(v, bool):
        return math.isfinite(v) and v != 0
    if isinstance(v, str):
        return v.strip().lower() in ("true", "1", "yes")
    return False


def _record(record: dict[str, Any]) -> Observation | None:
    """One record as an Observation, when it carries resource telemetry: a
    request, an allocation or a peak."""
    peak_raw = _first(record, ("peak",))
    if isinstance(peak_raw, dict):
        peak = _term(peak_raw)
    else:
        peak = {}
        for axis in AXES:
            for key in _PEAK_KEYS[axis]:
                n = _value(record, key)
                if n is not None:
                    peak[axis] = n
                    break
    least, most = _requested(record)
    allocated = _term(_first(record, ("allocated", "allocation", "grant")))
    if not allocated:
        # A log line's allocated.cpu, or a flat allocated_cpu, and so on,
        # flattened.
        for axis in AXES:
            n = _value(record, "allocated_" + axis)
            if n is None:
                n = _value(record, "allocated." + axis)
            if n is not None:
                allocated[axis] = n
    if not (peak or least or most or allocated):
        return None
    attempt = _value(record, "attempt")
    return Observation(
        run=_str(_get(record, "job") or _get(record, "job_id") or _get(record, "run") or _get(record, "run_id")
                 or _get(record, "issue_identifier") or _get(record, "workstream")),
        attempt=int(attempt) if attempt is not None else None,
        worker=_str(_get(record, "worker") or _get(record, "worker_id") or _get(record, "machine")),
        deploy_env=_str(_get(record, "deploy_env")),
        outcome=_str(_get(record, "outcome")),
        yielded=_as_bool(_get(record, "yielded")),
        yield_reason=_str(_get(record, "yield_reason")),
        requested_min=least,
        requested_max=most,
        allocated=allocated,
        peak=peak,
    )


def _str(v: Any) -> str | None:
    return v.strip() if isinstance(v, str) and v.strip() else None


def _walk(v: Any, depth: int = 0) -> Iterable[dict[str, Any]]:
    """Every dict in a nested document, but not inside a worker's own
    declaration or an OpenObserve hit's source, which their holder reads."""
    if depth > 12:
        return
    if isinstance(v, dict):
        yield v
        for pair in v.items():
            label, child = _entry_of(pair)
            if label in _OWN_READERS:
                continue
            yield from _walk(child, depth + 1)
    elif isinstance(v, list):
        for child in v:
            yield from _walk(child, depth + 1)


# The members a holder reads itself, so the walk never visits them twice.
_OWN_READERS = ("declaration", "_source")


def _deferrals_of(record: dict[str, Any], owner: str | None = None) -> Iterable[Deferral]:
    """The typed admission deferrals a record names: a ``deferral_reason``,
    a worker's closed ``pressure_gate_open`` gate, or a solver
    ``deferred``/``shortfall`` list of reasons. ``owner`` names the worker
    a nested declaration belongs to, when the record is only its part."""
    worker = _str(_get(record, "worker") or _get(record, "worker_id") or _get(record, "id") or _get(record, "name")) or owner
    run = _str(_get(record, "job") or _get(record, "job_id") or _get(record, "run") or _get(record, "issue_identifier"))
    reason = _str(_get(record, "deferral_reason"))
    gate = _get(record, "pressure_gate_open")
    deferred = _get(record, "deferred")
    shortfall = _get(record, "shortfall")
    if gate is False and not reason and not deferred and not shortfall:
        reason = "pressure_gate"
    if reason:
        yield Deferral(reason=reason, worker=worker, run=run)
    if isinstance(deferred, list):
        for item in deferred:
            if isinstance(item, dict):
                r = _str(_get(item, "reason"))
                if r:
                    yield Deferral(reason=r, worker=worker, run=run, axis=_str(_get(item, "axis")))
    elif isinstance(deferred, str) and deferred.strip():
        yield Deferral(reason=deferred.strip(), worker=worker, run=run)
    if isinstance(shortfall, dict):
        r = _str(_get(shortfall, "reason"))
        if r:
            yield Deferral(reason=r, worker=worker, run=run, axis=_str(_get(shortfall, "axis")))


def record(doc: Any) -> tuple[list[Observation], list[Deferral]]:
    """The observations and deferrals one document holds: an OpenObserve
    answer (``{"hits": [{"_source": …}]}``), a list of records, or a Sortie
    state."""
    observations: list[Observation] = []
    deferrals: list[Deferral] = []
    for d in _walk(doc):
        # A worker's declaration nested in it belongs to that worker, and is
        # read here, never again on its own.
        owner = _str(_get(d, "id") or _get(d, "name"))
        part = _get(d, "declaration")
        if isinstance(part, dict):
            if _mentions_deferral(part):
                deferrals.extend(_deferrals_of(part, owner))
            if _mentions_deferral(d):
                deferrals.extend(_deferrals_of(d, owner))
            continue
        source = _get(d, "_source")
        if isinstance(source, dict):
            obs = _record(source)
            if obs is not None:
                observations.append(obs)
            if _mentions_deferral(source):
                deferrals.extend(_deferrals_of(source, owner))
            continue
        if _identity(d):
            if not _carries_telemetry(d):
                continue
            obs = _record(d)
            if obs is not None:
                observations.append(obs)
        if _mentions_deferral(d):
            deferrals.extend(_deferrals_of(d, owner))
    return observations, deferrals


# The members that say a document is an attempt's record, not one of its
# nested parts: a job and an attempt, or a worker's declaration.
_ATTEMPT_KEYS = ("job", "job_id", "run", "run_id", "issue_identifier", "attempt")
_DECLARATION_KEYS = ("declaration", "pressure", "pressure_gate_open", "deferral_reason")


def _identity(d: dict[str, Any]) -> bool:
    """Whether a document is an attempt's record or a worker's declaration."""
    if any(_get(d, k) is not None for k in _ATTEMPT_KEYS) or any(_get(d, k) is not None for k in _DECLARATION_KEYS):
        return True
    return any(_get(d, k) == "attempt_resources" for k in ("resource_event",))


def _carries_telemetry(d: dict[str, Any]) -> bool:
    """Whether a document may hold a worker's or a run's resource state: a
    deferral, or any resource axis of a request or a peak."""
    return any(_get(d, k) is not None for k in _TELEMETRY_MARKERS)


# The members that say a document holds resource telemetry at all, so that
# a Sortie state, which is large, is walked only where it might be.
_TELEMETRY_MARKERS = ("peak", "peak_cpu", "peak_mem_gib", "peak_disk_gib", "cpu_peak", "mem_peak_gib",
                      "disk_peak_gib", "requested", "bounds", "requires", "min_cpu", "min_mem_gib",
                      "min_disk_gib", "allocated", "deferral_reason", "pressure_gate_open", "deferred",
                      "shortfall")


def _mentions_deferral(d: dict[str, Any]) -> bool:
    return any(_get(d, k) is not None for k in ("deferral_reason", "pressure_gate_open", "deferred", "shortfall"))


def _json_lines(text: str) -> Iterable[Any]:
    """Every JSON document in text: one whole document, or one per line."""
    text = text.strip()
    if not text:
        return
    try:
        yield json.loads(text)
        return
    except json.JSONDecodeError:
        pass
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        try:
            yield json.loads(line)
        except json.JSONDecodeError:
            continue


# A structured log line: the worker-daemon writes JSON, an operator may keep
# key=value text. Both are read for the same fields.
_LOG_FIELD = re.compile(r'"([a-z0-9_.]+)"\s*:\s*("(?:[^"\\]|\\.)*"|[-+]?\d+(?:\.\d+)?(?:[eE][-+]?\d+)?|true|false|null)')
_KV_FIELD = re.compile(r'(?:^|[\s,{])([a-z0-9_.]+)=("[^"]*"|\S+)')


def _log_fields(line: str) -> dict[str, Any]:
    stripped = line.lstrip()
    if stripped.startswith("{"):
        try:
            parsed = json.loads(stripped)
            if isinstance(parsed, dict):
                return parsed
        except json.JSONDecodeError:
            pass
    out: dict[str, Any] = {}
    for m in _LOG_FIELD.finditer(line):
        key, raw = m.group(1), m.group(2)
        try:
            out[key] = json.loads(raw)
        except json.JSONDecodeError:
            out[key] = raw.strip('"')
    if not out:
        for m in _KV_FIELD.finditer(line):
            key, raw = m.group(1), m.group(2).strip('"')
            out[key] = raw
    return out


def _attempt_record(fields: dict[str, Any]) -> dict[str, Any] | None:
    """A worker-daemon ``attempt_resources`` log line as a flat record, when
    the line carries the peaks it reports."""
    peaks = ("peak_cpu", "peak_mem_gib", "peak_disk_gib", "cpu_peak", "mem_peak_gib", "disk_peak_gib", "peak")
    if not any(_get(fields, k) is not None for k in peaks):
        return None
    rec: dict[str, Any] = {}
    for src, dst in (("job_id", "job"), ("job", "job"), ("attempt", "attempt"), ("deploy_env", "deploy_env"),
                     ("worker_id", "worker"), ("worker", "worker"), ("outcome", "outcome"),
                     ("yielded", "yielded"), ("yield_reason", "yield_reason")):
        value = _get(fields, src)
        if value is not None and dst not in rec:
            rec[dst] = value
    peak_dict = _get(fields, "peak")
    if isinstance(peak_dict, dict):
        rec["peak"] = peak_dict
    for src, dst in (("peak_cpu", "peak_cpu"), ("peak_mem_gib", "peak_mem_gib"), ("peak_disk_gib", "peak_disk_gib"),
                     ("cpu_peak", "peak_cpu"), ("mem_peak_gib", "peak_mem_gib"), ("disk_peak_gib", "peak_disk_gib"),
                     ("peak.cpu", "peak_cpu"), ("peak.mem_gib", "peak_mem_gib"), ("peak.disk_gib", "peak_disk_gib")):
        value = _get(fields, src)
        if value is not None:
            rec[dst] = value
    for k in ("requested", "request", "bounds", "requires", "allocated", "allocation", "grant"):
        value = _get(fields, k)
        if isinstance(value, dict):
            rec[k] = value
    for src, dst in (("requested.cpu", "min_cpu"), ("requested.mem_gib", "min_mem_gib"),
                     ("requested.disk_gib", "min_disk_gib"), ("max.cpu", "max_cpu"),
                     ("max.mem_gib", "max_mem_gib"), ("max.disk_gib", "max_disk_gib")):
        value = _get(fields, src)
        if value is not None:
            rec[dst] = value
    if "requested" not in rec and isinstance(_get(fields, "max"), dict):
        max_dict = _get(fields, "max")
        for axis in AXES:
            value = _get(max_dict, axis)
            if value is not None:
                rec["max_" + axis] = value
    return rec


def _allocated_record(fields: dict[str, Any]) -> dict[str, Any] | None:
    """The log line's allocated.cpu, allocated.mem_gib and allocated.disk_gib
    as one flat allocated_* record, or None when it names none."""
    rec: dict[str, Any] = {}
    for axis, literal in (("cpu", "allocated.cpu"), ("mem_gib", "allocated.mem_gib"), ("disk_gib", "allocated.disk_gib")):
        value = _get(fields, literal)
        if value is not None:
            rec["allocated_" + axis] = value
    return rec or None


def ingest_text(text: str) -> tuple[list[Observation], list[Deferral]]:
    """Read worker-daemon's structured logs: JSON or key=value lines. Every
    ``attempt_resources`` line gives one observation, and every line naming a
    ``deferral_reason`` or ``yield_reason`` gives one deferral."""
    observations: list[Observation] = []
    deferrals: list[Deferral] = []
    seen: set[tuple[Any, ...]] = set()
    for line in text.splitlines():
        fields = _log_fields(line)
        if not fields:
            continue
        reason = _str(_get(fields, "deferral_reason")) or _str(_get(fields, "deferral.reason"))
        if reason:
            deferrals.append(Deferral(reason=reason, worker=_str(_get(fields, "worker_id") or _get(fields, "worker")),
                                      run=_str(_get(fields, "job_id") or _get(fields, "job"))))
        gave_up = _str(_get(fields, "yield_reason"))
        if gave_up:
            deferrals.append(Deferral(reason=gave_up, worker=_str(_get(fields, "worker_id") or _get(fields, "worker")),
                                      run=_str(_get(fields, "job_id") or _get(fields, "job"))))
        attempt = _attempt_record(fields)
        if attempt is None:
            continue
        allocated = _allocated_record(fields) or {}
        obs = _record({**attempt, **allocated})
        if obs is None:
            continue
        key = _key(obs)
        if key in seen:
            continue
        seen.add(key)
        observations.append(obs)
    return observations, deferrals


def _key(obs: Observation) -> tuple[Any, ...]:
    """The identity of one observation, so a record read from two sources
    (a log line and an OpenObserve export of it) counts once."""
    return (obs.run, obs.attempt, obs.worker, tuple(sorted(obs.peak.items())), tuple(sorted(obs.requested_min.items())))


@dataclass
class Calibration:
    """The recommended {min, max} range of one axis."""

    axis: str
    samples: int
    recommended_min: float | None = None
    recommended_max: float | None = None
    observed_p50: float | None = None
    observed_p95: float | None = None
    requested_min_p50: float | None = None
    requested_min_p95: float | None = None
    requested_max_p95: float | None = None
    note: str = ""

    def as_dict(self) -> dict[str, Any]:
        return {
            "axis": self.axis, "samples": self.samples,
            "recommended": {"min": self.recommended_min, "max": self.recommended_max},
            "observed_peak": {"p50": self.observed_p50, "p95": self.observed_p95},
            "requested": {"min_p50": self.requested_min_p50, "min_p95": self.requested_min_p95,
                          "max_p95": self.requested_max_p95},
            "note": self.note,
        }


def _round2(v: float | None) -> float | None:
    if v is None or not math.isfinite(v):
        return None
    return round(v, 2)


def calibrate(observations: Iterable[Observation]) -> list[Calibration]:
    """The p50/p95 observed peaks against the requested bounds, per axis, and
    a recommended {min, max}.

    The recommended min is the p95 of observed peaks: the least that admits
    all but a handful of runs; it never falls below half the least min the
    runs asked for, so a generous request is not cut to a fragment. The
    recommended max is the largest observed peak, raised to the widest max
    the runs asked for unless that is an outlier above the busiest peak,
    so a range never shrinks below what a run used and keeps the room
    the runs asked for when it is reasonable. Both are rounded up to the
    axis's step: a whole CPU, a tenth of a GiB of memory and one GiB of
    disk.
    """
    rows: list[Calibration] = []
    observations = list(observations)
    for axis in AXES:
        peaks = [n for o in observations if axis in o.peak and (n := _num(o.peak[axis])) is not None]
        if not peaks:
            rows.append(Calibration(axis=axis, samples=0, note="no observed peaks"))
            continue
        mins = [n for o in observations if axis in o.requested_min and (n := _num(o.requested_min[axis])) is not None]
        maxes = [n for o in observations if axis in o.requested_max and (n := _num(o.requested_max[axis])) is not None]
        p50 = percentile(peaks, 50)
        p95 = percentile(peaks, MIN_PERCENTILE)
        cal = Calibration(
            axis=axis, samples=len(peaks),
            observed_p50=_round2(p50),
            observed_p95=_round2(p95),
            requested_min_p50=None if not mins else _round2(percentile(mins, 50)),
            requested_min_p95=None if not mins else _round2(percentile(mins, MIN_PERCENTILE)),
            requested_max_p95=None if not maxes else _round2(percentile(maxes, MIN_PERCENTILE)),
        )
        high = _largest(peaks)
        floor = MIN_FLOOR_SHARE * _smallest(mins) if mins else 0.0
        rec_min = _largest([p95 if p95 is not None else 0.0, floor, 0.0])
        rec_max = high
        widest = _largest(maxes) if maxes else high
        # Keep the room the runs asked for, unless the widest request is an
        # outlier: above the busiest peak by more than half of it, or ten,
        # whichever is larger.
        room = 0.5 * high
        if not math.isfinite(room):
            room = math.inf
        elif room < 10.0:
            room = 10.0
        over = widest - high
        if maxes and not math.isnan(over) and over <= room:
            rec_max = widest
        rec_min = _ceil_axis(axis, rec_min)
        rec_max = _largest([_ceil_axis(axis, rec_max), rec_min])
        cal.recommended_min, cal.recommended_max = rec_min, rec_max
        if rec_min - high > 0.0:
            cal.note = "the requested min is above every observed peak"
        elif rec_max < widest:
            cal.note = "the widest requested max is an outlier above the busiest peak: capped"
        rows.append(cal)
    return rows


def _largest(values: Iterable[float]) -> float:
    """The largest of values, the last of their sorted order."""
    ordered = sorted(n for v in values if (n := _num(v)) is not None)
    return ordered[-1] if ordered else 0.0


def _smallest(values: Iterable[float]) -> float:
    """The smallest of values, the first of their sorted order."""
    ordered = sorted(n for v in values if (n := _num(v)) is not None)
    return ordered[0] if ordered else 0.0


def _ceil_axis(axis: str, v: float) -> float:
    if not math.isfinite(v) or v <= 0:
        return 0.0
    step = {"cpu": 1.0, "mem_gib": 0.1, "disk_gib": 1.0}[axis]
    scaled = v / step
    if not math.isfinite(scaled):
        return v
    return math.ceil(round(scaled, 6)) * step


@dataclass
class Report:
    """What the analyzer says: the deferrals by reason, the calibration per
    axis, and the fleet's pressure state now."""

    observations: list[Observation] = field(default_factory=list)
    deferrals: list[Deferral] = field(default_factory=list)
    calibration: list[Calibration] = field(default_factory=list)
    pressure: list[dict[str, Any]] = field(default_factory=list)

    def deferral_counts(self) -> dict[str, int]:
        """Admission deferrals by typed reason, most frequent first."""
        counts: dict[str, int] = {}
        for d in self.deferrals:
            counts[d.reason] = counts.get(d.reason, 0) + 1
        return dict(sorted(counts.items(), key=lambda kv: (-kv[1], kv[0])))

    def as_dict(self) -> dict[str, Any]:
        return {
            "observations": len(self.observations),
            "deferrals": {
                "total": len(self.deferrals),
                "by_reason": [{"reason": r, "count": c, "text": DEFERRAL_TEXT.get(r, r)}
                              for r, c in self.deferral_counts().items()],
            },
            "calibration": [c.as_dict() for c in self.calibration],
            "pressure": self.pressure,
        }

    def terminal(self) -> str:
        """The report for an operator's terminal."""
        out = [f"resource telemetry: {len(self.observations)} attempt(s) with peaks, "
               f"{len(self.deferrals)} admission deferral(s)"]
        counts = self.deferral_counts()
        if counts:
            out.append("")
            out.append("admission deferrals by reason:")
            for reason, n in counts.items():
                out.append(f"  {reason:<18} {n:>5}  {DEFERRAL_TEXT.get(reason, reason)}")
        if self.pressure:
            out.append("")
            out.append("worker pressure:")
            for w in self.pressure:
                gate = "open" if _get(w, "gate_open") else f"closed ({_get(w, 'deferral_reason') or 'no reason given'})"
                out.append(f"  {_get(w, 'worker') or 'unnamed':<20} pressure={_get(w, 'pressure') or 'unknown':<9} gate={gate}")
        out.append("")
        out.append(f"calibrated {{min, max}} bounds (observed p50/p95 vs requested):")
        for c in self.calibration:
            if c.samples == 0:
                out.append(f"  {c.axis:<9} no observed peaks; keeping the request")
                continue
            req_min = _fmt(c.requested_min_p50)
            rec_min, rec_max = _fmt(c.recommended_min), _fmt(c.recommended_max)
            out.append(f"  {c.axis:<9} peak p50={_fmt(c.observed_p50)} p95={_fmt(c.observed_p95)}"
                       f"  requested min p50={req_min}"
                       f"  ->  recommended min={rec_min} max={rec_max}  ({c.samples} run(s))")
            if c.note:
                out.append(f"  {'':<9} {c.note}")
        if not any(c.samples for c in self.calibration):
            out.append("")
            out.append("no observations: point --sortie-state or --openobserve at a Sortie state"
                       " or OpenObserve answer that carries peaks (allocated/peak resource telemetry)")
        return "\n".join(out)


def _fmt(v: float | None) -> str:
    if v is None:
        return "-"
    return f"{v:g}"


def _pressure_of(doc: Any) -> list[dict[str, Any]]:
    """The pressure state each remote worker's declaration reports."""
    out: list[dict[str, Any]] = []
    for d in _walk(doc):
        decl = _get(d, "declaration")
        if not isinstance(decl, dict) or not any(_get(decl, k) is not None for k in ("pressure", "pressure_gate_open", "deferral_reason")):
            continue
        gate = _get(decl, "pressure_gate_open")
        out.append({
            "worker": _str(_get(d, "id") or _get(d, "name") or _get(decl, "worker_id")),
            "pressure": _str(_get(decl, "pressure")),
            "gate_open": gate is not False,
            "deferral_reason": _str(_get(decl, "deferral_reason")),
            "free": _term(_get(decl, "free")),
        })
    return out


def analyze(documents: Iterable[Any] = (), logs: Iterable[str] = ()) -> Report:
    """The report over every JSON document and every block of worker logs:
    each observation counts once, however many sources carried it."""
    report = Report()
    seen: set[tuple[Any, ...]] = set()

    def add(observations: Iterable[Observation]) -> None:
        for obs in observations:
            key = _key(obs)
            if key in seen:
                continue
            seen.add(key)
            report.observations.append(obs)

    for doc in documents:
        observations, deferrals = record(doc)
        add(observations)
        report.deferrals.extend(deferrals)
        report.pressure.extend(_pressure_of(doc))
    for text in logs:
        observations, deferrals = ingest_text(text)
        add(observations)
        report.deferrals.extend(deferrals)
    report.calibration = calibrate(report.observations)
    return report


def read_sources(paths: Iterable[str] = (), logs: Iterable[str] = ()) -> Report:
    """Read each path as JSON (a Sortie state, an OpenObserve answer, or JSON
    lines) and each block of logs as worker-daemon logs."""
    return analyze(read_documents(paths), logs)


def read_logs(path: str) -> str:
    with open(path, encoding="utf-8", errors="replace") as f:  # noqa: PTH123 -- an operator's path
        return f.read()


def read_documents(paths: Iterable[str]) -> list[Any]:
    """The JSON documents each path holds, for the CLI."""
    documents: list[Any] = []
    for path in paths:
        with open(path, encoding="utf-8", errors="replace") as f:  # noqa: PTH123 -- an operator's path
            documents.extend(_json_lines(f.read()))
    return documents
