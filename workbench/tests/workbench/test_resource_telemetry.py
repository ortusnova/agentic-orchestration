"""Closed-loop resource telemetry (adaptive-resource-allocation): admission
deferrals by typed reason, and {min, max} range calibration from the peaks
real runs observed against what they asked for. These tests need nothing but
the module and the CLI."""

from __future__ import annotations

import json

import pytest

from workbench import cli
from workbench.resource_telemetry import (
    Observation,
    analyze,
    calibrate,
    ingest_text,
    percentile,
    read_documents,
    record,
)


def obs(cpu: float | None = None, mem: float | None = None, disk: float | None = None,
        min_cpu: float | None = None, max_cpu: float | None = None, min_mem: float | None = None,
        max_mem: float | None = None, run: str = "ONS-1", worker: str = "talos-gvisor") -> Observation:
    o = Observation(run=run, worker=worker, attempt=1, outcome="succeeded")
    if cpu is not None:
        o.peak["cpu"] = cpu
    if mem is not None:
        o.peak["mem_gib"] = mem
    if disk is not None:
        o.peak["disk_gib"] = disk
    if min_cpu is not None:
        o.requested_min["cpu"] = min_cpu
    if max_cpu is not None:
        o.requested_max["cpu"] = max_cpu
    if min_mem is not None:
        o.requested_min["mem_gib"] = min_mem
    if max_mem is not None:
        o.requested_max["mem_gib"] = max_mem
    return o


def by_axis(rows) -> dict:
    return {c.axis: c for c in rows}


def test_percentile_interpolates_between_ranks():
    assert percentile([], 95) is None
    assert percentile([4], 50) == 4
    assert percentile([1, 2, 3, 4], 50) == 2.5
    assert percentile([1, 2, 3, 4], 0) == 1
    assert percentile([1, 2, 3, 4], 100) == 4
    # The p95 of ten ascending values sits between the ninth and the tenth.
    assert percentile(range(1, 11), 95) == pytest.approx(9.55)


def test_calibration_recommends_min_at_p95_and_max_at_the_busiest_peak():
    # Ten runs: CPU peaks 1..10, each asking for cpu min 2, max 12.
    rows = by_axis(calibrate([obs(cpu=float(i), min_cpu=2, max_cpu=12) for i in range(1, 11)]))
    cpu = rows["cpu"]
    assert cpu.samples == 10
    assert cpu.observed_p50 == 5.5
    assert cpu.observed_p95 == pytest.approx(9.55)
    assert cpu.recommended_min == 10  # p95, rounded up to a whole CPU
    assert cpu.recommended_max == 12  # the request's room: not above 10 + half the peak
    assert cpu.requested_min_p50 == 2
    assert rows["mem_gib"].samples == 0


def test_calibration_caps_an_outlier_max_and_respects_the_requested_floor():
    # The busiest peak is 4 CPUs, but every run asks for max 40: a request
    # above twice the busiest peak is an outlier, and the peak is the max.
    capped = by_axis(calibrate([obs(cpu=2, min_cpu=1, max_cpu=40), obs(cpu=4, min_cpu=1, max_cpu=40)]))["cpu"]
    assert capped.recommended_min == 4
    assert capped.recommended_max == 4
    assert "outlier" in capped.note
    # A run that was granted a generous min is not cut to a fragment: the
    # min stays at least half of what was demanded, here 4 of 8 (the peak
    # is 2, so p95 alone would cut it further).
    floored = by_axis(calibrate([obs(cpu=2, min_cpu=8, max_cpu=16)]))["cpu"]
    assert floored.recommended_min == 4  # half of 8: the floor
    assert floored.note == "the requested min is above every observed peak"
    # Memory and disk round up to their own steps.
    mem = by_axis(calibrate([obs(mem=2.04), obs(mem=2.11)]))["mem_gib"]
    assert mem.recommended_min == 2.2
    disk = by_axis(calibrate([obs(disk=20.2)]))["disk_gib"]
    assert disk.recommended_min == 21


def test_calibration_never_recommends_a_max_below_its_min():
    rows = by_axis(calibrate([obs(cpu=4, min_cpu=8, max_cpu=9)]))
    assert rows["cpu"].recommended_max >= rows["cpu"].recommended_min


def test_record_reads_peaks_beside_requested_bounds_and_allocation():
    doc = {
        "job": "ONS-7", "attempt": 2, "worker": "p1", "deploy_env": "prod", "outcome": "succeeded",
        "requested": {"cpu": {"min": 2, "max": 12}, "mem_gib": 4, "disk_gib": {"min": 10, "max": 40}},
        "allocated": {"cpu": 6, "mem_gib": 4, "disk_gib": 25},
        "peak": {"peak_cpu": 5.5, "peak_mem_gib": 3.25, "peak_disk_gib": 18.0},
    }
    observations, deferrals = record(doc)
    assert len(observations) == 1 and not deferrals
    o = observations[0]
    assert o.run == "ONS-7" and o.attempt == 2 and o.worker == "p1"
    assert o.requested_min == {"cpu": 2, "mem_gib": 4, "disk_gib": 10}
    assert o.requested_max == {"cpu": 12, "mem_gib": 4, "disk_gib": 40}
    assert o.peak == {"cpu": 5.5, "mem_gib": 3.25, "disk_gib": 18.0}
    assert o.allocated == {"cpu": 6, "mem_gib": 4, "disk_gib": 25}


def test_record_reads_flat_peaks_and_min_members():
    observations, _ = record({"job_id": "ONS-8", "peak_cpu": "3.5", "peak_mem_gib": 2, "peak_disk_gib": 7,
                              "min_cpu": 2, "max_cpu": 8})
    o = observations[0]
    assert o.peak == {"cpu": 3.5, "mem_gib": 2.0, "disk_gib": 7.0}
    assert o.requested_min == {"cpu": 2}
    assert o.requested_max == {"cpu": 8}


def test_record_ignores_a_record_without_resource_telemetry():
    observations, deferrals = record({"job": "ONS-9", "outcome": "succeeded", "step": "execute_session"})
    assert observations == [] and deferrals == []


def test_an_openobserve_answer_is_read_through_its_hits():
    answer = {"took": 3, "hits": [
        {"_source": {"job": "A", "peak": {"peak_cpu": 2, "peak_mem_gib": 1, "peak_disk_gib": 3}}},
        {"_source": {"job": "B", "peak": {"peak_cpu": 4, "peak_mem_gib": 1, "peak_disk_gib": 3},
                     "deferral_reason": "psi_mem"}},
    ]}
    report = analyze([answer])
    assert len(report.observations) == 2
    assert report.deferral_counts() == {"psi_mem": 1}


def test_deferrals_are_counted_by_typed_reason():
    state = {
        "workers": {"workers": [
            {"id": "taichi", "declaration": {"pressure": "critical", "pressure_gate_open": False,
                                             "deferral_reason": "psi_mem"}},
            {"id": "p1", "declaration": {"pressure": "critical", "pressure_gate_open": False,
                                         "deferral_reason": "psi_mem"}},
            {"id": "talos", "declaration": {"pressure": "high", "pressure_gate_open": False,
                                            "deferral_reason": "non_sandbox_cpu"}},
            {"id": "idle", "declaration": {"pressure": "ok", "pressure_gate_open": True}},
        ]},
    }
    report = analyze([state])
    # psi_mem twice, non_sandbox_cpu once, most frequent first.
    assert report.deferral_counts() == {"psi_mem": 2, "non_sandbox_cpu": 1}
    assert report.deferrals[0].worker == "taichi"
    # Each worker's live pressure is reported, so an operator sees why.
    pressure = {p["worker"]: p for p in report.pressure}
    assert pressure["taichi"]["pressure"] == "critical" and pressure["taichi"]["gate_open"] is False
    assert pressure["idle"]["gate_open"] is True


def test_a_closed_gate_without_a_reason_is_still_counted():
    report = analyze([{"workers": {"workers": [{"id": "w", "declaration": {"pressure_gate_open": False}}]}}])
    assert report.deferral_counts() == {"pressure_gate": 1}


def test_solver_shortfalls_are_counted_by_axis():
    report = analyze([{"job": "ONS-3", "deferred": [
        {"reason": "reserve_mem", "axis": "mem_gib", "need": 32, "have": 4},
        {"reason": "reserve_disk", "axis": "disk_gib", "need": 100, "have": 20},
    ], "peak": {"peak_cpu": 1}}])
    assert report.deferral_counts() == {"reserve_disk": 1, "reserve_mem": 1}
    assert {d.reason: d.axis for d in report.deferrals} == {"reserve_mem": "mem_gib", "reserve_disk": "disk_gib"}
    assert report.deferrals[0].run == "ONS-3"


LOG_JSON = (
    '{"time":"2026-12-10T10:00:00Z","level":"INFO","msg":"attempt resources","resource_event":"attempt_resources",'
    '"job_id":"ONS-10","attempt":1,"deploy_env":"prod","worker_id":"talos-gvisor","step":"execute_session",'
    '"outcome":"succeeded","requested.cpu":2,"max.cpu":8,"allocated.cpu":4,"peak_cpu":3.5,"peak_mem_gib":3.1,'
    '"peak_disk_gib":7.2}\n'
    '{"level":"INFO","msg":"heartbeat","worker_id":"taichi","deferral_reason":"psi_mem"}\n'
    '{"level":"INFO","msg":"step yielded","job_id":"ONS-11","worker_id":"p1","yield_reason":"psi_io"}\n'
    'level=INFO msg="attempt resources" job_id=ONS-12 worker_id=p1 peak_cpu=2 peak_mem_gib=1 peak_disk_gib=5'
    ' requested.cpu=1 max.cpu=4 allocated.cpu=2\n'
)


def test_worker_logs_give_peaks_deferrals_and_yields():
    observations, deferrals = ingest_text(LOG_JSON)
    assert len(observations) == 2
    first = observations[0]
    assert first.run == "ONS-10" and first.peak == {"cpu": 3.5, "mem_gib": 3.1, "disk_gib": 7.2}
    assert first.requested_min == {"cpu": 2} and first.requested_max == {"cpu": 8}
    assert first.allocated == {"cpu": 4}
    second = observations[1]
    assert second.run == "ONS-12" and second.peak == {"cpu": 2, "mem_gib": 1, "disk_gib": 5}
    assert [(d.reason, d.run) for d in deferrals] == [("psi_mem", None), ("psi_io", "ONS-11")]


def test_logs_and_documents_are_combined_without_double_counting():
    # The same attempt, exported to OpenObserve and also read from its log:
    # it counts once, and ONS-12's log line adds the second.
    document = {"job": "ONS-10", "peak": {"peak_cpu": 3.5, "peak_mem_gib": 3.1, "peak_disk_gib": 7.2},
                "attempt": 1, "worker": "talos-gvisor", "requested": {"cpu": {"min": 2, "max": 8}},
                "allocated": {"cpu": 4}}
    report = analyze([document], [LOG_JSON])
    assert len(report.observations) == 2
    assert report.deferral_counts() == {"psi_io": 1, "psi_mem": 1}
    cpu = by_axis(report.calibration)["cpu"]
    assert cpu.samples == 2
    assert cpu.recommended_max == 8  # the busiest peak is 3.5; the request's 8 is honoured


def test_report_json_names_peaks_requests_and_recommendations():
    report = analyze([{"job": "A", "peak": {"peak_cpu": 3, "peak_mem_gib": 2, "peak_disk_gib": 9},
                       "requested": {"cpu": {"min": 1, "max": 8}}}])
    doc = report.as_dict()
    assert doc["observations"] == 1
    assert doc["deferrals"] == {"total": 0, "by_reason": []}
    cpu = next(c for c in doc["calibration"] if c["axis"] == "cpu")
    assert cpu["recommended"] == {"min": 3, "max": 8}
    assert cpu["observed_peak"] == {"p50": 3.0, "p95": 3.0}
    assert cpu["requested"] == {"min_p50": 1.0, "min_p95": 1.0, "max_p95": 8.0}


def test_terminal_report_reads_plainly():
    report = analyze([{"workers": {"workers": [
        {"id": "taichi", "declaration": {"pressure": "critical", "pressure_gate_open": False,
                                         "deferral_reason": "psi_mem"}}]}},
        {"job": "A", "peak": {"peak_cpu": 3, "peak_mem_gib": 2, "peak_disk_gib": 9},
         "requested": {"cpu": {"min": 1, "max": 8}}}])
    text = report.terminal()
    assert "1 admission deferral(s)" in text
    assert "psi_mem" in text and "memory is stalled" in text
    assert "taichi" in text and "closed (psi_mem)" in text
    # The busiest peak is 3 and the request's max, 8, is honoured: the
    # recommendation keeps the room the run asked for.
    assert "recommended min=3 max=8" in text


def test_terminal_report_says_when_nothing_was_observed():
    text = analyze([]).terminal()
    assert "no observed peaks" in text
    assert "point --sortie-state or --openobserve" in text


def test_cli_resource_telemetry_reads_sources_and_prints_json(tmp_path, capsys):
    state = tmp_path / "state.json"
    state.write_text(json.dumps({"workers": {"workers": [
        {"id": "taichi", "declaration": {"pressure": "critical", "pressure_gate_open": False,
                                         "deferral_reason": "psi_mem"}}]}}))
    openobserve = tmp_path / "oo.jsonl"
    openobserve.write_text(
        json.dumps({"job": "A", "peak": {"peak_cpu": 3, "peak_mem_gib": 2, "peak_disk_gib": 9},
                    "requested": {"cpu": {"min": 1, "max": 8}}}) + "\n"
        + json.dumps({"job": "B", "peak": {"peak_cpu": 5, "peak_mem_gib": 4, "peak_disk_gib": 11}}) + "\n")
    logs = tmp_path / "worker.log"
    logs.write_text(LOG_JSON)
    code = cli.main(["resource-telemetry", "--sortie-state", str(state), "--openobserve", str(openobserve),
                     "--log", str(logs), "--json"])
    assert code == 0
    doc = json.loads(capsys.readouterr().out)
    assert doc["observations"] == 4  # A and B, ONS-10 and ONS-12
    reasons = {r["reason"]: r["count"] for r in doc["deferrals"]["by_reason"]}
    assert reasons == {"psi_io": 1, "psi_mem": 2}  # the state's gate and the log line: plus the log's psi_io
    cpu = next(c for c in doc["calibration"] if c["axis"] == "cpu")
    assert cpu["recommended"]["min"] >= 3 and cpu["recommended"]["max"] >= 5


def test_cli_resource_telemetry_prints_a_terminal_report(capsys, tmp_path):
    state = tmp_path / "state.json"
    state.write_text(json.dumps({"job": "A", "peak": {"peak_cpu": 3, "peak_mem_gib": 2, "peak_disk_gib": 9}}))
    assert cli.main(["resource-telemetry", "--sortie-state", str(state)]) == 0
    out = capsys.readouterr().out
    assert "1 attempt(s) with peaks" in out and "recommended min=3 max=3" in out


def test_cli_resource_telemetry_reports_a_missing_source(capsys, tmp_path):
    assert cli.main(["resource-telemetry", "--sortie-state", str(tmp_path / "absent.json")]) == 2
    assert "resource-telemetry" in capsys.readouterr().err


def test_read_documents_reads_one_file_and_ndjson(tmp_path):
    whole = tmp_path / "whole.json"
    whole.write_text(json.dumps({"job": "A"}))
    lines = tmp_path / "lines.jsonl"
    lines.write_text('{"job": "B"}\n\n{"job": "C"}\nnot json\n')
    docs = read_documents([str(whole), str(lines)])
    assert [d["job"] for d in docs] == ["A", "B", "C"]


def test_negative_and_malformed_numbers_are_ignored():
    observations, _ = record({"job": "A", "peak_cpu": -1, "peak_mem_gib": "oops", "peak_disk_gib": True,
                              "min_cpu": -2})
    assert observations == []


def test_calibrate_handles_empty_nan_none_negative_zero_and_huge_peaks():
    assert [c.samples for c in calibrate([])] == [0, 0, 0]

    # Direct Observation objects with NaN/Inf/negative/None must not crash calibrate.
    bad = [
        Observation(peak={"cpu": float("nan"), "mem_gib": float("inf"), "disk_gib": -5.0},
                    requested_min={"cpu": float("nan")}, requested_max={"cpu": float("inf")}),
        Observation(peak={"cpu": None}, requested_min={"cpu": -1.0}),  # type: ignore[dict-item]
    ]
    rows = by_axis(calibrate(bad))
    assert all(rows[axis].samples == 0 for axis in ("cpu", "mem_gib", "disk_gib"))

    # Mix valid observation with corrupt requested_min/max (NaN/Inf).
    mixed = [
        Observation(peak={"cpu": 2.0}, requested_min={"cpu": float("nan")}, requested_max={"cpu": float("inf")}),
        Observation(peak={"cpu": 0.0, "mem_gib": 0.0, "disk_gib": 0.0}),
    ]
    mixed_rows = by_axis(calibrate(mixed))
    assert mixed_rows["cpu"].samples == 2
    assert mixed_rows["cpu"].requested_min_p50 is None
    assert mixed_rows["cpu"].recommended_min == 2
    assert mixed_rows["mem_gib"].recommended_min == 0.0

    # Huge finite peak near float max must not raise OverflowError in _ceil_axis.
    huge = by_axis(calibrate([Observation(peak={"mem_gib": 1e308})]))
    assert huge["mem_gib"].samples == 1
    assert huge["mem_gib"].recommended_max == 1e308


def test_quoted_keys_nested_json_logs_and_malformed_inputs(tmp_path, capsys):
    # Quoted keys in _first must not raise KeyError.
    quoted = {'"job"': "Q-1", '"requested"': {'"cpu"': {'"min"': 2, '"max"': 6}},
              '"peak"': {'"peak_cpu"': 3}}
    q_obs, _ = record(quoted)
    assert len(q_obs) == 1
    assert q_obs[0].requested_min == {"cpu": 2} and q_obs[0].requested_max == {"cpu": 6}

    # Nested slog JSON, yielded="false" string, quoted message trap, and empty deferred list.
    logs = (
        '{"level":"INFO","msg":"ignoring \\"deferral_reason\\":\\"fake_trap\\"","job_id":"J-1"}\n'
        '{"level":"INFO","msg":"attempt","resource_event":"attempt_resources","job_id":"J-2",'
        '"yielded":"false","peak":{"cpu_peak":2.5,"mem_peak_gib":1.2},"requested":{"cpu":1}}\n'
        'level=INFO msg="attempt resources" job_id=J-3 yielded=false peak_cpu=1.5\n'
        'not-json-or-kv\n'
    )
    observations, deferrals = ingest_text(logs)
    assert len(observations) == 2
    assert observations[0].yielded is False and observations[0].peak == {"cpu": 2.5, "mem_gib": 1.2}
    assert observations[1].yielded is False
    assert deferrals == []

    # Empty deferred list with closed gate still counts as pressure_gate.
    state = {"workers": {"workers": [
        {"id": "w1", "declaration": {"pressure_gate_open": False, "deferred": []}, "deferral_reason": "run_slots"},
        {"id": "w2", "declaration": {"pressure_gate_open": False, "deferral_reason": "swap_in"}},
    ]}}
    rep = analyze([state])
    assert rep.deferral_counts() == {"pressure_gate": 1, "run_slots": 1, "swap_in": 1}
    assert "thrashing" in rep.as_dict()["deferrals"]["by_reason"][2]["text"]

    # Corrupt UTF-8 bytes in log/jsonl must not crash CLI.
    corrupt_log = tmp_path / "corrupt.log"
    corrupt_log.write_bytes(b'\xff\xfe{"job_id":"J-4","peak_cpu":2}\n')
    corrupt_jsonl = tmp_path / "corrupt.jsonl"
    corrupt_jsonl.write_bytes(b'null\n42\n"str"\n{bad json\n{"hits":{"hits":[{"_source":{"job":"H-1","peak_cpu":3}}]}}\n')
    assert cli.main(["resource-telemetry", "--openobserve", str(corrupt_jsonl), "--log", str(corrupt_log), "--json"]) == 0
    out = json.loads(capsys.readouterr().out)
    assert out["observations"] == 2
