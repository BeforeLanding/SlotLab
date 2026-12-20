#!/usr/bin/env python3
"""Deterministic summarizer for SlotLab M3 A/B/C lock-granularity benchmarks.

Reads manifest.json and raw per-round outputs produced by scripts/bench/run-bench.ps1:
  - manifest.json (drives the expected scenario x strategy x round matrix)
  - raw/<scenario>/<strategy>/<round>/k6-summary.json
  - prom-app1-before.txt, prom-app1-after.txt
  - prom-app2-before.txt, prom-app2-after.txt
  - db-summary.json
  - reconciler-java.json
  - reconcile-sql.txt
  - lock-waits.jsonl (non-hotspot scenarios)
  - hotspot-rounds.json (hotspot scenario)

Enforces strict M3 evidence, completeness, and statistical rules:
  - Generates the expected (scenario x strategy x round) checklist from manifest.json.
  - Distinguishes "measured 0", "sample failed", and "missing file".
  - Any missing expected round, missing evidence file, failed lock-wait sampling,
    DB/k6 mismatch, incomplete/duplicate/failed hotspot sub-rounds, reconciler failure,
    or A/B/C request-input mismatch marks the affected round / comparison group INVALID
    and EXCLUDES it from strategy-level comparison.
  - Throughput wording: fixed arrival window initiated holds completed including
    gracefulStop / arrival window seconds (cross-checked against DB distinct IDs).
  - P99 reported ONLY for HTTP 201 holds with sample count >= 100.
  - Hold retry rate = (hold.retried_requests delta across both instances) /
    (booking.operation{operation="hold"} delta across both instances, post-validation).
  - Hold card-reselect rate = (hold.reselected_requests delta across both instances) /
    (booking.operation{operation="hold"} delta across both instances, post-validation).
"""

from __future__ import annotations

import argparse
import json
import math
import re
import statistics
from collections import defaultdict
from pathlib import Path
from typing import Any

MIN_P99_SAMPLES = 100
SCENARIO_SLUGS = {
    "multi-card": "same-pool-multi-card",
    "same-pool-multi-card": "same-pool-multi-card",
    "mixed": "mixed-lengths",
    "mixed-lengths": "mixed-lengths",
    "hotspot": "hotspot",
}
PROM_LINE_RE = re.compile(
    r'^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{([^}]*)\})?\s+([-+]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][-+]?\d+)?|NaN|\+Inf|-Inf)$'
)
LABEL_RE = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:\\.|[^"\\])*)"')


def parse_prometheus_text(text: str) -> list[tuple[str, dict[str, str], float]]:
    samples: list[tuple[str, dict[str, str], float]] = []
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        match = PROM_LINE_RE.match(line)
        if not match:
            continue
        metric_name, raw_labels, raw_value = match.groups()
        try:
            value = float(raw_value)
        except ValueError:
            continue
        if math.isnan(value) or math.isinf(value):
            continue
        labels: dict[str, str] = {}
        if raw_labels:
            for k, v in LABEL_RE.findall(raw_labels):
                labels[k] = v.replace('\\"', '"').replace("\\\\", "\\")
        samples.append((metric_name, labels, value))
    return samples


def index_prometheus(samples: list[tuple[str, dict[str, str], float]]) -> dict[tuple[str, tuple[tuple[str, str], ...]], float]:
    indexed: dict[tuple[str, tuple[tuple[str, str], ...]], float] = {}
    for name, labels, value in samples:
        key = (name, tuple(sorted(labels.items())))
        indexed[key] = value
    return indexed


def compute_prom_delta(
    before_texts: list[str], after_texts: list[str]
) -> dict[tuple[str, tuple[tuple[str, str], ...]], float]:
    if len(before_texts) != len(after_texts):
        raise ValueError("Mismatched before/after Prometheus snapshot counts")
    total_delta: dict[tuple[str, tuple[tuple[str, str], ...]], float] = defaultdict(float)
    for b_text, a_text in zip(before_texts, after_texts):
        b_idx = index_prometheus(parse_prometheus_text(b_text))
        a_idx = index_prometheus(parse_prometheus_text(a_text))
        for key, a_val in a_idx.items():
            b_val = b_idx.get(key, 0.0)
            diff = a_val - b_val
            if diff >= 0:
                total_delta[key] += diff
    return dict(total_delta)


def sum_metric(
    deltas: dict[tuple[str, tuple[tuple[str, str], ...]], float],
    metric_name: str,
    required_labels: dict[str, str] | None = None,
) -> float:
    total = 0.0
    for (name, label_items), val in deltas.items():
        if name != metric_name:
            continue
        if required_labels:
            label_dict = dict(label_items)
            if any(label_dict.get(k) != v for k, v in required_labels.items()):
                continue
        total += val
    return total


def group_metric_by_label(
    deltas: dict[tuple[str, tuple[tuple[str, str], ...]], float],
    metric_name: str,
    group_label: str,
    required_labels: dict[str, str] | None = None,
) -> dict[str, float]:
    grouped: dict[str, float] = defaultdict(float)
    for (name, label_items), val in deltas.items():
        if name != metric_name:
            continue
        label_dict = dict(label_items)
        if required_labels and any(label_dict.get(k) != v for k, v in required_labels.items()):
            continue
        key = label_dict.get(group_label, "unknown")
        grouped[key] += val
    return dict(sorted(grouped.items()))


def parse_duration_seconds(raw: Any) -> float:
    if isinstance(raw, (int, float)):
        return float(raw)
    text = str(raw).strip().lower()
    if text.endswith("ms"):
        return float(text[:-2]) / 1000.0
    if text.endswith("s"):
        return float(text[:-1])
    if text.endswith("m"):
        return float(text[:-1]) * 60.0
    return float(text)


def parse_csv_or_list(raw: Any) -> list[str]:
    if raw is None:
        return []
    if isinstance(raw, list):
        out: list[str] = []
        for item in raw:
            out.extend(p.strip() for p in str(item).split(",") if p.strip())
        return out
    return [p.strip() for p in str(raw).split(",") if p.strip()]


def build_expected_matrix(manifest: dict[str, Any]) -> tuple[list[tuple[str, str, str]], dict[str, Any]]:
    """Build expected (scenario_slug, strategy, round_name) triples from manifest.json."""
    if not manifest:
        return [], {"status": "MISSING", "expected_count": 0, "expected_strategies": [], "expected_hotspot_rounds": None}

    raw_scenarios = parse_csv_or_list(manifest.get("scenarios"))
    strategies = parse_csv_or_list(manifest.get("strategies"))
    rounds_raw = manifest.get("rounds")
    hotspot_rounds_raw = manifest.get("hotspot_rounds")

    if not raw_scenarios or not strategies or not isinstance(rounds_raw, int) or rounds_raw < 1:
        return [], {
            "status": "INVALID",
            "expected_count": 0,
            "expected_strategies": strategies,
            "expected_hotspot_rounds": hotspot_rounds_raw,
        }

    scenarios: list[str] = []
    for s in raw_scenarios:
        slug = SCENARIO_SLUGS.get(s)
        if slug is None:
            return [], {
                "status": "INVALID",
                "error": f"unknown_scenario:{s}",
                "expected_count": 0,
                "expected_strategies": strategies,
                "expected_hotspot_rounds": hotspot_rounds_raw,
            }
        if slug not in scenarios:
            scenarios.append(slug)

    if "hotspot" in scenarios and (not isinstance(hotspot_rounds_raw, int) or hotspot_rounds_raw < 1):
        return [], {
            "status": "INVALID",
            "error": "missing_or_invalid_hotspot_rounds",
            "expected_count": 0,
            "expected_strategies": strategies,
            "expected_hotspot_rounds": hotspot_rounds_raw,
        }

    expected: list[tuple[str, str, str]] = []
    for scenario in scenarios:
        round_names = ["round-1"] if scenario == "hotspot" else [f"round-{i}" for i in range(1, rounds_raw + 1)]
        for round_name in round_names:
            for strategy in strategies:
                expected.append((scenario, strategy, round_name))

    return expected, {
        "status": "OK",
        "expected_count": len(expected),
        "expected_scenarios": scenarios,
        "expected_strategies": strategies,
        "expected_rounds": rounds_raw,
        "expected_hotspot_rounds": hotspot_rounds_raw,
    }


def k6_counter(metrics: dict[str, Any], name: str) -> int:
    entry = metrics.get(name)
    if not entry:
        return 0
    vals = entry.get("values", {})
    return int(round(vals.get("count", 0)))


def k6_trend(metrics: dict[str, Any], name: str) -> dict[str, Any]:
    entry = metrics.get(name)
    if not entry:
        return {"count": 0, "avg": None, "med": None, "p95": None, "p99": None, "p99_valid": False}
    vals = entry.get("values", {})
    count = int(round(vals.get("count", 0)))
    p99_raw = vals.get("p(99)")
    p99_valid = count >= MIN_P99_SAMPLES and p99_raw is not None
    return {
        "count": count,
        "avg": vals.get("avg"),
        "med": vals.get("med"),
        "p95": vals.get("p(95)"),
        "p99": p99_raw if p99_valid else None,
        "p99_valid": p99_valid,
    }


def summarize_lock_waits(jsonl_path: Path) -> dict[str, Any]:
    """Distinguish MISSING vs FAILED (query_ok=false or 0 ticks) vs OK (measured 0 or >0)."""
    if not jsonl_path.exists():
        return {
            "status": "MISSING",
            "sample_ticks": 0,
            "ok_ticks": 0,
            "failed_ticks": 0,
            "ticks_with_waits": 0,
            "total_wait_observations": 0,
            "max_concurrent_waits": None,
            "max_wait_age_secs_at_sample_time": None,
            "by_target": {},
            "errors": [],
        }

    ticks = 0
    ok_ticks = 0
    failed_ticks = 0
    ticks_with_waits = 0
    total_obs = 0
    max_concurrent = 0
    max_age: int | None = None
    by_target: dict[str, int] = defaultdict(int)
    errors: list[str] = []

    for raw in jsonl_path.read_text(encoding="utf-8-sig").splitlines():
        raw = raw.strip()
        if not raw:
            continue
        ticks += 1
        try:
            rec = json.loads(raw)
        except json.JSONDecodeError as ex:
            failed_ticks += 1
            errors.append(f"invalid_json: {ex}")
            continue

        query_ok = rec.get("query_ok")
        if query_ok is not True:
            failed_ticks += 1
            err = rec.get("error") or "query_ok is not true"
            if len(errors) < 5:
                errors.append(str(err))
            continue

        ok_ticks += 1
        waits = rec.get("waits") or []
        if isinstance(waits, dict):
            waits = [waits]
        if waits:
            ticks_with_waits += 1
            total_obs += len(waits)
            max_concurrent = max(max_concurrent, len(waits))
        for w in waits:
            table = w.get("blk_table") or w.get("req_table") or "unknown"
            index = w.get("blk_index") or w.get("req_index") or "unknown"
            by_target[f"{table}.{index}"] += 1
            age = w.get("wait_age_secs_at_sample_time")
            if isinstance(age, (int, float)):
                age_i = int(age)
                max_age = age_i if max_age is None else max(max_age, age_i)

    status = "OK" if (ticks > 0 and failed_ticks == 0) else "FAILED"
    return {
        "status": status,
        "sample_ticks": ticks,
        "ok_ticks": ok_ticks,
        "failed_ticks": failed_ticks,
        "ticks_with_waits": ticks_with_waits,
        "total_wait_observations": total_obs,
        "max_concurrent_waits": max_concurrent if status == "OK" else None,
        "max_wait_age_secs_at_sample_time": max_age,
        "by_target": dict(sorted(by_target.items(), key=lambda kv: (-kv[1], kv[0]))),
        "errors": errors,
    }


def parse_reconcile_sql_clean(sql_out_path: Path) -> dict[str, Any]:
    if not sql_out_path.exists():
        return {"status": "MISSING", "present": False, "clean": False, "details": "missing reconcile-sql.txt"}
    text = sql_out_path.read_text(encoding="utf-8-sig", errors="replace")
    try:
        parsed = json.loads(text)
        if isinstance(parsed, dict) and "clean" in parsed:
            return {"status": "OK" if parsed["clean"] else "FAILED", "present": True, **parsed}
    except json.JSONDecodeError:
        pass
    q_a = q_b = q_c = None
    for line in text.splitlines():
        if line.startswith("QUERY_A_ROWS="):
            q_a = int(line.split("=", 1)[1].strip())
        elif line.startswith("QUERY_B_ROWS="):
            q_b = int(line.split("=", 1)[1].strip())
        elif line.startswith("QUERY_C_ROWS="):
            q_c = int(line.split("=", 1)[1].strip())
    if q_a is not None and q_b is not None and q_c is not None:
        clean = (q_a == 0 and q_b == 0 and q_c == 0)
        return {
            "status": "OK" if clean else "FAILED",
            "present": True,
            "query_a_rows": q_a,
            "query_b_rows": q_b,
            "query_c_rows": q_c,
            "clean": clean,
        }
    return {"status": "FAILED", "present": True, "clean": False, "details": "unparsed reconcile-sql.txt"}


def summarize_hotspot_rounds(hs_path: Path, expected_hotspot_rounds: int | None = None) -> dict[str, Any]:
    if not hs_path.exists():
        return {
            "status": "MISSING",
            "present": False,
            "all_passed": False,
            "expected_rounds": expected_hotspot_rounds,
            "total_rounds": 0,
            "passed_rounds": 0,
            "failed_rounds": 0,
        }
    try:
        data = json.loads(hs_path.read_text(encoding="utf-8-sig"))
    except json.JSONDecodeError as ex:
        return {"status": "FAILED", "present": True, "all_passed": False, "error": str(ex)}

    rounds_list = data.get("rounds")
    if not isinstance(rounds_list, list) or not rounds_list:
        return {"status": "FAILED", "present": True, "all_passed": False, "error": "empty hotspot rounds list"}

    declared_total = data.get("total_rounds")
    target_total = expected_hotspot_rounds if expected_hotspot_rounds is not None else declared_total
    if not isinstance(target_total, int) or target_total < 1:
        return {
            "status": "FAILED",
            "present": True,
            "all_passed": False,
            "error": "missing_expected_hotspot_rounds",
        }

    integrity_errors: list[str] = []
    if declared_total is not None and declared_total != target_total:
        integrity_errors.append(f"declared_total_mismatch:{declared_total}!={target_total}")

    sub_ids: list[Any] = []
    checked_passed = 0
    checked_failed = 0
    sum_201 = 0
    sum_409_nc = 0
    sum_503 = 0
    sum_unexpected = 0
    sum_timeout = 0
    for item in rounds_list:
        sub_ids.append(item.get("sub_round"))
        db_res = item.get("db_reservations")
        db_claims = item.get("db_slot_claims")
        k201 = int(item.get("k6_201", 0))
        k200 = int(item.get("k6_200", 0))
        k409nc = int(item.get("k6_409_no_card", 0))
        k409oth = int(item.get("k6_409_other", 0))
        k503 = int(item.get("k6_503", 0))
        kOther = int(item.get("k6_other", 0))
        kTo = int(item.get("k6_timeout", 0))
        unexp = k200 + k409oth + kOther
        ok = (db_res == 1 and db_claims == 2 and k201 == 1 and (k409nc + k503) == 99 and unexp == 0 and kTo == 0)
        if ok:
            checked_passed += 1
        else:
            checked_failed += 1
        sum_201 += k201
        sum_409_nc += k409nc
        sum_503 += k503
        sum_unexpected += unexp
        sum_timeout += kTo

    expected_id_set = set(range(1, target_total + 1))
    valid_int_ids = [x for x in sub_ids if isinstance(x, int) and not isinstance(x, bool)]
    if len(valid_int_ids) != len(sub_ids):
        integrity_errors.append("non_integer_sub_round_id")
    if len(valid_int_ids) != len(set(valid_int_ids)):
        integrity_errors.append("duplicate_sub_round_ids")
    if len(rounds_list) != target_total or set(valid_int_ids) != expected_id_set:
        integrity_errors.append(
            f"sub_round_set_mismatch:expected=1..{target_total},got={sorted(set(valid_int_ids))},len={len(rounds_list)}"
        )

    all_passed = (len(integrity_errors) == 0 and checked_failed == 0 and checked_passed == target_total)
    return {
        "status": "OK" if all_passed else "FAILED",
        "present": True,
        "all_passed": all_passed,
        "expected_rounds": target_total,
        "total_rounds": len(rounds_list),
        "passed_rounds": checked_passed,
        "failed_rounds": checked_failed,
        "integrity_errors": integrity_errors,
        "sum_k6_201": sum_201,
        "sum_k6_409_no_card": sum_409_nc,
        "sum_k6_503": sum_503,
        "sum_k6_unexpected": sum_unexpected,
        "sum_k6_timeout": sum_timeout,
    }


def make_missing_round(scenario: str, strategy: str, round_name: str) -> dict[str, Any]:
    return {
        "scenario": scenario,
        "strategy": strategy,
        "round": round_name,
        "round_valid": False,
        "invalid_reasons": ["missing_k6_summary"],
        "run_tag": None,
        "sample_idem_keys": None,
        "window_seconds": None,
        "rate_target": None,
        "seed": None,
        "db_evidence_status": "MISSING",
        "prom_evidence_status": "MISSING",
        "k6_hold_201": None,
        "db_created_distinct_ids": None,
        "db_matches_k6": False,
        "created_rps": None,
        "hold_200_replay": 0,
        "hold_409_no_card": 0,
        "hold_409_other": 0,
        "hold_503": 0,
        "hold_other": 0,
        "hold_timeout": 0,
        "dropped_iterations": 0,
        "hold_201_latency_ms": {"count": 0, "avg": None, "med": None, "p95": None, "p99": None, "p99_valid": False},
        "cancel_latency_ms": {"count": 0, "avg": None, "med": None, "p95": None, "p99": None, "p99_valid": False},
        "cancel_200": 0,
        "cancel_other": 0,
        "server_hold_total_post_validation": None,
        "hold_retried_requests": None,
        "hold_reselected_requests": None,
        "hold_retry_total": None,
        "hold_retries_by_reason": None,
        "hold_retry_rate": None,
        "hold_reselect_rate": None,
        "stage_avg_ms": {},
        "card_assigned": {},
        "mixed_by_len": {},
        "long_booking_offered": 0,
        "long_booking_accepted": 0,
        "long_booking_accept_rate": None,
        "innodb_row_lock_delta": {},
        "lock_waits": {"status": "MISSING", "sample_ticks": 0, "ok_ticks": 0, "failed_ticks": 0, "by_target": {}, "max_wait_age_secs_at_sample_time": None},
        "hotspot_rounds_check": {"status": "MISSING", "present": False, "all_passed": False} if scenario == "hotspot" else None,
        "reconciler_java_status": "MISSING",
        "reconciler_java_clean": False,
        "reconciler_java": {"status": "MISSING", "clean": False},
        "reconciler_sql_status": "MISSING",
        "reconciler_sql_clean": False,
        "reconciler_sql": {"status": "MISSING", "clean": False},
    }


def summarize_round(
    round_dir: Path,
    strategy: str,
    scenario: str,
    round_name: str,
    expected_hotspot_rounds: int | None = None,
) -> dict[str, Any]:
    k6_path = round_dir / "k6-summary.json"
    if not k6_path.exists():
        return make_missing_round(scenario, strategy, round_name)

    invalid_reasons: list[str] = []
    k6_data = json.loads(k6_path.read_text(encoding="utf-8-sig"))
    metrics = k6_data.get("metrics", {})
    meta = k6_data.get("slotlab_meta", {})

    is_hotspot = (scenario == "hotspot")
    window_seconds = 1.0 if is_hotspot else parse_duration_seconds(meta.get("duration", "1s"))

    # 1. DB summary evidence
    db_summary_path = round_dir / "db-summary.json"
    if not db_summary_path.exists():
        db_summary: dict[str, Any] = {}
        db_evidence_status = "MISSING"
        db_created = None
        invalid_reasons.append("missing_db_summary")
    else:
        db_summary = json.loads(db_summary_path.read_text(encoding="utf-8-sig"))
        db_created = db_summary.get("distinct_created_reservations")
        if db_created is None:
            db_evidence_status = "MISSING"
            invalid_reasons.append("missing_db_created_count")
        else:
            db_evidence_status = "OK"

    # 2. Prometheus snapshots (all 4 required for non-hotspot scenarios)
    missing_prom_files: list[str] = []
    before_texts: list[str] = []
    after_texts: list[str] = []
    for inst in ("app1", "app2"):
        b_path = round_dir / f"prom-{inst}-before.txt"
        a_path = round_dir / f"prom-{inst}-after.txt"
        if not b_path.exists():
            missing_prom_files.append(b_path.name)
        if not a_path.exists():
            missing_prom_files.append(a_path.name)
        if b_path.exists() and a_path.exists():
            before_texts.append(b_path.read_text(encoding="utf-8-sig"))
            after_texts.append(a_path.read_text(encoding="utf-8-sig"))

    prom_complete = (len(missing_prom_files) == 0)
    if not is_hotspot and not prom_complete:
        invalid_reasons.append("missing_prometheus:" + ",".join(missing_prom_files))
    prom_deltas = compute_prom_delta(before_texts, after_texts) if prom_complete else None
    prom_evidence_status = "OK" if prom_complete else "MISSING"

    strat_tag = strategy.lower()
    hold_201_k6 = k6_counter(metrics, "hold_status_201")
    hold_200_k6 = k6_counter(metrics, "hold_status_200")
    hold_409_no_card = k6_counter(metrics, "hold_status_409_no_card")
    hold_409_other = k6_counter(metrics, "hold_status_409_other")
    hold_503 = k6_counter(metrics, "hold_status_503")
    hold_other = k6_counter(metrics, "hold_status_other")
    hold_timeout = k6_counter(metrics, "hold_timeout")
    dropped_iterations = k6_counter(metrics, "dropped_iterations")

    if db_created is None:
        db_matches_k6 = False
        created_rps = None
    else:
        db_matches_k6 = (int(db_created) == hold_201_k6)
        if not db_matches_k6:
            invalid_reasons.append(f"db_k6_201_mismatch:{db_created}!={hold_201_k6}")
        created_rps = (int(db_created) / window_seconds) if window_seconds > 0 else None

    hold_201_trend = k6_trend(metrics, "hold_201_duration")
    cancel_trend = k6_trend(metrics, "cancel_duration")

    if prom_deltas is not None:
        hold_server_total = int(round(sum_metric(
            prom_deltas,
            "slotlab_booking_operation_seconds_count",
            {"strategy": strat_tag, "operation": "hold"},
        )))
        hold_retried_reqs = int(round(sum_metric(
            prom_deltas,
            "slotlab_booking_hold_retried_requests_total",
            {"strategy": strat_tag},
        )))
        hold_reselected_reqs = int(round(sum_metric(
            prom_deltas,
            "slotlab_booking_hold_reselected_requests_total",
            {"strategy": strat_tag},
        )))
        hold_retries_by_reason = {
            k: int(round(v))
            for k, v in group_metric_by_label(
                prom_deltas,
                "slotlab_booking_retry_total",
                "reason",
                {"strategy": strat_tag, "operation": "hold"},
            ).items()
        }
        hold_retry_total = sum(hold_retries_by_reason.values())
        hold_retry_rate = (hold_retried_reqs / hold_server_total) if hold_server_total > 0 else None
        hold_reselect_rate = (hold_reselected_reqs / hold_server_total) if hold_server_total > 0 else None
        if not is_hotspot and hold_server_total == 0:
            invalid_reasons.append("zero_server_hold_metric_delta")

        stages: dict[str, dict[str, float | int]] = {}
        for stage in ("member_lock", "schedule_lock", "candidate_query", "post_lock_check", "write_sql", "tx_total"):
            cnt = sum_metric(
                prom_deltas,
                "slotlab_booking_stage_duration_seconds_count",
                {"strategy": strat_tag, "operation": "hold", "stage": stage},
            )
            total_sec = sum_metric(
                prom_deltas,
                "slotlab_booking_stage_duration_seconds_sum",
                {"strategy": strat_tag, "operation": "hold", "stage": stage},
            )
            if cnt > 0:
                stages[stage] = {"count": int(round(cnt)), "avg_ms": (total_sec / cnt) * 1000.0}

        card_assigned = {
            k: int(round(v))
            for k, v in group_metric_by_label(
                prom_deltas,
                "slotlab_booking_card_assigned_total",
                "card",
                {"strategy": strat_tag},
            ).items()
        }
    else:
        hold_server_total = None
        hold_retried_reqs = None
        hold_reselected_reqs = None
        hold_retries_by_reason = None
        hold_retry_total = None
        hold_retry_rate = None
        hold_reselect_rate = None
        stages = {}
        card_assigned = {}

    mixed_by_len: dict[str, dict[str, Any]] = {}
    long_offered = 0
    long_accepted = 0
    for n in range(1, 7):
        off = k6_counter(metrics, f"mixed_offered_len_{n}")
        acc = k6_counter(metrics, f"mixed_accepted_len_{n}")
        if off > 0 or acc > 0:
            mixed_by_len[str(n)] = {
                "offered": off,
                "accepted": acc,
                "accept_rate": (acc / off) if off > 0 else None,
            }
            if n >= 4:
                long_offered += off
                long_accepted += acc
    long_accept_rate = (long_accepted / long_offered) if long_offered > 0 else None

    # 3. Reconcilers
    java_rec_path = round_dir / "reconciler-java.json"
    if not java_rec_path.exists():
        java_rec: dict[str, Any] = {"status": "MISSING", "clean": False}
        java_rec_status = "MISSING"
        invalid_reasons.append("missing_reconciler_java")
    else:
        java_rec = json.loads(java_rec_path.read_text(encoding="utf-8-sig"))
        java_rec_status = "OK" if bool(java_rec.get("clean", False)) else "FAILED"
        if java_rec_status != "OK":
            invalid_reasons.append("reconciler_java_failed")

    sql_rec = parse_reconcile_sql_clean(round_dir / "reconcile-sql.txt")
    sql_rec_status = sql_rec["status"]
    if sql_rec_status != "OK":
        invalid_reasons.append(f"reconciler_sql_{sql_rec_status.lower()}")

    # 4. Lock-wait sampler
    lock_waits = summarize_lock_waits(round_dir / "lock-waits.jsonl")
    if not is_hotspot and lock_waits["status"] != "OK":
        invalid_reasons.append(f"lock_waits_{lock_waits['status'].lower()}")

    # 5. Hotspot per-round verification
    hotspot_check = summarize_hotspot_rounds(round_dir / "hotspot-rounds.json", expected_hotspot_rounds) if is_hotspot else None
    if is_hotspot and hotspot_check and hotspot_check["status"] != "OK":
        invalid_reasons.append(f"hotspot_rounds_{hotspot_check['status'].lower()}")

    round_valid = (len(invalid_reasons) == 0)

    return {
        "scenario": scenario,
        "strategy": strategy,
        "round": round_name,
        "round_valid": round_valid,
        "invalid_reasons": invalid_reasons,
        "run_tag": meta.get("runTag"),
        "sample_idem_keys": meta.get("sampleIdemKeys"),
        "window_seconds": window_seconds,
        "rate_target": meta.get("rate"),
        "seed": meta.get("seed"),
        "db_evidence_status": db_evidence_status,
        "prom_evidence_status": prom_evidence_status,
        "k6_hold_201": hold_201_k6,
        "db_created_distinct_ids": db_created,
        "db_matches_k6": db_matches_k6,
        "created_rps": created_rps,
        "hold_200_replay": hold_200_k6,
        "hold_409_no_card": hold_409_no_card,
        "hold_409_other": hold_409_other,
        "hold_503": hold_503,
        "hold_other": hold_other,
        "hold_timeout": hold_timeout,
        "dropped_iterations": dropped_iterations,
        "hold_201_latency_ms": hold_201_trend,
        "cancel_latency_ms": cancel_trend,
        "cancel_200": k6_counter(metrics, "cancel_200"),
        "cancel_other": k6_counter(metrics, "cancel_other"),
        "server_hold_total_post_validation": hold_server_total,
        "hold_retried_requests": hold_retried_reqs,
        "hold_reselected_requests": hold_reselected_reqs,
        "hold_retry_total": hold_retry_total,
        "hold_retries_by_reason": hold_retries_by_reason,
        "hold_retry_rate": hold_retry_rate,
        "hold_reselect_rate": hold_reselect_rate,
        "stage_avg_ms": stages,
        "card_assigned": card_assigned,
        "mixed_by_len": mixed_by_len,
        "long_booking_offered": long_offered,
        "long_booking_accepted": long_accepted,
        "long_booking_accept_rate": long_accept_rate,
        "innodb_row_lock_delta": db_summary.get("innodb_row_lock_delta", {}),
        "lock_waits": lock_waits,
        "hotspot_rounds_check": hotspot_check,
        "reconciler_java_status": java_rec_status,
        "reconciler_java_clean": (java_rec_status == "OK"),
        "reconciler_java": java_rec,
        "reconciler_sql_status": sql_rec_status,
        "reconciler_sql_clean": (sql_rec_status == "OK"),
        "reconciler_sql": sql_rec,
    }


def evaluate_comparison_groups(
    rounds: list[dict[str, Any]], expected_strategies: list[str]
) -> dict[str, dict[str, Any]]:
    """Evaluate every (scenario, round) comparison group for completeness & request-input parity.

    If a comparison group is missing any expected strategy OR has mismatched request keys
    across strategies, mark the group INVALID and propagate invalidation to every round in
    that group so broken comparisons are excluded from strategy-level summaries.
    """
    groups: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in rounds:
        groups[f"{r['scenario']}/{r['round']}"].append(r)

    report: dict[str, dict[str, Any]] = {}
    for key, items in sorted(groups.items()):
        present_k6_strategies = sorted(
            item["strategy"] for item in items if "missing_k6_summary" not in item["invalid_reasons"]
        )
        missing_strategies = [s for s in expected_strategies if s not in present_k6_strategies]
        group_reasons: list[str] = []

        if missing_strategies:
            group_reasons.append("missing_strategies:" + ",".join(missing_strategies))

        sigs = {
            (
                item.get("run_tag"),
                item.get("seed"),
                tuple(item.get("sample_idem_keys") or ()),
            )
            for item in items
            if "missing_k6_summary" not in item["invalid_reasons"]
        }
        has_valid_sig = (
            len(missing_strategies) == 0
            and len(sigs) == 1
            and next(iter(sigs))[0] is not None
            and len(next(iter(sigs))[2]) > 0
        )
        if not missing_strategies and not has_valid_sig:
            group_reasons.append("request_input_key_mismatch")

        group_valid = (len(group_reasons) == 0)
        if not group_valid:
            for item in items:
                for gr in group_reasons:
                    tag = f"group_invalid:{gr}"
                    if tag not in item["invalid_reasons"]:
                        item["invalid_reasons"].append(tag)
                item["round_valid"] = False

        report[key] = {
            "expected_strategies": expected_strategies,
            "present_strategies": present_k6_strategies,
            "missing_strategies": missing_strategies,
            "identical_request_inputs": has_valid_sig,
            "group_valid": group_valid,
            "group_invalid_reasons": group_reasons,
            "run_tags": sorted({str(item.get("run_tag")) for item in items}),
            "seeds": sorted({str(item.get("seed")) for item in items}),
        }
    return report


def fmt_num(val: float | None, digits: int = 2, missing_label: str = "N/A") -> str:
    if val is None:
        return missing_label
    return f"{val:.{digits}f}"


def fmt_pct(val: float | None, missing_label: str = "N/A") -> str:
    if val is None:
        return missing_label
    return f"{val * 100.0:.2f}%"


def fmt_p99(trend: dict[str, Any]) -> str:
    cnt = trend.get("count", 0)
    if not trend.get("p99_valid"):
        return f"N/A (n={cnt} < {MIN_P99_SAMPLES})"
    return f"{trend['p99']:.2f} ms (n={cnt})"


def median_or_none(values: list[float | None]) -> float | None:
    clean = [v for v in values if v is not None]
    return statistics.median(clean) if clean else None


def render_markdown(
    run_dir: Path,
    rounds: list[dict[str, Any]],
    manifest: dict[str, Any],
    manifest_check: dict[str, Any],
    input_parity: dict[str, dict[str, Any]],
) -> str:
    lines: list[str] = []
    lines.append("# SlotLab M3 A/B/C Lock-Granularity Benchmark Summary")
    lines.append("")
    if manifest:
        lines.append("## Environment Manifest")
        lines.append("")
        for k, v in manifest.items():
            lines.append(f"- **{k}**: `{v}`")
        lines.append("")
    else:
        lines.append(f"## Environment Manifest: `{manifest_check['status']}`")
        lines.append("")

    if input_parity:
        lines.append("## A/B/C Comparison Group Completeness & Input Parity Check")
        lines.append("")
        lines.append("| Scenario / Round | Present / Expected Strategies | Input Parity | Group Status | `runTag` | `seed` |")
        lines.append("| :--- | :--- | :--- | :--- | :--- | :--- |")
        for k, v in input_parity.items():
            present = ", ".join(v["present_strategies"]) or "none"
            expected = ", ".join(v["expected_strategies"]) or "none"
            parity_str = "MATCH" if v["identical_request_inputs"] else "MISMATCH"
            status_str = "VALID" if v["group_valid"] else f"INVALID ({'; '.join(v['group_invalid_reasons'])})"
            lines.append(
                f"| `{k}` | {present} / {expected} | {parity_str} | {status_str} | "
                f"{', '.join(v['run_tags'])} | {', '.join(v['seeds'])} |"
            )
        lines.append("")

    by_scenario: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in rounds:
        by_scenario[r["scenario"]].append(r)

    for scenario, s_rounds in sorted(by_scenario.items()):
        lines.append(f"## Scenario: `{scenario}`")
        lines.append("")
        lines.append(
            "> 口径说明：`Created/s = 固定发压窗口内发起、含收尾（gracefulStop）完成的首次创建成功不同预约 ID 数 ÷ 发压窗口秒数`"
            "（按库内起始 ID 水位核对，不含 200 重放与 409 拒绝）；"
            "`创建请求重试率 = 两实例同窗口 hold.retried_requests 增量 ÷ booking.operation{operation=\"hold\"} 增量`；"
            "`选卡重选率 = 两实例同窗口 hold.reselected_requests 增量 ÷ booking.operation{operation=\"hold\"} 增量`"
            "（分母自请求参数与时段窗口校验通过后记录）。缺轮、输入键不一致、证据缺失或采样失败的轮次/对照组标为 `INVALID` 并排除出策略中位数统计。"
        )
        lines.append("")

        by_strat: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for r in s_rounds:
            by_strat[r["strategy"]].append(r)

        if scenario == "hotspot":
            lines.append("### Hotspot Correctness Summary (All Sub-Rounds Checked)")
            lines.append("")
            lines.append("| Strategy | Round Status | Sub-Rounds Passed/Expected | Total 201 | Total 409_NO_CARD | Total 503 | Unexpected / Timeout | Reconcile (Java/SQL) |")
            lines.append("| :--- | :--- | ---: | ---: | ---: | ---: | :--- | :--- |")
            for strat in ("V1_POOL", "V2_CARD", "V2_CARD_HASHED"):
                items = by_strat.get(strat)
                if not items:
                    continue
                r = items[0]
                hs = r.get("hotspot_rounds_check") or {}
                if r["round_valid"] and hs.get("status") == "OK":
                    lines.append(
                        f"| `{strat}` | VALID | "
                        f"{hs['passed_rounds']}/{hs['expected_rounds']} | {hs['sum_k6_201']} | "
                        f"{hs['sum_k6_409_no_card']} | {hs['sum_k6_503']} | "
                        f"{hs['sum_k6_unexpected']} / {hs['sum_k6_timeout']} | "
                        f"{r['reconciler_java_status']} / {r['reconciler_sql_status']} |"
                    )
                else:
                    lines.append(
                        f"| `{strat}` | INVALID ({'; '.join(r['invalid_reasons'])}) | "
                        f"{hs.get('passed_rounds', 0)}/{hs.get('expected_rounds', '?')} ({hs.get('status', 'MISSING')}) | - | - | - | - | "
                        f"{r['reconciler_java_status']} / {r['reconciler_sql_status']} |"
                    )
            lines.append("")
            continue

        lines.append("### Strategy Summary (Median across VALID rounds only)")
        lines.append("")
        lines.append(
            "| Strategy | Valid/Total Rounds | Created/s (med) | 201 P95 (med) | 201 P99 (med) | 409 / 503 / Timeout | "
            "创建请求重试率 | 选卡重选率 | Hold 重试次数 | Dropped | Long(>=4) Accept | Reconcile (Java/SQL) |"
        )
        lines.append(
            "| :--- | ---: | ---: | ---: | :--- | :--- | ---: | ---: | ---: | ---: | ---: | :--- |"
        )
        for strat in ("V1_POOL", "V2_CARD", "V2_CARD_HASHED"):
            items = by_strat.get(strat)
            if not items:
                continue
            valid_items = [x for x in items if x["round_valid"]]
            if not valid_items:
                lines.append(
                    f"| `{strat}` | 0/{len(items)} | INVALID | INVALID | INVALID | - | "
                    f"INVALID | INVALID | - | - | - | FAIL |"
                )
                continue
            rps_med = median_or_none([x["created_rps"] for x in valid_items])
            p95_med = median_or_none([x["hold_201_latency_ms"]["p95"] for x in valid_items])
            p99_vals = [x["hold_201_latency_ms"]["p99"] for x in valid_items if x["hold_201_latency_ms"]["p99_valid"]]
            total_201_n = sum(x["hold_201_latency_ms"]["count"] for x in valid_items)
            p99_str = (
                f"{statistics.median(p99_vals):.2f} ms (sum n={total_201_n})"
                if len(p99_vals) == len(valid_items) and p99_vals
                else f"N/A (sample < {MIN_P99_SAMPLES})"
            )
            c409 = sum(x["hold_409_no_card"] + x["hold_409_other"] for x in valid_items)
            c503 = sum(x["hold_503"] for x in valid_items)
            cto = sum(x["hold_timeout"] for x in valid_items)
            retry_rate_med = median_or_none([x["hold_retry_rate"] for x in valid_items])
            reselect_rate_med = median_or_none([x["hold_reselect_rate"] for x in valid_items])
            retry_total_sum = sum(x["hold_retry_total"] for x in valid_items if x["hold_retry_total"] is not None)
            dropped_sum = sum(x["dropped_iterations"] for x in valid_items)
            long_med = median_or_none([x["long_booking_accept_rate"] for x in valid_items])
            lines.append(
                f"| `{strat}` | {len(valid_items)}/{len(items)} | {fmt_num(rps_med)} | {fmt_num(p95_med)} ms | {p99_str} | "
                f"{c409} / {c503} / {cto} | {fmt_pct(retry_rate_med, 'MISSING')} | {fmt_pct(reselect_rate_med, 'MISSING')} | "
                f"{retry_total_sum} | {dropped_sum} | {fmt_pct(long_med)} | CLEAN / CLEAN |"
            )
        lines.append("")

        lines.append("### Per-Round Details & Lock-Wait Evidence")
        lines.append("")
        lines.append(
            "| Strategy | Round | Status | DB==k6 201 | Created/s | 201 P95 | 201 P99 | "
            "Retry / Reselect Rate | Stage avg ms (`schedule_lock` / `write_sql` / `tx_total`) | "
            "`data_lock_waits` (status / targets) | Max `wait_age_secs` (at sample time) | Card Dist |"
        )
        lines.append(
            "| :--- | :--- | :--- | :--- | ---: | ---: | :--- | :--- | :--- | :--- | :--- | :--- |"
        )
        for r in sorted(s_rounds, key=lambda x: (x["strategy"], x["round"])):
            status_str = "VALID" if r["round_valid"] else f"INVALID ({'; '.join(r['invalid_reasons'])})"
            if r["db_evidence_status"] != "OK":
                k6_val = "-" if r["k6_hold_201"] is None else str(r["k6_hold_201"])
                db_str = f"MISSING ({k6_val}/-)"
            else:
                db_str = f"{'OK' if r['db_matches_k6'] else 'MISMATCH'} ({r['k6_hold_201']}/{r['db_created_distinct_ids']})"

            if r["prom_evidence_status"] != "OK":
                rates_str = "MISSING / MISSING"
                stage_str = "MISSING"
                cards = "MISSING"
            else:
                rates_str = f"{fmt_pct(r['hold_retry_rate'])} / {fmt_pct(r['hold_reselect_rate'])}"
                st = r["stage_avg_ms"]
                sl = fmt_num(st.get("schedule_lock", {}).get("avg_ms"))
                ws = fmt_num(st.get("write_sql", {}).get("avg_ms"))
                tx = fmt_num(st.get("tx_total", {}).get("avg_ms"))
                stage_str = f"{sl} / {ws} / {tx}"
                cards = ", ".join(f"c{k}:{v}" for k, v in r["card_assigned"].items()) or "0"

            lw = r["lock_waits"]
            if lw["status"] == "OK":
                targets = ", ".join(f"{k}:{v}" for k, v in lw["by_target"].items()) or f"0 waits ({lw['ok_ticks']} ticks)"
                lw_str = f"OK: {targets}"
                max_age = (
                    f"{lw['max_wait_age_secs_at_sample_time']}s"
                    if lw["max_wait_age_secs_at_sample_time"] is not None
                    else "0 (measured)"
                )
            else:
                lw_str = f"{lw['status']} (ok={lw['ok_ticks']}, fail={lw['failed_ticks']})"
                max_age = lw["status"]

            lines.append(
                f"| `{r['strategy']}` | `{r['round']}` | {status_str} | {db_str} | "
                f"{fmt_num(r['created_rps'], missing_label='MISSING')} | {fmt_num(r['hold_201_latency_ms']['p95'])} ms | "
                f"{fmt_p99(r['hold_201_latency_ms'])} | {rates_str} | {stage_str} | {lw_str} | {max_age} | {cards} |"
            )
        lines.append("")

    return "\n".join(lines) + "\n"


def discover_and_summarize(run_dir: Path) -> tuple[dict[str, Any], str]:
    raw_root = run_dir / "raw"
    manifest_path = run_dir / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8-sig")) if manifest_path.exists() else {}
    expected_triples, manifest_check = build_expected_matrix(manifest)
    expected_hotspot_rounds = manifest_check.get("expected_hotspot_rounds")
    expected_strategies = manifest_check.get("expected_strategies") or []

    # Collect union of manifest-expected triples AND any discovered k6-summary.json on disk
    discovered_triples: list[tuple[str, str, str]] = []
    if raw_root.exists():
        for k6_file in sorted(raw_root.glob("*/*/*/k6-summary.json")):
            round_dir = k6_file.parent
            discovered_triples.append((round_dir.parent.parent.name, round_dir.parent.name, round_dir.name))

    all_triples: list[tuple[str, str, str]] = []
    seen: set[tuple[str, str, str]] = set()
    for triple in expected_triples + discovered_triples:
        if triple not in seen:
            seen.add(triple)
            all_triples.append(triple)

    rounds: list[dict[str, Any]] = []
    for scenario, strategy, round_name in all_triples:
        round_dir = raw_root / scenario / strategy / round_name
        rounds.append(summarize_round(round_dir, strategy, scenario, round_name, expected_hotspot_rounds))

    if not expected_strategies:
        expected_strategies = sorted({r["strategy"] for r in rounds})
    comparison_groups = evaluate_comparison_groups(rounds, expected_strategies)

    all_groups_valid = len(comparison_groups) > 0 and all(g["group_valid"] for g in comparison_groups.values())
    all_rounds_valid = (
        manifest_check["status"] == "OK"
        and len(rounds) > 0
        and all(r["round_valid"] for r in rounds)
        and all_groups_valid
    )
    all_reconcilers_clean = (
        len(rounds) > 0 and all(r["reconciler_java_clean"] and r["reconciler_sql_clean"] for r in rounds)
    )

    summary_obj = {
        "run_dir": str(run_dir),
        "manifest": manifest,
        "manifest_check": manifest_check,
        "input_key_parity": comparison_groups,
        "rounds": rounds,
        "all_groups_valid": all_groups_valid,
        "all_rounds_valid": all_rounds_valid,
        "all_reconcilers_clean": all_reconcilers_clean,
    }
    markdown = render_markdown(run_dir, rounds, manifest, manifest_check, comparison_groups)
    return summary_obj, markdown


def main() -> None:
    parser = argparse.ArgumentParser(description="Summarize SlotLab M3 benchmark outputs")
    parser.add_argument("run_dir", type=Path, help="Benchmark run directory containing raw/ and manifest.json")
    args = parser.parse_args()

    summary_obj, markdown = discover_and_summarize(args.run_dir)
    (args.run_dir / "summary.json").write_text(json.dumps(summary_obj, indent=2, ensure_ascii=False), encoding="utf-8")
    (args.run_dir / "summary.md").write_text(markdown, encoding="utf-8")
    print(
        f"Wrote {args.run_dir / 'summary.json'} and {args.run_dir / 'summary.md'} "
        f"({len(summary_obj['rounds'])} rounds, all_valid={summary_obj['all_rounds_valid']})"
    )


if __name__ == "__main__":
    main()
