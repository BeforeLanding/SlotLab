#!/usr/bin/env python3
"""Aggregate and validate SlotLab M4 calendar-cache benchmark artifacts.

Validates manifest completeness, input parity across primary groups (direct-db,
hot-cache, outage-sustained), reconciler cleanliness, and computes:
  - Separate 200 / 503 / other / timeout / k6 dropped_iterations stats (P99 suppressed when n < 100)
  - Calendar DB load reduction rate & MySQL Com_select reduction rate
  - Extra outage latency deltas (outage-sustained vs hot-cache and direct-db) for reads and writes
  - Tomcat busy threads and Hikari connection acquire latency
"""

from __future__ import annotations

import json
import math
import re
import statistics
import sys
from pathlib import Path
from typing import Any


PROM_LINE_RE = re.compile(
    r"^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{([^}]*)\})?\s+([+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?|NaN|\+Inf|-Inf)$"
)
LABEL_RE = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:\\.|[^"\\])*)"')

PRIMARY_GROUPS = ("direct-db", "hot-cache", "outage-sustained")
ALL_GROUPS = ("direct-db", "hot-cache", "outage-pre", "outage-switch", "outage-sustained")


def parse_prometheus(text: str) -> list[tuple[str, dict[str, str], float]]:
    samples: list[tuple[str, dict[str, str], float]] = []
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        m = PROM_LINE_RE.match(line)
        if not m:
            continue
        name, label_str, val_str = m.groups()
        try:
            val = float(val_str)
        except ValueError:
            continue
        if math.isnan(val) or math.isinf(val):
            continue
        labels: dict[str, str] = {}
        if label_str:
            for lk, lv in LABEL_RE.findall(label_str):
                labels[lk] = lv
        samples.append((name, labels, val))
    return samples


def sum_metric(
    samples: list[tuple[str, dict[str, str], float]],
    name: str,
    label_filter: dict[str, str] | None = None,
) -> float:
    total = 0.0
    for s_name, s_labels, val in samples:
        if s_name != name:
            continue
        if label_filter and any(s_labels.get(k) != v for k, v in label_filter.items()):
            continue
        total += val
    return total


def max_metric(
    samples: list[tuple[str, dict[str, str], float]],
    name: str,
    label_filter: dict[str, str] | None = None,
) -> float | None:
    vals = [
        val
        for s_name, s_labels, val in samples
        if s_name == name
        and (not label_filter or all(s_labels.get(k) == v for k, v in label_filter.items()))
    ]
    return max(vals) if vals else None


def prom_delta(
    before_pair: tuple[list, list],
    after_pair: tuple[list, list],
    name: str,
    label_filter: dict[str, str] | None = None,
) -> float:
    b = sum_metric(before_pair[0], name, label_filter) + sum_metric(before_pair[1], name, label_filter)
    a = sum_metric(after_pair[0], name, label_filter) + sum_metric(after_pair[1], name, label_filter)
    return max(0.0, a - b)


def load_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def parse_trend(metrics: dict[str, Any], name: str) -> dict[str, float | int | None]:
    m = metrics.get(name, {})
    vals = m.get("values", {}) if isinstance(m, dict) else {}
    count = int(round(float(vals.get("count", 0)))) if "count" in vals else 0
    if count <= 0:
        return {"count": 0, "avg": None, "med": None, "p95": None, "p99": None, "max": None}
    return {
        "count": count,
        "avg": float(vals["avg"]) if "avg" in vals else None,
        "med": float(vals["med"]) if "med" in vals else None,
        "p95": float(vals["p(95)"]) if "p(95)" in vals else None,
        "p99": float(vals["p(99)"]) if ("p(99)" in vals and count >= 100) else None,
        "max": float(vals["max"]) if "max" in vals else None,
    }


def parse_counter(metrics: dict[str, Any], name: str) -> int:
    m = metrics.get(name, {})
    vals = m.get("values", {}) if isinstance(m, dict) else {}
    return int(round(float(vals.get("count", 0)))) if "count" in vals else 0


def parse_reconcile_java(path: Path) -> tuple[bool, dict[str, Any] | None, str | None]:
    if not path.is_file():
        return False, None, "missing reconcile-java.json"
    try:
        data = load_json(path)
    except Exception as exc:
        return False, None, f"invalid reconcile-java.json: {exc}"
    clean = bool(data.get("clean", False))
    return clean, data, None if clean else "Java reconciler reported anomalies"


def parse_reconcile_sql(path: Path) -> tuple[bool, dict[str, Any] | None, str | None]:
    if not path.is_file():
        return False, None, "missing reconcile-sql.tsv"
    lines = [ln.strip() for ln in path.read_text(encoding="utf-8").splitlines() if ln.strip()]
    expected_header = "overdue_held_count\tquarantined_count\toldest_overdue_expires_at"
    # Queries A, B, and C return 0 rows on a clean DB, so MySQL --batch outputs ONLY Query D (2 lines).
    if len(lines) != 2 or lines[0] != expected_header:
        return False, None, f"SQL reconciler A/B/C anomaly or unexpected output ({len(lines)} lines)"
    values = lines[1].split("\t")
    if len(values) != 3:
        return False, None, "reconcile-sql.tsv Query D column count mismatch"
    try:
        overdue = int(values[0])
        quarantined = int(values[1])
    except ValueError:
        return False, None, f"non-integer Query D counts: {values}"
    row: dict[str, Any] = {
        "overdue_held_count": overdue,
        "quarantined_count": quarantined,
        "oldest_overdue_expires_at": None if values[2] == "NULL" else values[2],
    }
    return True, row, None


def parse_runtime_samples(path: Path) -> dict[str, Any]:
    if not path.is_file():
        return {"present": False, "samples_total": 0, "valid_samples": 0, "scrape_errors": 0}
    busy_app1: list[float] = []
    busy_app2: list[float] = []
    busy_sum: list[float] = []
    hikari_active_vals: list[float] = []
    hikari_pending_vals: list[float] = []
    tomcat_max_cfg = None
    total = 0
    valid = 0
    errors = 0
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line:
            continue
        total += 1
        try:
            rec = json.loads(line)
        except Exception:
            errors += 1
            continue
        a1 = rec.get("app1", {})
        a2 = rec.get("app2", {})
        if not isinstance(a1, dict) or not isinstance(a2, dict) or not a1.get("ok") or not a2.get("ok"):
            errors += 1
            continue
        b1 = a1.get("tomcat_busy")
        b2 = a2.get("tomcat_busy")
        ha1 = a1.get("hikari_active")
        ha2 = a2.get("hikari_active")
        hp1 = a1.get("hikari_pending")
        hp2 = a2.get("hikari_pending")
        if any(v is None for v in (b1, b2, ha1, ha2, hp1, hp2)):
            errors += 1
            continue
        valid += 1
        busy_app1.append(float(b1))
        busy_app2.append(float(b2))
        busy_sum.append(float(b1) + float(b2))
        hikari_active_vals.extend([float(ha1), float(ha2)])
        hikari_pending_vals.extend([float(hp1), float(hp2)])
        for inst in (a1, a2):
            if inst.get("tomcat_max") is not None:
                tomcat_max_cfg = float(inst["tomcat_max"])

    def p95(xs: list[float]) -> float | None:
        if not xs:
            return None
        s = sorted(xs)
        idx = min(len(s) - 1, int(math.ceil(0.95 * len(s))) - 1)
        return s[idx]

    return {
        "present": True,
        "samples_total": total,
        "valid_samples": valid,
        "scrape_errors": errors,
        "tomcat_max_per_instance": tomcat_max_cfg,
        "tomcat_busy_app1_max": max(busy_app1) if busy_app1 else None,
        "tomcat_busy_app2_max": max(busy_app2) if busy_app2 else None,
        "tomcat_busy_total_max": max(busy_sum) if busy_sum else None,
        "tomcat_busy_total_p95": p95(busy_sum),
        "hikari_active_per_instance_max": max(hikari_active_vals) if hikari_active_vals else None,
        "hikari_pending_per_instance_max": max(hikari_pending_vals) if hikari_pending_vals else None,
    }


def has_metric(samples: list[tuple[str, dict[str, str], float]], name: str) -> bool:
    return any(s_name == name for s_name, _, _ in samples)


def validate_mysql_snapshot(data: Any, label: str) -> list[str]:
    errs: list[str] = []
    if not isinstance(data, dict):
        return [f"{label} is not a JSON object"]
    required_int_fields = (
        "Com_select",
        "Questions",
        "reservation_total",
        "reservation_cancelled",
        "slot_claim_total",
    )
    for field in required_int_fields:
        if field not in data or isinstance(data[field], bool) or not isinstance(data[field], (int, float)):
            errs.append(f"{label} missing numeric field {field}")
    return errs


def summarize_window(run_dir: Path, spec: dict[str, Any]) -> dict[str, Any]:
    group = spec["group"]
    round_no = int(spec["round"])
    reconcile_required = bool(spec.get("reconcile_required", True))
    wdir = run_dir / "raw" / group / f"round-{round_no}"

    issues: list[str] = []
    required_files = [
        "k6-summary.json",
        "mysql-before.json",
        "mysql-after.json",
        "prom-app1-before.txt",
        "prom-app2-before.txt",
        "prom-app1-after.txt",
        "prom-app2-after.txt",
        "runtime-samples.jsonl",
    ]
    if group == "outage-switch":
        required_files.append("outage-event.json")

    for fname in required_files:
        if not (wdir / fname).is_file():
            issues.append(f"missing {fname}")

    if issues:
        return {
            "group": group,
            "round": round_no,
            "valid": False,
            "issues": issues,
        }

    try:
        k6 = load_json(wdir / "k6-summary.json")
        mysql_before = load_json(wdir / "mysql-before.json")
        mysql_after = load_json(wdir / "mysql-after.json")
    except Exception as exc:
        return {
            "group": group,
            "round": round_no,
            "valid": False,
            "issues": [f"failed parsing JSON evidence: {exc}"],
        }

    metrics = k6.get("metrics", {}) if isinstance(k6, dict) else {}
    meta = k6.get("slotlab_meta", {}) if isinstance(k6, dict) else {}
    if not isinstance(metrics, dict) or not metrics:
        issues.append("k6-summary.json has missing or empty metrics")
    if not isinstance(meta, dict) or not meta:
        issues.append("k6-summary.json has missing or empty slotlab_meta")

    issues.extend(validate_mysql_snapshot(mysql_before, "mysql-before.json"))
    issues.extend(validate_mysql_snapshot(mysql_after, "mysql-after.json"))

    prom_b1 = parse_prometheus((wdir / "prom-app1-before.txt").read_text(encoding="utf-8"))
    prom_b2 = parse_prometheus((wdir / "prom-app2-before.txt").read_text(encoding="utf-8"))
    prom_a1 = parse_prometheus((wdir / "prom-app1-after.txt").read_text(encoding="utf-8"))
    prom_a2 = parse_prometheus((wdir / "prom-app2-after.txt").read_text(encoding="utf-8"))
    prom_before = (prom_b1, prom_b2)
    prom_after = (prom_a1, prom_a2)

    for label, samples in (
        ("prom-app1-before.txt", prom_b1),
        ("prom-app2-before.txt", prom_b2),
        ("prom-app1-after.txt", prom_a1),
        ("prom-app2-after.txt", prom_a2),
    ):
        if not samples:
            issues.append(f"{label} is empty or has no valid Prometheus samples")

    required_after_prom = (
        "slotlab_calendar_cache_requests_total",
        "slotlab_calendar_read_duration_seconds_count",
        "hikaricp_connections_acquire_seconds_count",
    )
    for label, samples in (("prom-app1-after.txt", prom_a1), ("prom-app2-after.txt", prom_a2)):
        for mname in required_after_prom:
            if not has_metric(samples, mname):
                issues.append(f"{label} missing required metric {mname}")

    runtime = parse_runtime_samples(wdir / "runtime-samples.jsonl")
    if runtime["samples_total"] == 0:
        issues.append("runtime-samples.jsonl is empty")
    elif runtime["valid_samples"] == 0:
        issues.append("runtime-samples.jsonl has 0 valid dual-instance Tomcat/Hikari samples")

    outage_event = None
    if (wdir / "outage-event.json").is_file():
        try:
            outage_event = load_json(wdir / "outage-event.json")
        except Exception as exc:
            issues.append(f"invalid outage-event.json: {exc}")
    if group == "outage-switch":
        if not isinstance(outage_event, dict):
            issues.append("outage-switch missing valid outage-event.json")
        elif outage_event.get("exit_code") != 0:
            issues.append(f"outage-switch docker stop failed (exit_code={outage_event.get('exit_code')})")

    reconcile_java_ok = True
    reconcile_sql_ok = True
    if reconcile_required:
        reconcile_java_ok, _, j_err = parse_reconcile_java(wdir / "reconcile-java.json")
        if j_err:
            issues.append(j_err)
        reconcile_sql_ok, _, s_err = parse_reconcile_sql(wdir / "reconcile-sql.tsv")
        if s_err:
            issues.append(s_err)

    read_200 = parse_counter(metrics, "cal_read_status_200")
    read_503 = parse_counter(metrics, "cal_read_status_503")
    read_other = parse_counter(metrics, "cal_read_status_other")
    read_timeout = parse_counter(metrics, "cal_read_timeout")
    read_total = read_200 + read_503 + read_other + read_timeout
    dropped_iters = parse_counter(metrics, "dropped_iterations")

    read_200_trend = parse_trend(metrics, "cal_read_200_duration")
    read_503_trend = parse_trend(metrics, "cal_read_503_duration")
    if read_total <= 0:
        issues.append("k6-summary.json recorded 0 calendar read requests")
    if read_200 > 0 and read_200_trend["count"] != read_200:
        issues.append(f"k6 cal_read_200_duration count ({read_200_trend['count']}) != cal_read_status_200 ({read_200})")
    if read_503 > 0 and read_503_trend["count"] != read_503:
        issues.append(f"k6 cal_read_503_duration count ({read_503_trend['count']}) != cal_read_status_503 ({read_503})")

    write_hold_201 = parse_counter(metrics, "write_hold_status_201")
    write_hold_409 = parse_counter(metrics, "write_hold_status_409")
    write_hold_503 = parse_counter(metrics, "write_hold_status_503")
    write_hold_other = parse_counter(metrics, "write_hold_status_other")
    write_hold_timeout = parse_counter(metrics, "write_hold_timeout")
    write_cancel_200 = parse_counter(metrics, "write_cancel_status_200")
    write_cancel_other = parse_counter(metrics, "write_cancel_status_other")
    write_cancel_timeout = parse_counter(metrics, "write_cancel_timeout")

    mysql_valid_fields = (
        not validate_mysql_snapshot(mysql_before, "before")
        and not validate_mysql_snapshot(mysql_after, "after")
    )
    if mysql_valid_fields:
        raw_com_select_delta = int(mysql_after["Com_select"]) - int(mysql_before["Com_select"])
        raw_questions_delta = int(mysql_after["Questions"]) - int(mysql_before["Questions"])
        raw_res_delta = int(mysql_after["reservation_total"]) - int(mysql_before["reservation_total"])
        raw_cancel_delta = int(mysql_after["reservation_cancelled"]) - int(mysql_before["reservation_cancelled"])
        if raw_com_select_delta < 0:
            issues.append(f"negative Com_select delta ({raw_com_select_delta})")
        if raw_res_delta < 0:
            issues.append(f"negative reservation_total delta ({raw_res_delta})")
        if raw_cancel_delta < 0:
            issues.append(f"negative reservation_cancelled delta ({raw_cancel_delta})")
        if write_hold_timeout == 0 and raw_res_delta != write_hold_201:
            issues.append(f"DB reservation_total delta ({raw_res_delta}) != k6 write_hold_201 ({write_hold_201})")
        if write_cancel_timeout == 0 and raw_cancel_delta != write_cancel_200:
            issues.append(f"DB reservation_cancelled delta ({raw_cancel_delta}) != k6 write_cancel_200 ({write_cancel_200})")
        com_select_delta = max(0, raw_com_select_delta)
        questions_delta = max(0, raw_questions_delta)
    else:
        com_select_delta = 0
        questions_delta = 0

    db_load_count = int(round(prom_delta(prom_before, prom_after, "slotlab_calendar_db_load_duration_seconds_count")))
    read_dur_count = int(round(prom_delta(prom_before, prom_after, "slotlab_calendar_read_duration_seconds_count")))
    cache_hit = int(round(prom_delta(prom_before, prom_after, "slotlab_calendar_cache_requests_total", {"outcome": "hit"})))
    cache_miss = int(round(prom_delta(prom_before, prom_after, "slotlab_calendar_cache_requests_total", {"outcome": "miss"})))
    cache_coalesced = int(round(prom_delta(prom_before, prom_after, "slotlab_calendar_cache_requests_total", {"outcome": "coalesced"})))
    cache_degraded = int(round(prom_delta(prom_before, prom_after, "slotlab_calendar_cache_requests_total", {"outcome": "degraded_db"})))
    cache_rejected = int(round(prom_delta(prom_before, prom_after, "slotlab_calendar_cache_requests_total", {"outcome": "rejected_overload"})))
    cache_bypass = int(round(prom_delta(prom_before, prom_after, "slotlab_calendar_cache_requests_total", {"outcome": "bypass"})))
    cache_req_total = int(round(prom_delta(prom_before, prom_after, "slotlab_calendar_cache_requests_total")))

    if cache_req_total != read_dur_count:
        issues.append(
            f"server metric conservation mismatch: cache.requests ({cache_req_total}) != read.duration.count ({read_dur_count})"
        )
    if read_timeout == 0 and cache_req_total != read_total:
        issues.append(
            f"request count conservation mismatch: server cache.requests ({cache_req_total}) != k6 read_total ({read_total})"
        )

    inv_ok = int(round(prom_delta(prom_before, prom_after, "slotlab_calendar_cache_invalidation_total", {"outcome": "ok"})))
    inv_err = int(round(prom_delta(prom_before, prom_after, "slotlab_calendar_cache_invalidation_total", {"outcome": "error"})))
    redis_err_get = int(round(prom_delta(prom_before, prom_after, "slotlab_calendar_cache_redis_errors_total", {"op": "get"})))
    redis_err_set = int(round(prom_delta(prom_before, prom_after, "slotlab_calendar_cache_redis_errors_total", {"op": "set"})))
    redis_err_del = int(round(prom_delta(prom_before, prom_after, "slotlab_calendar_cache_redis_errors_total", {"op": "del"})))
    redis_err_decode = int(round(prom_delta(prom_before, prom_after, "slotlab_calendar_cache_redis_errors_total", {"op": "decode"})))

    hikari_acq_count = prom_delta(prom_before, prom_after, "hikaricp_connections_acquire_seconds_count")
    hikari_acq_sum = prom_delta(prom_before, prom_after, "hikaricp_connections_acquire_seconds_sum")
    hikari_acq_mean_ms = (hikari_acq_sum / hikari_acq_count * 1000.0) if hikari_acq_count > 0 else None
    hikari_acq_max_vals = [
        v
        for v in (
            max_metric(prom_after[0], "hikaricp_connections_acquire_seconds_max"),
            max_metric(prom_after[1], "hikaricp_connections_acquire_seconds_max"),
        )
        if v is not None
    ]
    hikari_acq_max_ms = max(hikari_acq_max_vals) * 1000.0 if hikari_acq_max_vals else None

    db_loads_per_read = (db_load_count / read_total) if read_total > 0 else None
    com_select_per_read = (com_select_delta / read_total) if read_total > 0 else None
    hit_rate = (cache_hit / cache_req_total) if cache_req_total > 0 else None

    duration_sec = int(spec["duration_seconds"])
    expected_read_target = int(meta.get("read_rate", 0)) * duration_sec
    read_completion_ratio = (read_total / expected_read_target) if expected_read_target > 0 else None

    fingerprint = {
        "seed": meta.get("seed"),
        "run_tag": meta.get("run_tag"),
        "read_rate": meta.get("read_rate"),
        "write_rate": meta.get("write_rate"),
        "duration": meta.get("duration"),
        "bench_days": meta.get("bench_days"),
    }

    return {
        "group": group,
        "round": round_no,
        "valid": len(issues) == 0,
        "issues": issues,
        "reconcile_java_ok": reconcile_java_ok,
        "reconcile_sql_ok": reconcile_sql_ok,
        "fingerprint": fingerprint,
        "outage_event": outage_event,
        "reads": {
            "total": read_total,
            "status_200": read_200,
            "status_503": read_503,
            "status_other": read_other,
            "timeout": read_timeout,
            "dropped_iterations": dropped_iters,
            "completion_ratio": read_completion_ratio,
            "latency_200_ms": read_200_trend,
            "latency_503_ms": read_503_trend,
        },
        "writes": {
            "hold_201": write_hold_201,
            "hold_409": write_hold_409,
            "hold_503": write_hold_503,
            "hold_other": write_hold_other,
            "hold_timeout": write_hold_timeout,
            "hold_201_ms": parse_trend(metrics, "write_hold_201_duration"),
            "cancel_200": write_cancel_200,
            "cancel_other": write_cancel_other,
            "cancel_timeout": write_cancel_timeout,
            "cancel_200_ms": parse_trend(metrics, "write_cancel_200_duration"),
        },
        "cache": {
            "requests_total": cache_req_total,
            "hit": cache_hit,
            "miss": cache_miss,
            "coalesced": cache_coalesced,
            "degraded_db": cache_degraded,
            "rejected_overload": cache_rejected,
            "bypass": cache_bypass,
            "hit_rate": hit_rate,
            "invalidation_ok": inv_ok,
            "invalidation_error": inv_err,
            "redis_errors": {
                "get": redis_err_get,
                "set": redis_err_set,
                "del": redis_err_del,
                "decode": redis_err_decode,
            },
        },
        "database": {
            "calendar_db_load_count": db_load_count,
            "db_loads_per_read": db_loads_per_read,
            "com_select_delta": com_select_delta,
            "com_select_per_read": com_select_per_read,
            "questions_delta": questions_delta,
            "hikari_acquire_count": int(round(hikari_acq_count)),
            "hikari_acquire_mean_ms": hikari_acq_mean_ms,
            "hikari_acquire_max_ms": hikari_acq_max_ms,
        },
        "runtime": runtime,
    }


def median_or_none(vals: list[float | int | None]) -> float | None:
    clean = [float(v) for v in vals if v is not None]
    return float(statistics.median(clean)) if clean else None


def aggregate_group(rows: list[dict[str, Any]]) -> dict[str, Any]:
    valid_rows = [r for r in rows if r.get("valid")]
    if not valid_rows:
        return {"valid_rounds": 0, "total_rounds": len(rows)}

    return {
        "valid_rounds": len(valid_rows),
        "total_rounds": len(rows),
        "read_total_med": median_or_none([r["reads"]["total"] for r in valid_rows]),
        "read_200_med": median_or_none([r["reads"]["status_200"] for r in valid_rows]),
        "read_503_med": median_or_none([r["reads"]["status_503"] for r in valid_rows]),
        "read_other_sum": sum(r["reads"]["status_other"] for r in valid_rows),
        "read_timeout_sum": sum(r["reads"]["timeout"] for r in valid_rows),
        "dropped_iterations_med": median_or_none([r["reads"]["dropped_iterations"] for r in valid_rows]),
        "completion_ratio_med": median_or_none([r["reads"]["completion_ratio"] for r in valid_rows]),
        "read_200_p50_med": median_or_none([r["reads"]["latency_200_ms"]["med"] for r in valid_rows]),
        "read_200_p95_med": median_or_none([r["reads"]["latency_200_ms"]["p95"] for r in valid_rows]),
        "read_200_p99_med": median_or_none([r["reads"]["latency_200_ms"]["p99"] for r in valid_rows]),
        "read_503_p95_med": median_or_none([r["reads"]["latency_503_ms"]["p95"] for r in valid_rows]),
        "read_503_p99_med": median_or_none([r["reads"]["latency_503_ms"]["p99"] for r in valid_rows]),
        "write_hold_201_med": median_or_none([r["writes"]["hold_201"] for r in valid_rows]),
        "write_hold_201_p95_med": median_or_none([r["writes"]["hold_201_ms"]["p95"] for r in valid_rows]),
        "write_hold_201_p99_med": median_or_none([r["writes"]["hold_201_ms"]["p99"] for r in valid_rows]),
        "write_cancel_200_med": median_or_none([r["writes"]["cancel_200"] for r in valid_rows]),
        "write_cancel_200_p95_med": median_or_none([r["writes"]["cancel_200_ms"]["p95"] for r in valid_rows]),
        "write_cancel_200_p99_med": median_or_none([r["writes"]["cancel_200_ms"]["p99"] for r in valid_rows]),
        "cache_hit_rate_med": median_or_none([r["cache"]["hit_rate"] for r in valid_rows]),
        "cache_hit_med": median_or_none([r["cache"]["hit"] for r in valid_rows]),
        "cache_miss_med": median_or_none([r["cache"]["miss"] for r in valid_rows]),
        "cache_coalesced_med": median_or_none([r["cache"]["coalesced"] for r in valid_rows]),
        "cache_degraded_med": median_or_none([r["cache"]["degraded_db"] for r in valid_rows]),
        "cache_rejected_med": median_or_none([r["cache"]["rejected_overload"] for r in valid_rows]),
        "cache_inv_ok_med": median_or_none([r["cache"]["invalidation_ok"] for r in valid_rows]),
        "cache_inv_err_med": median_or_none([r["cache"]["invalidation_error"] for r in valid_rows]),
        "redis_err_get_med": median_or_none([r["cache"]["redis_errors"]["get"] for r in valid_rows]),
        "redis_err_del_med": median_or_none([r["cache"]["redis_errors"]["del"] for r in valid_rows]),
        "db_load_count_med": median_or_none([r["database"]["calendar_db_load_count"] for r in valid_rows]),
        "db_loads_per_read_med": median_or_none([r["database"]["db_loads_per_read"] for r in valid_rows]),
        "com_select_delta_med": median_or_none([r["database"]["com_select_delta"] for r in valid_rows]),
        "com_select_per_read_med": median_or_none([r["database"]["com_select_per_read"] for r in valid_rows]),
        "hikari_acq_mean_ms_med": median_or_none([r["database"]["hikari_acquire_mean_ms"] for r in valid_rows]),
        "hikari_acq_max_ms_med": median_or_none([r["database"]["hikari_acquire_max_ms"] for r in valid_rows]),
        "tomcat_busy_total_max_med": median_or_none([r["runtime"]["tomcat_busy_total_max"] for r in valid_rows]),
        "tomcat_busy_total_p95_med": median_or_none([r["runtime"]["tomcat_busy_total_p95"] for r in valid_rows]),
        "hikari_active_max_med": median_or_none([r["runtime"]["hikari_active_per_instance_max"] for r in valid_rows]),
        "hikari_pending_max_med": median_or_none([r["runtime"]["hikari_pending_per_instance_max"] for r in valid_rows]),
    }


def check_primary_parity(windows: list[dict[str, Any]], rounds: int) -> tuple[bool, list[str]]:
    errors: list[str] = []
    by_key = {(w["group"], w["round"]): w for w in windows}
    for r in range(1, rounds + 1):
        fps = {}
        for g in PRIMARY_GROUPS:
            w = by_key.get((g, r))
            if not w or not w.get("valid"):
                errors.append(f"round {r} missing valid primary group {g}")
                continue
            fps[g] = w["fingerprint"]
        if len(fps) == len(PRIMARY_GROUPS):
            ref = fps[PRIMARY_GROUPS[0]]
            for g in PRIMARY_GROUPS[1:]:
                if fps[g] != ref:
                    errors.append(f"round {r} input fingerprint mismatch between {PRIMARY_GROUPS[0]} and {g}: {ref} vs {fps[g]}")
    return len(errors) == 0, errors


def compute_comparisons(group_aggs: dict[str, dict[str, Any]]) -> dict[str, Any]:
    direct = group_aggs.get("direct-db", {})
    hot = group_aggs.get("hot-cache", {})
    sustained = group_aggs.get("outage-sustained", {})

    def reduction(base_val: float | None, target_val: float | None) -> float | None:
        if base_val is None or target_val is None or base_val <= 0:
            return None
        return 1.0 - (target_val / base_val)

    def diff(a: float | None, b: float | None) -> float | None:
        if a is None or b is None:
            return None
        return a - b

    return {
        "calendar_db_load_reduction_rate": reduction(
            direct.get("db_loads_per_read_med"),
            hot.get("db_loads_per_read_med"),
        ),
        "mysql_com_select_reduction_rate": reduction(
            direct.get("com_select_per_read_med"),
            hot.get("com_select_per_read_med"),
        ),
        "outage_extra_read_200_p95_vs_hot_ms": diff(
            sustained.get("read_200_p95_med"),
            hot.get("read_200_p95_med"),
        ),
        "outage_extra_read_200_p99_vs_hot_ms": diff(
            sustained.get("read_200_p99_med"),
            hot.get("read_200_p99_med"),
        ),
        "outage_extra_read_200_p95_vs_direct_ms": diff(
            sustained.get("read_200_p95_med"),
            direct.get("read_200_p95_med"),
        ),
        "outage_extra_hold_201_p95_vs_hot_ms": diff(
            sustained.get("write_hold_201_p95_med"),
            hot.get("write_hold_201_p95_med"),
        ),
        "outage_extra_hold_201_p99_vs_hot_ms": diff(
            sustained.get("write_hold_201_p99_med"),
            hot.get("write_hold_201_p99_med"),
        ),
        "outage_extra_cancel_200_p95_vs_hot_ms": diff(
            sustained.get("write_cancel_200_p95_med"),
            hot.get("write_cancel_200_p95_med"),
        ),
        "outage_extra_cancel_200_p99_vs_hot_ms": diff(
            sustained.get("write_cancel_200_p99_med"),
            hot.get("write_cancel_200_p99_med"),
        ),
    }


def fmt(val: float | int | None, digits: int = 2, suffix: str = "") -> str:
    if val is None:
        return "N/A"
    return f"{val:.{digits}f}{suffix}"


def fmt_pct(val: float | None) -> str:
    if val is None:
        return "N/A"
    return f"{val * 100.0:.2f}%"


def render_markdown(summary: dict[str, Any]) -> str:
    m = summary["manifest"]
    aggs = summary["groups"]
    comp = summary["comparisons"]

    lines = [
        f"# SlotLab M4 Calendar Cache Benchmark Summary ({m.get('mode', 'unknown')})",
        "",
        f"- **Git Commit**: `{m.get('git_commit')}`",
        f"- **All Valid**: `{summary['all_valid']}` | **Primary Parity**: `{summary['primary_parity_ok']}`",
        f"- **Workload**: `READ_RATE={m.get('read_rate')} RPS`, `WRITE_RATE={m.get('write_rate')} RPS`, `Measure={m.get('measure_seconds')}s`, `Rounds={m.get('rounds')}`",
        f"- **Pool & Cache**: `Hikari={m.get('hikari_max_pool')}/inst`, `maxConcurrentDbLoads={m.get('max_concurrent_db_loads')}/inst`, `TTL={m.get('ttl_ms')}ms + 0..{m.get('jitter_ms')}ms`, `Redis timeout={m.get('redis_timeout')} / connect={m.get('redis_connect_timeout')}`",
        "",
        "## 1. Group Medians (Reads, Errors & DB Load)",
        "",
        "| Group | Valid | Read 200 | Read 503 | Other/TO | Dropped | 200 P50 (ms) | 200 P95 (ms) | 200 P99 (ms) | 503 P95 (ms) | Hit Rate | db_load/read | Com_select/read |",
        "| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |",
    ]
    for g in ALL_GROUPS:
        a = aggs.get(g, {})
        if a.get("valid_rounds", 0) == 0:
            lines.append(f"| `{g}` | 0/{a.get('total_rounds', 0)} | N/A | N/A | N/A | N/A | N/A | N/A | N/A | N/A | N/A | N/A | N/A |")
            continue
        other_to = f"{a['read_other_sum']}/{a['read_timeout_sum']}"
        lines.append(
            f"| `{g}` | {a['valid_rounds']}/{a['total_rounds']} | {fmt(a['read_200_med'], 0)} | {fmt(a['read_503_med'], 0)} | {other_to} | "
            f"{fmt(a['dropped_iterations_med'], 0)} | {fmt(a['read_200_p50_med'])} | {fmt(a['read_200_p95_med'])} | {fmt(a['read_200_p99_med'])} | "
            f"{fmt(a['read_503_p95_med'])} | {fmt_pct(a['cache_hit_rate_med'])} | {fmt(a['db_loads_per_read_med'], 4)} | {fmt(a['com_select_per_read_med'], 4)} |"
        )

    lines.extend([
        "",
        "## 2. Accompanying Writes, Tomcat Threads & Hikari Acquire Latency",
        "",
        "| Group | Hold 201 | Hold P95 (ms) | Hold P99 (ms) | Cancel 200 | Cancel P95 (ms) | Cancel P99 (ms) | Tomcat Busy Max (2 inst) | Tomcat Busy P95 | Hikari Acq Mean (ms) | Hikari Acq Max (ms) | Hikari Active Max |",
        "| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |",
    ])
    for g in ALL_GROUPS:
        a = aggs.get(g, {})
        if a.get("valid_rounds", 0) == 0:
            continue
        lines.append(
            f"| `{g}` | {fmt(a['write_hold_201_med'], 0)} | {fmt(a['write_hold_201_p95_med'])} | {fmt(a['write_hold_201_p99_med'])} | "
            f"{fmt(a['write_cancel_200_med'], 0)} | {fmt(a['write_cancel_200_p95_med'])} | {fmt(a['write_cancel_200_p99_med'])} | "
            f"{fmt(a['tomcat_busy_total_max_med'], 0)} | {fmt(a['tomcat_busy_total_p95_med'], 1)} | "
            f"{fmt(a['hikari_acq_mean_ms_med'], 3)} | {fmt(a['hikari_acq_max_ms_med'], 2)} | {fmt(a['hikari_active_max_med'], 0)} |"
        )

    lines.extend([
        "",
        "## 3. Cache Outcomes, Invalidations & Redis Errors (Medians)",
        "",
        "| Group | Hit | Miss | Coalesced | Degraded DB | Rejected 503 | Inv OK | Inv Err | Redis GET Err | Redis DEL Err |",
        "| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |",
    ])
    for g in ALL_GROUPS:
        a = aggs.get(g, {})
        if a.get("valid_rounds", 0) == 0:
            continue
        lines.append(
            f"| `{g}` | {fmt(a['cache_hit_med'], 0)} | {fmt(a['cache_miss_med'], 0)} | {fmt(a['cache_coalesced_med'], 0)} | "
            f"{fmt(a['cache_degraded_med'], 0)} | {fmt(a['cache_rejected_med'], 0)} | {fmt(a['cache_inv_ok_med'], 0)} | "
            f"{fmt(a['cache_inv_err_med'], 0)} | {fmt(a['redis_err_get_med'], 0)} | {fmt(a['redis_err_del_med'], 0)} |"
        )

    lines.extend([
        "",
        "## 4. Key Quantitative Comparisons",
        "",
        f"- **Calendar DB Load Reduction Rate** (`1 - hot_cache / direct_db`): **{fmt_pct(comp['calendar_db_load_reduction_rate'])}**",
        f"- **MySQL `Com_select` Reduction Rate** (`1 - hot_cache / direct_db`): **{fmt_pct(comp['mysql_com_select_reduction_rate'])}**",
        f"- **Outage Extra Read-200 Latency vs Hot-Cache**: P95 `+{fmt(comp['outage_extra_read_200_p95_vs_hot_ms'])} ms`, P99 `+{fmt(comp['outage_extra_read_200_p99_vs_hot_ms'])} ms`",
        f"- **Outage Extra Write-Hold-201 Latency vs Hot-Cache**: P95 `+{fmt(comp['outage_extra_hold_201_p95_vs_hot_ms'])} ms`, P99 `+{fmt(comp['outage_extra_hold_201_p99_vs_hot_ms'])} ms`",
        f"- **Outage Extra Write-Cancel-200 Latency vs Hot-Cache**: P95 `+{fmt(comp['outage_extra_cancel_200_p95_vs_hot_ms'])} ms`, P99 `+{fmt(comp['outage_extra_cancel_200_p99_vs_hot_ms'])} ms`",
        "",
    ])

    if summary.get("completeness_errors") or summary["parity_errors"] or any(not w["valid"] for w in summary["windows"]):
        lines.append("## 5. Validation Issues")
        lines.append("")
        for err in summary.get("completeness_errors", []):
            lines.append(f"- COMPLETENESS: {err}")
        for err in summary["parity_errors"]:
            lines.append(f"- PARITY: {err}")
        for w in summary["windows"]:
            if not w["valid"]:
                lines.append(f"- `{w['group']}` round-{w['round']}: {', '.join(w['issues'])}")
        lines.append("")

    return "\n".join(lines)


def check_manifest_completeness(expected_windows: list[dict[str, Any]], rounds: int) -> tuple[bool, list[str]]:
    errors: list[str] = []
    if rounds < 1:
        errors.append(f"invalid rounds={rounds} (expected >= 1)")
        return False, errors

    required_keys = {(g, r) for r in range(1, rounds + 1) for g in ALL_GROUPS}
    seen: dict[tuple[str, int], int] = {}
    for spec in expected_windows:
        key = (str(spec.get("group", "")), int(spec.get("round", 0)))
        seen[key] = seen.get(key, 0) + 1
        if key not in required_keys:
            errors.append(f"unexpected window in manifest: {key[0]} round-{key[1]}")

    for key, count in sorted(seen.items()):
        if count > 1:
            errors.append(f"duplicate window in manifest: {key[0]} round-{key[1]} (count={count})")

    for key in sorted(required_keys):
        if key not in seen:
            errors.append(f"missing expected window in manifest: {key[0]} round-{key[1]}")

    return len(errors) == 0, errors


def summarize_run(run_dir: Path) -> dict[str, Any]:
    manifest_path = run_dir / "manifest.json"
    if not manifest_path.is_file():
        raise FileNotFoundError(f"manifest.json not found in {run_dir}")
    manifest = load_json(manifest_path)
    expected_windows = manifest.get("expected_windows", [])
    rounds = int(manifest.get("rounds", 0))
    if not expected_windows:
        raise ValueError("manifest.json has empty expected_windows")

    completeness_ok, completeness_errors = check_manifest_completeness(expected_windows, rounds)
    windows = [summarize_window(run_dir, spec) for spec in expected_windows]
    parity_ok, parity_errors = check_primary_parity(windows, rounds)

    groups: dict[str, dict[str, Any]] = {}
    for g in ALL_GROUPS:
        g_rows = [w for w in windows if w["group"] == g]
        groups[g] = aggregate_group(g_rows)

    all_valid = completeness_ok and parity_ok and all(w["valid"] for w in windows)
    comparisons = compute_comparisons(groups) if (completeness_ok and parity_ok) else {
        "calendar_db_load_reduction_rate": None,
        "mysql_com_select_reduction_rate": None,
        "outage_extra_read_200_p95_vs_hot_ms": None,
        "outage_extra_read_200_p99_vs_hot_ms": None,
        "outage_extra_read_200_p95_vs_direct_ms": None,
        "outage_extra_hold_201_p95_vs_hot_ms": None,
        "outage_extra_hold_201_p99_vs_hot_ms": None,
        "outage_extra_cancel_200_p95_vs_hot_ms": None,
        "outage_extra_cancel_200_p99_vs_hot_ms": None,
    }

    summary = {
        "manifest": manifest,
        "all_valid": all_valid,
        "completeness_ok": completeness_ok,
        "completeness_errors": completeness_errors,
        "primary_parity_ok": parity_ok,
        "parity_errors": parity_errors,
        "groups": groups,
        "comparisons": comparisons,
        "windows": windows,
    }
    (run_dir / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    (run_dir / "summary.md").write_text(render_markdown(summary), encoding="utf-8")
    return summary


def main() -> int:
    if len(sys.argv) != 2:
        print("Usage: summarize-calendar-bench.py <run_dir>", file=sys.stderr)
        return 2
    run_dir = Path(sys.argv[1]).resolve()
    summary = summarize_run(run_dir)
    print(f"all_valid={summary['all_valid']} primary_parity_ok={summary['primary_parity_ok']}")
    return 0 if summary["all_valid"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
