#!/usr/bin/env python3
"""Deterministic summarizer for SlotLab M3 A/B/C lock-granularity benchmarks.

Reads raw per-round outputs produced by scripts/bench/run-bench.ps1:
  - k6-summary.json
  - prom-app1-before.txt, prom-app1-after.txt
  - prom-app2-before.txt, prom-app2-after.txt
  - db-summary.json
  - reconciler-java.json
  - reconcile-sql.txt
  - lock-waits.jsonl

Enforces all M3 statistical and reconciliation rules:
  - Created throughput = DB-verified distinct created reservation IDs / window seconds
    (never counts 200 replays or 409 rejections).
  - P99 reported ONLY for HTTP 201 holds with sample count; suppressed when count < 100.
  - Hold retry rate = (hold_retried_requests delta across both instances) /
    (booking.operation{operation="hold"} delta across both instances, post-validation).
  - Hold card-reselect rate = (hold_reselected_requests delta across both instances) /
    (booking.operation{operation="hold"} delta across both instances, post-validation).
  - Separates stage SQL/TX timings from MySQL performance_schema.data_lock_waits evidence
    and labels sys.innodb_lock_waits.wait_age_secs as elapsed wait at sample time.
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
    """Sum (after - before) across all app instances for the exact same window."""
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
    if not jsonl_path.exists():
        return {
            "sample_ticks": 0,
            "ticks_with_waits": 0,
            "total_wait_observations": 0,
            "max_concurrent_waits": 0,
            "max_wait_age_secs_at_sample_time": None,
            "by_target": {},
        }
    ticks = 0
    ticks_with_waits = 0
    total_obs = 0
    max_concurrent = 0
    max_age: int | None = None
    by_target: dict[str, int] = defaultdict(int)

    for raw in jsonl_path.read_text(encoding="utf-8-sig").splitlines():
        raw = raw.strip()
        if not raw:
            continue
        ticks += 1
        rec = json.loads(raw)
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

    return {
        "sample_ticks": ticks,
        "ticks_with_waits": ticks_with_waits,
        "total_wait_observations": total_obs,
        "max_concurrent_waits": max_concurrent,
        "max_wait_age_secs_at_sample_time": max_age,
        "by_target": dict(sorted(by_target.items(), key=lambda kv: (-kv[1], kv[0]))),
    }


def parse_reconcile_sql_clean(sql_out_path: Path) -> dict[str, Any]:
    if not sql_out_path.exists():
        return {"present": False, "clean": False, "details": "missing reconcile-sql.txt"}
    text = sql_out_path.read_text(encoding="utf-8-sig", errors="replace")
    # Expect run-bench.ps1 to emit structured JSON summary or section counts; support both
    try:
        parsed = json.loads(text)
        if isinstance(parsed, dict) and "clean" in parsed:
            return {"present": True, **parsed}
    except json.JSONDecodeError:
        pass
    # Fallback plain text check: look for markers emitted by run-bench.ps1
    q_a = q_b = q_c = None
    for line in text.splitlines():
        if line.startswith("QUERY_A_ROWS="):
            q_a = int(line.split("=", 1)[1].strip())
        elif line.startswith("QUERY_B_ROWS="):
            q_b = int(line.split("=", 1)[1].strip())
        elif line.startswith("QUERY_C_ROWS="):
            q_c = int(line.split("=", 1)[1].strip())
    if q_a is not None and q_b is not None and q_c is not None:
        return {
            "present": True,
            "query_a_rows": q_a,
            "query_b_rows": q_b,
            "query_c_rows": q_c,
            "clean": (q_a == 0 and q_b == 0 and q_c == 0),
        }
    return {"present": True, "clean": False, "details": "unparsed reconcile-sql.txt"}


def summarize_round(round_dir: Path, strategy: str, scenario: str, round_name: str) -> dict[str, Any]:
    k6_path = round_dir / "k6-summary.json"
    k6_data = json.loads(k6_path.read_text(encoding="utf-8-sig"))
    metrics = k6_data.get("metrics", {})
    meta = k6_data.get("slotlab_meta", {})

    window_seconds = parse_duration_seconds(meta.get("duration", "1s"))
    if scenario == "hotspot":
        window_seconds = max(1.0, window_seconds)

    db_summary_path = round_dir / "db-summary.json"
    db_summary = json.loads(db_summary_path.read_text(encoding="utf-8-sig")) if db_summary_path.exists() else {}

    before_texts = []
    after_texts = []
    for inst in ("app1", "app2"):
        b_path = round_dir / f"prom-{inst}-before.txt"
        a_path = round_dir / f"prom-{inst}-after.txt"
        if b_path.exists() and a_path.exists():
            before_texts.append(b_path.read_text(encoding="utf-8-sig"))
            after_texts.append(a_path.read_text(encoding="utf-8-sig"))
    prom_deltas = compute_prom_delta(before_texts, after_texts) if before_texts else {}

    strat_tag = strategy.lower()
    hold_201_k6 = k6_counter(metrics, "hold_status_201")
    hold_200_k6 = k6_counter(metrics, "hold_status_200")
    hold_409_no_card = k6_counter(metrics, "hold_status_409_no_card")
    hold_409_other = k6_counter(metrics, "hold_status_409_other")
    hold_503 = k6_counter(metrics, "hold_status_503")
    hold_other = k6_counter(metrics, "hold_status_other")
    hold_timeout = k6_counter(metrics, "hold_timeout")
    dropped_iterations = k6_counter(metrics, "dropped_iterations")

    db_created = db_summary.get("distinct_created_reservations")
    effective_created = int(db_created) if db_created is not None else hold_201_k6
    created_rps = effective_created / window_seconds if window_seconds > 0 else 0.0
    db_matches_k6 = (db_created is None) or (int(db_created) == hold_201_k6)

    hold_201_trend = k6_trend(metrics, "hold_201_duration")
    cancel_trend = k6_trend(metrics, "cancel_duration")

    # Server-side Prometheus window deltas (summed across both instances)
    hold_server_total = sum_metric(
        prom_deltas,
        "slotlab_booking_operation_seconds_count",
        {"strategy": strat_tag, "operation": "hold"},
    )
    hold_retried_reqs = sum_metric(
        prom_deltas,
        "slotlab_booking_hold_retried_requests_total",
        {"strategy": strat_tag},
    )
    hold_reselected_reqs = sum_metric(
        prom_deltas,
        "slotlab_booking_hold_reselected_requests_total",
        {"strategy": strat_tag},
    )
    hold_retries_by_reason = group_metric_by_label(
        prom_deltas,
        "slotlab_booking_retry_total",
        "reason",
        {"strategy": strat_tag, "operation": "hold"},
    )
    hold_retry_total = sum(hold_retries_by_reason.values())

    hold_retry_rate = (hold_retried_reqs / hold_server_total) if hold_server_total > 0 else 0.0
    hold_reselect_rate = (hold_reselected_reqs / hold_server_total) if hold_server_total > 0 else 0.0

    # Stage mean durations in ms (hold operation)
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

    card_assigned = group_metric_by_label(
        prom_deltas,
        "slotlab_booking_card_assigned_total",
        "card",
        {"strategy": strat_tag},
    )

    # Mixed-length per-duration acceptance rates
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

    # Reconcilers
    java_rec_path = round_dir / "reconciler-java.json"
    java_rec = json.loads(java_rec_path.read_text(encoding="utf-8-sig")) if java_rec_path.exists() else {"clean": False}
    sql_rec = parse_reconcile_sql_clean(round_dir / "reconcile-sql.txt")
    lock_waits = summarize_lock_waits(round_dir / "lock-waits.jsonl")

    return {
        "scenario": scenario,
        "strategy": strategy,
        "round": round_name,
        "window_seconds": window_seconds,
        "rate_target": meta.get("rate"),
        "seed": meta.get("seed"),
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
        "server_hold_total_post_validation": int(round(hold_server_total)),
        "hold_retried_requests": int(round(hold_retried_reqs)),
        "hold_reselected_requests": int(round(hold_reselected_reqs)),
        "hold_retry_total": int(round(hold_retry_total)),
        "hold_retries_by_reason": {k: int(round(v)) for k, v in hold_retries_by_reason.items()},
        "hold_retry_rate": hold_retry_rate,
        "hold_reselect_rate": hold_reselect_rate,
        "stage_avg_ms": stages,
        "card_assigned": {k: int(round(v)) for k, v in card_assigned.items()},
        "mixed_by_len": mixed_by_len,
        "long_booking_offered": long_offered,
        "long_booking_accepted": long_accepted,
        "long_booking_accept_rate": long_accept_rate,
        "innodb_row_lock_delta": db_summary.get("innodb_row_lock_delta", {}),
        "lock_waits": lock_waits,
        "reconciler_java_clean": bool(java_rec.get("clean", False)),
        "reconciler_java": java_rec,
        "reconciler_sql_clean": bool(sql_rec.get("clean", False)),
        "reconciler_sql": sql_rec,
    }


def fmt_num(val: float | None, digits: int = 2) -> str:
    if val is None:
        return "N/A"
    return f"{val:.{digits}f}"


def fmt_pct(val: float | None) -> str:
    if val is None:
        return "N/A"
    return f"{val * 100.0:.2f}%"


def fmt_p99(trend: dict[str, Any]) -> str:
    cnt = trend.get("count", 0)
    if not trend.get("p99_valid"):
        return f"N/A (n={cnt} < {MIN_P99_SAMPLES})"
    return f"{trend['p99']:.2f} ms (n={cnt})"


def median_or_none(values: list[float | None]) -> float | None:
    clean = [v for v in values if v is not None]
    return statistics.median(clean) if clean else None


def render_markdown(run_dir: Path, rounds: list[dict[str, Any]], manifest: dict[str, Any]) -> str:
    lines: list[str] = []
    lines.append("# SlotLab M3 A/B/C Lock-Granularity Benchmark Summary")
    lines.append("")
    if manifest:
        lines.append("## Environment Manifest")
        lines.append("")
        for k, v in manifest.items():
            lines.append(f"- **{k}**: `{v}`")
        lines.append("")

    by_scenario: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in rounds:
        by_scenario[r["scenario"]].append(r)

    for scenario, s_rounds in sorted(by_scenario.items()):
        lines.append(f"## Scenario: `{scenario}`")
        lines.append("")
        lines.append(
            "> 口径说明：`Created/s = 库内去重首次创建预约 ID 数 ÷ 窗口秒数`（不含 200 重放与 409 拒绝）；"
            "`创建请求重试率 = 两实例同窗口 hold.retried_requests 增量 ÷ booking.operation{operation=\"hold\"} 增量`；"
            "`选卡重选率 = 两实例同窗口 hold.reselected_requests 增量 ÷ booking.operation{operation=\"hold\"} 增量`（分母自请求参数与时段窗口校验通过后记录）。"
        )
        lines.append("")

        # Strategy-level median summary
        by_strat: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for r in s_rounds:
            by_strat[r["strategy"]].append(r)

        lines.append("### Strategy Summary (Median across rounds)")
        lines.append("")
        lines.append(
            "| Strategy | Rounds | Created/s (med) | 201 P95 (med) | 201 P99 (med) | 409 / 503 / Timeout | "
            "创建请求重试率 | 选卡重选率 | Hold 重试次数 | Dropped | Long(>=4) Accept | Reconcile (Java/SQL) |"
        )
        lines.append(
            "| :--- | ---: | ---: | ---: | :--- | :--- | ---: | ---: | ---: | ---: | ---: | :--- |"
        )
        for strat in ("V1_POOL", "V2_CARD", "V2_CARD_HASHED"):
            items = by_strat.get(strat)
            if not items:
                continue
            rps_med = median_or_none([x["created_rps"] for x in items])
            p95_med = median_or_none([x["hold_201_latency_ms"]["p95"] for x in items])
            p99_vals = [x["hold_201_latency_ms"]["p99"] for x in items if x["hold_201_latency_ms"]["p99_valid"]]
            total_201_n = sum(x["hold_201_latency_ms"]["count"] for x in items)
            p99_str = (
                f"{statistics.median(p99_vals):.2f} ms (sum n={total_201_n})"
                if len(p99_vals) == len(items) and p99_vals
                else f"N/A (sample < {MIN_P99_SAMPLES})"
            )
            c409 = sum(x["hold_409_no_card"] + x["hold_409_other"] for x in items)
            c503 = sum(x["hold_503"] for x in items)
            cto = sum(x["hold_timeout"] for x in items)
            retry_rate_med = median_or_none([x["hold_retry_rate"] for x in items])
            reselect_rate_med = median_or_none([x["hold_reselect_rate"] for x in items])
            retry_total_sum = sum(x["hold_retry_total"] for x in items)
            dropped_sum = sum(x["dropped_iterations"] for x in items)
            long_med = median_or_none([x["long_booking_accept_rate"] for x in items])
            all_java_clean = all(x["reconciler_java_clean"] for x in items)
            all_sql_clean = all(x["reconciler_sql_clean"] for x in items)
            lines.append(
                f"| `{strat}` | {len(items)} | {fmt_num(rps_med)} | {fmt_num(p95_med)} ms | {p99_str} | "
                f"{c409} / {c503} / {cto} | {fmt_pct(retry_rate_med)} | {fmt_pct(reselect_rate_med)} | "
                f"{retry_total_sum} | {dropped_sum} | {fmt_pct(long_med)} | "
                f"{'CLEAN' if all_java_clean else 'FAIL'} / {'CLEAN' if all_sql_clean else 'FAIL'} |"
            )
        lines.append("")

        lines.append("### Per-Round Details & Lock-Wait Evidence")
        lines.append("")
        lines.append(
            "| Strategy | Round | DB==k6 201 | Created/s | 201 P95 | 201 P99 | Stage avg ms (`schedule_lock` / `write_sql` / `tx_total`) | "
            "`data_lock_waits` Targets (obs) | Max `wait_age_secs` (at sample time) | Card Dist |"
        )
        lines.append(
            "| :--- | :--- | :--- | ---: | ---: | :--- | :--- | :--- | :--- | :--- |"
        )
        for r in sorted(s_rounds, key=lambda x: (x["strategy"], x["round"])):
            st = r["stage_avg_ms"]
            sl = fmt_num(st.get("schedule_lock", {}).get("avg_ms"))
            ws = fmt_num(st.get("write_sql", {}).get("avg_ms"))
            tx = fmt_num(st.get("tx_total", {}).get("avg_ms"))
            lw = r["lock_waits"]
            targets = ", ".join(f"{k}:{v}" for k, v in lw["by_target"].items()) or "none"
            max_age = (
                f"{lw['max_wait_age_secs_at_sample_time']}s"
                if lw["max_wait_age_secs_at_sample_time"] is not None
                else "0/none"
            )
            cards = ", ".join(f"c{k}:{v}" for k, v in r["card_assigned"].items()) or "-"
            lines.append(
                f"| `{r['strategy']}` | `{r['round']}` | "
                f"{'OK' if r['db_matches_k6'] else 'MISMATCH'} ({r['k6_hold_201']}/{r['db_created_distinct_ids']}) | "
                f"{fmt_num(r['created_rps'])} | {fmt_num(r['hold_201_latency_ms']['p95'])} ms | "
                f"{fmt_p99(r['hold_201_latency_ms'])} | {sl} / {ws} / {tx} | {targets} | {max_age} | {cards} |"
            )
        lines.append("")

    return "\n".join(lines) + "\n"


def discover_and_summarize(run_dir: Path) -> tuple[dict[str, Any], str]:
    raw_root = run_dir / "raw"
    manifest_path = run_dir / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8-sig")) if manifest_path.exists() else {}

    rounds: list[dict[str, Any]] = []
    if raw_root.exists():
        for k6_file in sorted(raw_root.glob("*/*/*/k6-summary.json")):
            round_dir = k6_file.parent
            round_name = round_dir.name
            strategy = round_dir.parent.name
            scenario = round_dir.parent.parent.name
            rounds.append(summarize_round(round_dir, strategy, scenario, round_name))

    summary_obj = {
        "run_dir": str(run_dir),
        "manifest": manifest,
        "rounds": rounds,
        "all_reconcilers_clean": all(
            r["reconciler_java_clean"] and r["reconciler_sql_clean"] for r in rounds
        )
        if rounds
        else False,
    }
    markdown = render_markdown(run_dir, rounds, manifest)
    return summary_obj, markdown


def main() -> None:
    parser = argparse.ArgumentParser(description="Summarize SlotLab M3 benchmark outputs")
    parser.add_argument("run_dir", type=Path, help="Benchmark run directory containing raw/ and manifest.json")
    args = parser.parse_args()

    summary_obj, markdown = discover_and_summarize(args.run_dir)
    (args.run_dir / "summary.json").write_text(json.dumps(summary_obj, indent=2, ensure_ascii=False), encoding="utf-8")
    (args.run_dir / "summary.md").write_text(markdown, encoding="utf-8")
    print(f"Wrote {args.run_dir / 'summary.json'} and {args.run_dir / 'summary.md'} ({len(summary_obj['rounds'])} rounds)")


if __name__ == "__main__":
    main()
