#!/usr/bin/env python3
"""Unit tests for summarize-calendar-bench.py (including negative fault-injection cases)."""

from __future__ import annotations

import importlib.util
import json
import tempfile
import unittest
from pathlib import Path


SCRIPT_PATH = Path(__file__).with_name("summarize-calendar-bench.py")
SPEC = importlib.util.spec_from_file_location("summarize_calendar_bench", SCRIPT_PATH)
MOD = importlib.util.module_from_spec(SPEC)
assert SPEC and SPEC.loader
SPEC.loader.exec_module(MOD)


def write_window(
    run_dir: Path,
    group: str,
    round_no: int,
    *,
    seed: int = 20260501,
    run_tag: str = "cal-r1",
    read_200: int = 1000,
    read_503: int = 0,
    read_200_p95: float = 10.0,
    read_200_p99: float = 20.0,
    hold_201: int = 50,
    hold_p95: float = 15.0,
    cancel_200: int = 50,
    cancel_p95: float = 12.0,
    db_loads: int = 1000,
    com_select: int = 3000,
    cache_hit: int = 0,
    tomcat_busy: float = 4.0,
    reconcile_required: bool = True,
    reconcile_clean: bool = True,
) -> Path:
    wdir = run_dir / "raw" / group / f"round-{round_no}"
    wdir.mkdir(parents=True, exist_ok=True)
    read_total = read_200 + read_503
    k6 = {
        "slotlab_meta": {
            "scenario": "calendar-read",
            "run_tag": run_tag,
            "bench_days": ["2027-01-06", "2027-01-07", "2027-01-08"],
            "read_rate": 120,
            "write_rate": 6,
            "duration": "60s",
            "seed": seed,
        },
        "metrics": {
            "cal_read_status_200": {"values": {"count": read_200}},
            "cal_read_status_503": {"values": {"count": read_503}},
            "cal_read_status_other": {"values": {"count": 0}},
            "cal_read_timeout": {"values": {"count": 0}},
            "dropped_iterations": {"values": {"count": 0}},
            "cal_read_200_duration": {
                "values": {
                    "count": read_200,
                    "avg": read_200_p95 * 0.5,
                    "med": read_200_p95 * 0.4,
                    "p(95)": read_200_p95,
                    "p(99)": read_200_p99,
                    "max": read_200_p99 * 1.2,
                }
            },
            "cal_read_503_duration": {
                "values": {
                    "count": read_503,
                    "avg": 355.0,
                    "med": 350.0,
                    "p(95)": 370.0,
                    "p(99)": 390.0,
                    "max": 400.0,
                }
            },
            "write_hold_status_201": {"values": {"count": hold_201}},
            "write_hold_201_duration": {
                "values": {"count": hold_201, "avg": 8.0, "med": 7.0, "p(95)": hold_p95, "p(99)": hold_p95 + 5.0, "max": 40.0}
            },
            "write_cancel_status_200": {"values": {"count": cancel_200}},
            "write_cancel_200_duration": {
                "values": {"count": cancel_200, "avg": 6.0, "med": 5.0, "p(95)": cancel_p95, "p(99)": cancel_p95 + 4.0, "max": 30.0}
            },
        },
    }
    (wdir / "k6-summary.json").write_text(json.dumps(k6), encoding="utf-8")
    (wdir / "mysql-before.json").write_text(
        json.dumps({
            "Com_select": 100,
            "Questions": 200,
            "reservation_total": 9,
            "reservation_cancelled": 0,
            "slot_claim_total": 18,
        }),
        encoding="utf-8",
    )
    (wdir / "mysql-after.json").write_text(
        json.dumps({
            "Com_select": 100 + com_select,
            "Questions": 200 + com_select,
            "reservation_total": 9 + hold_201,
            "reservation_cancelled": cancel_200,
            "slot_claim_total": 18,
        }),
        encoding="utf-8",
    )

    prom_before = (
        'slotlab_calendar_db_load_duration_seconds_count{outcome="ok"} 0\n'
        'slotlab_calendar_read_duration_seconds_count{source="cache_hit"} 0\n'
        'slotlab_calendar_cache_requests_total{outcome="hit"} 0\n'
        'slotlab_calendar_cache_requests_total{outcome="bypass"} 0\n'
        "hikaricp_connections_acquire_seconds_count 0\n"
        "hikaricp_connections_acquire_seconds_sum 0\n"
        "hikaricp_connections_acquire_seconds_max 0\n"
    )
    prom_after_half = (
        f'slotlab_calendar_db_load_duration_seconds_count{{outcome="ok"}} {db_loads / 2}\n'
        f'slotlab_calendar_read_duration_seconds_count{{source="cache_hit"}} {read_total / 2}\n'
        f'slotlab_calendar_cache_requests_total{{outcome="hit"}} {cache_hit / 2}\n'
        f'slotlab_calendar_cache_requests_total{{outcome="bypass"}} {(read_total - cache_hit) / 2}\n'
        "hikaricp_connections_acquire_seconds_count 100\n"
        "hikaricp_connections_acquire_seconds_sum 0.05\n"
        "hikaricp_connections_acquire_seconds_max 0.002\n"
    )
    (wdir / "prom-app1-before.txt").write_text(prom_before, encoding="utf-8")
    (wdir / "prom-app2-before.txt").write_text(prom_before, encoding="utf-8")
    (wdir / "prom-app1-after.txt").write_text(prom_after_half, encoding="utf-8")
    (wdir / "prom-app2-after.txt").write_text(prom_after_half, encoding="utf-8")

    sample = {
        "ts": "2027-01-06T01:00:00Z",
        "app1": {"ok": True, "tomcat_busy": tomcat_busy, "tomcat_max": 200, "hikari_active": 2, "hikari_pending": 0},
        "app2": {"ok": True, "tomcat_busy": tomcat_busy, "tomcat_max": 200, "hikari_active": 2, "hikari_pending": 0},
    }
    (wdir / "runtime-samples.jsonl").write_text(json.dumps(sample) + "\n", encoding="utf-8")

    if group == "outage-switch":
        (wdir / "outage-event.json").write_text(
            json.dumps({
                "action": "docker stop slotlab-cal-redis",
                "delay_seconds": 5,
                "stop_started_utc": "2027-01-06T01:00:05.000Z",
                "stop_completed_utc": "2027-01-06T01:00:05.250Z",
                "exit_code": 0,
            }),
            encoding="utf-8",
        )

    if reconcile_required:
        (wdir / "reconcile-java.json").write_text(json.dumps({"clean": reconcile_clean}), encoding="utf-8")
        if reconcile_clean:
            (wdir / "reconcile-sql.tsv").write_text(
                "overdue_held_count\tquarantined_count\toldest_overdue_expires_at\n"
                "0\t0\tNULL\n",
                encoding="utf-8",
            )
        else:
            (wdir / "reconcile-sql.tsv").write_text(
                "id\tstatus\tstart_slot\tn_slots\tactual_slots\tmin_slot\tmax_slot\n"
                "99\tHELD\t4\t2\t1\t4\t4\n"
                "overdue_held_count\tquarantined_count\toldest_overdue_expires_at\n"
                "0\t0\tNULL\n",
                encoding="utf-8",
            )
    return wdir


def build_valid_run(run_dir: Path) -> None:
    expected = [
        {"group": "direct-db", "round": 1, "duration_seconds": 60, "seed": 20260501, "run_tag": "cal-r1", "reconcile_required": True},
        {"group": "hot-cache", "round": 1, "duration_seconds": 60, "seed": 20260501, "run_tag": "cal-r1", "reconcile_required": True},
        {"group": "outage-pre", "round": 1, "duration_seconds": 30, "seed": 20260502, "run_tag": "cal-r1-pre", "reconcile_required": False},
        {"group": "outage-switch", "round": 1, "duration_seconds": 30, "seed": 20260503, "run_tag": "cal-r1-switch", "reconcile_required": True},
        {"group": "outage-sustained", "round": 1, "duration_seconds": 60, "seed": 20260501, "run_tag": "cal-r1", "reconcile_required": True},
    ]
    manifest = {
        "git_commit": "abc1234",
        "mode": "smoke",
        "rounds": 1,
        "read_rate": 120,
        "write_rate": 6,
        "measure_seconds": 60,
        "hikari_max_pool": 16,
        "max_concurrent_db_loads": 8,
        "ttl_ms": 10000,
        "jitter_ms": 2000,
        "redis_timeout": "300ms",
        "redis_connect_timeout": "300ms",
        "expected_windows": expected,
    }
    (run_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")

    write_window(run_dir, "direct-db", 1, read_200=1000, db_loads=1000, com_select=3000, cache_hit=0, read_200_p95=12.0, hold_201=50, hold_p95=14.0)
    write_window(run_dir, "hot-cache", 1, read_200=1000, db_loads=50, com_select=1500, cache_hit=950, read_200_p95=4.0, hold_201=50, hold_p95=15.0)
    write_window(run_dir, "outage-pre", 1, seed=20260502, run_tag="cal-r1-pre", read_200=500, db_loads=25, com_select=750, cache_hit=475, reconcile_required=False)
    write_window(run_dir, "outage-switch", 1, seed=20260503, run_tag="cal-r1-switch", read_200=450, read_503=50, db_loads=200, com_select=1200, cache_hit=200)
    write_window(run_dir, "outage-sustained", 1, read_200=980, read_503=20, db_loads=1000, com_select=3100, cache_hit=0, read_200_p95=320.0, hold_201=50, hold_p95=330.0, tomcat_busy=22.0)


class SummarizeCalendarBenchTest(unittest.TestCase):
    def test_valid_run_computes_reduction_rates_and_suppresses_small_sample_p99(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run_dir = Path(tmp)
            build_valid_run(run_dir)
            summary = MOD.summarize_run(run_dir)
            self.assertTrue(summary["all_valid"])
            self.assertTrue(summary["completeness_ok"])
            self.assertTrue(summary["primary_parity_ok"])

            self.assertAlmostEqual(summary["comparisons"]["calendar_db_load_reduction_rate"], 0.95, places=6)
            self.assertAlmostEqual(summary["comparisons"]["mysql_com_select_reduction_rate"], 0.50, places=6)
            self.assertAlmostEqual(summary["comparisons"]["outage_extra_read_200_p95_vs_hot_ms"], 316.0, places=4)
            self.assertAlmostEqual(summary["comparisons"]["outage_extra_hold_201_p95_vs_hot_ms"], 315.0, places=4)
            self.assertIsNone(summary["groups"]["hot-cache"]["write_hold_201_p99_med"])
            self.assertIsNone(summary["groups"]["outage-sustained"]["read_503_p99_med"])
            self.assertIsNotNone(summary["groups"]["hot-cache"]["read_200_p99_med"])
            self.assertTrue((run_dir / "summary.md").is_file())

    def test_missing_outage_event_invalidates_run(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run_dir = Path(tmp)
            build_valid_run(run_dir)
            (run_dir / "raw" / "outage-switch" / "round-1" / "outage-event.json").unlink()
            summary = MOD.summarize_run(run_dir)
            self.assertFalse(summary["all_valid"])

    def test_nonzero_redis_stop_exit_code_invalidates_run(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run_dir = Path(tmp)
            build_valid_run(run_dir)
            ev_path = run_dir / "raw" / "outage-switch" / "round-1" / "outage-event.json"
            ev = json.loads(ev_path.read_text(encoding="utf-8"))
            ev["exit_code"] = 1
            ev_path.write_text(json.dumps(ev), encoding="utf-8")
            summary = MOD.summarize_run(run_dir)
            self.assertFalse(summary["all_valid"])

    def test_empty_prometheus_snapshot_invalidates_run(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run_dir = Path(tmp)
            build_valid_run(run_dir)
            (run_dir / "raw" / "hot-cache" / "round-1" / "prom-app1-after.txt").write_text("", encoding="utf-8")
            summary = MOD.summarize_run(run_dir)
            self.assertFalse(summary["all_valid"])

    def test_all_failed_runtime_samples_invalidates_run(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run_dir = Path(tmp)
            build_valid_run(run_dir)
            bad = {"ts": "2027-01-06T01:00:00Z", "app1": {"ok": False, "error": "timeout"}, "app2": {"ok": False, "error": "timeout"}}
            (run_dir / "raw" / "outage-sustained" / "round-1" / "runtime-samples.jsonl").write_text(
                json.dumps(bad) + "\n", encoding="utf-8"
            )
            summary = MOD.summarize_run(run_dir)
            self.assertFalse(summary["all_valid"])

    def test_empty_mysql_after_json_invalidates_run(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run_dir = Path(tmp)
            build_valid_run(run_dir)
            (run_dir / "raw" / "direct-db" / "round-1" / "mysql-after.json").write_text("{}", encoding="utf-8")
            summary = MOD.summarize_run(run_dir)
            self.assertFalse(summary["all_valid"])

    def test_k6_metadata_only_without_metrics_invalidates_run(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run_dir = Path(tmp)
            build_valid_run(run_dir)
            k6_path = run_dir / "raw" / "hot-cache" / "round-1" / "k6-summary.json"
            k6 = json.loads(k6_path.read_text(encoding="utf-8"))
            k6["metrics"] = {}
            k6_path.write_text(json.dumps(k6), encoding="utf-8")
            summary = MOD.summarize_run(run_dir)
            self.assertFalse(summary["all_valid"])

    def test_manifest_missing_outage_pre_window_invalidates_run(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run_dir = Path(tmp)
            build_valid_run(run_dir)
            m_path = run_dir / "manifest.json"
            m = json.loads(m_path.read_text(encoding="utf-8"))
            m["expected_windows"] = [w for w in m["expected_windows"] if w["group"] != "outage-pre"]
            m_path.write_text(json.dumps(m), encoding="utf-8")
            summary = MOD.summarize_run(run_dir)
            self.assertFalse(summary["completeness_ok"])
            self.assertFalse(summary["all_valid"])

    def test_request_conservation_and_db_write_delta_mismatch_invalidate_run(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run_dir = Path(tmp)
            build_valid_run(run_dir)
            ma_path = run_dir / "raw" / "direct-db" / "round-1" / "mysql-after.json"
            ma = json.loads(ma_path.read_text(encoding="utf-8"))
            ma["reservation_total"] += 1
            ma_path.write_text(json.dumps(ma), encoding="utf-8")
            summary = MOD.summarize_run(run_dir)
            self.assertFalse(summary["all_valid"])

    def test_input_fingerprint_mismatch_marks_parity_failed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run_dir = Path(tmp)
            build_valid_run(run_dir)
            k6_path = run_dir / "raw" / "outage-sustained" / "round-1" / "k6-summary.json"
            k6 = json.loads(k6_path.read_text(encoding="utf-8"))
            k6["slotlab_meta"]["run_tag"] = "tampered-tag"
            k6_path.write_text(json.dumps(k6), encoding="utf-8")
            summary = MOD.summarize_run(run_dir)
            self.assertFalse(summary["primary_parity_ok"])
            self.assertFalse(summary["all_valid"])

    def test_reconciler_anomaly_marks_run_invalid(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run_dir = Path(tmp)
            build_valid_run(run_dir)
            (run_dir / "raw" / "direct-db" / "round-1" / "reconcile-java.json").write_text(
                json.dumps({"clean": False}), encoding="utf-8"
            )
            summary = MOD.summarize_run(run_dir)
            self.assertFalse(summary["all_valid"])


if __name__ == "__main__":
    unittest.main()
