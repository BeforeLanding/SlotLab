import importlib.util
import json
import tempfile
import unittest
from pathlib import Path

MODULE_PATH = Path(__file__).parent / "summarize-bench.py"
SPEC = importlib.util.spec_from_file_location("summarize_bench", MODULE_PATH)
assert SPEC and SPEC.loader
MOD = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MOD)


def _write_manifest(
    run_dir: Path,
    scenarios: str = "multi-card",
    strategies: str = "V1_POOL,V2_CARD,V2_CARD_HASHED",
    rounds: int = 1,
    hotspot_rounds: int = 3,
) -> None:
    run_dir.mkdir(parents=True, exist_ok=True)
    manifest = {
        "git_commit": "test123",
        "mode": "smoke",
        "scenarios": scenarios,
        "strategies": strategies,
        "rounds": rounds,
        "hotspot_rounds": hotspot_rounds,
    }
    (run_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")


def _write_valid_round(
    round_dir: Path,
    strategy: str = "V2_CARD",
    run_tag: str = "meas-same-pool-multi-card-r1",
    seed: int = 42,
) -> None:
    round_dir.mkdir(parents=True, exist_ok=True)
    strat_tag = strategy.lower()
    (round_dir / "prom-app1-before.txt").write_text(
        f"""
slotlab_booking_operation_seconds_count{{operation="hold",outcome="created",strategy="{strat_tag}"}} 10
slotlab_booking_retry_total{{operation="hold",reason="slot_taken",strategy="{strat_tag}"}} 1
slotlab_booking_retry_total{{operation="cancel",reason="deadlock",strategy="{strat_tag}"}} 2
slotlab_booking_hold_retried_requests_total{{outcome="created",strategy="{strat_tag}"}} 1
slotlab_booking_hold_reselected_requests_total{{outcome="created",strategy="{strat_tag}"}} 1
slotlab_booking_stage_duration_seconds_count{{operation="hold",stage="write_sql",strategy="{strat_tag}"}} 10
slotlab_booking_stage_duration_seconds_sum{{operation="hold",stage="write_sql",strategy="{strat_tag}"}} 0.05
slotlab_booking_stage_duration_seconds_count{{operation="hold",stage="tx_total",strategy="{strat_tag}"}} 10
slotlab_booking_stage_duration_seconds_sum{{operation="hold",stage="tx_total",strategy="{strat_tag}"}} 0.10
""",
        encoding="utf-8",
    )
    (round_dir / "prom-app1-after.txt").write_text(
        f"""
slotlab_booking_operation_seconds_count{{operation="hold",outcome="created",strategy="{strat_tag}"}} 110
slotlab_booking_operation_seconds_count{{operation="hold",outcome="busy",strategy="{strat_tag}"}} 2
slotlab_booking_retry_total{{operation="hold",reason="slot_taken",strategy="{strat_tag}"}} 15
slotlab_booking_retry_total{{operation="hold",reason="deadlock",strategy="{strat_tag}"}} 2
slotlab_booking_retry_total{{operation="cancel",reason="deadlock",strategy="{strat_tag}"}} 7
slotlab_booking_hold_retried_requests_total{{outcome="created",strategy="{strat_tag}"}} 11
slotlab_booking_hold_retried_requests_total{{outcome="busy",strategy="{strat_tag}"}} 2
slotlab_booking_hold_reselected_requests_total{{outcome="created",strategy="{strat_tag}"}} 10
slotlab_booking_hold_reselected_requests_total{{outcome="busy",strategy="{strat_tag}"}} 2
slotlab_booking_card_assigned_total{{card="21",pool="2",strategy="{strat_tag}"}} 60
slotlab_booking_card_assigned_total{{card="22",pool="2",strategy="{strat_tag}"}} 40
slotlab_booking_stage_duration_seconds_count{{operation="hold",stage="write_sql",strategy="{strat_tag}"}} 110
slotlab_booking_stage_duration_seconds_sum{{operation="hold",stage="write_sql",strategy="{strat_tag}"}} 0.55
slotlab_booking_stage_duration_seconds_count{{operation="hold",stage="tx_total",strategy="{strat_tag}"}} 120
slotlab_booking_stage_duration_seconds_sum{{operation="hold",stage="tx_total",strategy="{strat_tag}"}} 1.20
""",
        encoding="utf-8",
    )
    (round_dir / "prom-app2-before.txt").write_text(
        f'slotlab_booking_operation_seconds_count{{operation="hold",outcome="created",strategy="{strat_tag}"}} 5\n',
        encoding="utf-8",
    )
    (round_dir / "prom-app2-after.txt").write_text(
        f"""
slotlab_booking_operation_seconds_count{{operation="hold",outcome="created",strategy="{strat_tag}"}} 103
slotlab_booking_retry_total{{operation="hold",reason="slot_taken",strategy="{strat_tag}"}} 6
slotlab_booking_hold_retried_requests_total{{outcome="created",strategy="{strat_tag}"}} 7
slotlab_booking_hold_reselected_requests_total{{outcome="created",strategy="{strat_tag}"}} 6
slotlab_booking_card_assigned_total{{card="21",pool="2",strategy="{strat_tag}"}} 50
slotlab_booking_card_assigned_total{{card="22",pool="2",strategy="{strat_tag}"}} 48
""",
        encoding="utf-8",
    )
    k6_summary = {
        "slotlab_meta": {
            "scenario": "same-pool-multi-card",
            "duration": "10s",
            "rate": 20,
            "seed": seed,
            "runTag": run_tag,
            "sampleIdemKeys": [f"{run_tag}-measure-{seed}-0", f"{run_tag}-measure-{seed}-1"],
        },
        "metrics": {
            "hold_status_201": {"values": {"count": 198}},
            "hold_status_503": {"values": {"count": 2}},
            "hold_201_duration": {"values": {"count": 198, "avg": 8.0, "med": 7.0, "p(95)": 15.0, "p(99)": 22.5}},
            "cancel_duration": {"values": {"count": 198, "avg": 4.0, "med": 3.5, "p(95)": 9.0, "p(99)": 12.0}},
            "cancel_200": {"values": {"count": 198}},
            "dropped_iterations": {"values": {"count": 0}},
        },
    }
    (round_dir / "k6-summary.json").write_text(json.dumps(k6_summary), encoding="utf-8")
    (round_dir / "db-summary.json").write_text(json.dumps({"distinct_created_reservations": 198}), encoding="utf-8")
    (round_dir / "reconciler-java.json").write_text(json.dumps({"clean": True}), encoding="utf-8")
    (round_dir / "reconcile-sql.txt").write_text("QUERY_A_ROWS=0\nQUERY_B_ROWS=0\nQUERY_C_ROWS=0\n", encoding="utf-8")
    (round_dir / "lock-waits.jsonl").write_text(
        json.dumps(
            {
                "tick": 1,
                "sampled_at_utc": "2026-12-20T03:00:00Z",
                "query_ok": True,
                "error": None,
                "active_wait_count": 1,
                "waits": [{"blk_table": "card_day", "blk_index": "PRIMARY", "wait_age_secs_at_sample_time": 1}],
            }
        )
        + "\n",
        encoding="utf-8",
    )


def _write_hotspot_round(hs_dir: Path, rounds_list: list[dict], declared_total: int) -> None:
    hs_dir.mkdir(parents=True, exist_ok=True)
    (hs_dir / "k6-summary.json").write_text(
        json.dumps(
            {
                "slotlab_meta": {
                    "scenario": "hotspot",
                    "runTag": "hs",
                    "roundId": str(declared_total),
                    "sampleIdemKeys": ["hs-r1-m1001", "hs-r1-m1002"],
                },
                "metrics": {
                    "hold_status_201": {"values": {"count": 1}},
                    "hold_status_409_no_card": {"values": {"count": 99}},
                },
            }
        ),
        encoding="utf-8",
    )
    (hs_dir / "db-summary.json").write_text(json.dumps({"distinct_created_reservations": 1}), encoding="utf-8")
    (hs_dir / "reconciler-java.json").write_text(json.dumps({"clean": True}), encoding="utf-8")
    (hs_dir / "reconcile-sql.txt").write_text("QUERY_A_ROWS=0\nQUERY_B_ROWS=0\nQUERY_C_ROWS=0\n", encoding="utf-8")
    (hs_dir / "hotspot-rounds.json").write_text(
        json.dumps({"total_rounds": declared_total, "rounds": rounds_list}),
        encoding="utf-8",
    )


class SummarizeBenchTest(unittest.TestCase):
    def test_valid_full_abc_run_metrics_and_rates(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run_dir = Path(tmp)
            _write_manifest(run_dir, scenarios="multi-card", strategies="V1_POOL,V2_CARD,V2_CARD_HASHED", rounds=1)
            for strat in ("V1_POOL", "V2_CARD", "V2_CARD_HASHED"):
                _write_valid_round(run_dir / "raw" / "same-pool-multi-card" / strat / "round-1", strategy=strat)

            summary, md = MOD.discover_and_summarize(run_dir)
            self.assertTrue(summary["all_rounds_valid"])
            self.assertTrue(summary["all_groups_valid"])
            self.assertTrue(summary["all_reconcilers_clean"])
            r = [x for x in summary["rounds"] if x["strategy"] == "V2_CARD"][0]
            self.assertTrue(r["round_valid"])
            self.assertEqual(r["server_hold_total_post_validation"], 200)
            self.assertEqual(r["hold_retried_requests"], 19)
            self.assertAlmostEqual(r["hold_retry_rate"], 19 / 200)
            self.assertEqual(r["hold_reselected_requests"], 17)
            self.assertAlmostEqual(r["hold_reselect_rate"], 17 / 200)
            self.assertEqual(r["hold_retry_total"], 22)
            self.assertEqual(r["hold_retries_by_reason"], {"deadlock": 2, "slot_taken": 20})
            self.assertAlmostEqual(r["created_rps"], 19.8)
            self.assertEqual(r["lock_waits"]["status"], "OK")
            self.assertEqual(r["lock_waits"]["by_target"], {"card_day.PRIMARY": 1})
            self.assertIn("固定发压窗口内发起、含收尾", md)

    def test_missing_entire_strategy_round_invalidates_comparison_group(self) -> None:
        """Negative case 1: Deleting C's entire k6-summary.json must fail completeness and invalidate the group."""
        with tempfile.TemporaryDirectory() as tmp:
            run_dir = Path(tmp)
            _write_manifest(run_dir, scenarios="multi-card", strategies="V1_POOL,V2_CARD,V2_CARD_HASHED", rounds=1)
            _write_valid_round(run_dir / "raw" / "same-pool-multi-card" / "V1_POOL" / "round-1", strategy="V1_POOL")
            _write_valid_round(run_dir / "raw" / "same-pool-multi-card" / "V2_CARD" / "round-1", strategy="V2_CARD")
            # V2_CARD_HASHED round-1 completely absent

            summary, md = MOD.discover_and_summarize(run_dir)
            self.assertFalse(summary["all_rounds_valid"])
            self.assertFalse(summary["all_groups_valid"])
            grp = summary["input_key_parity"]["same-pool-multi-card/round-1"]
            self.assertFalse(grp["group_valid"])
            self.assertFalse(grp["identical_request_inputs"])
            self.assertEqual(grp["missing_strategies"], ["V2_CARD_HASHED"])
            # All 3 strategy rows in that comparison group must be marked invalid & excluded from strategy summary
            self.assertEqual(len(summary["rounds"]), 3)
            self.assertTrue(all(not r["round_valid"] for r in summary["rounds"]))
            self.assertIn("0/1", md)
            self.assertIn("missing_strategies:V2_CARD_HASHED", md)

    def test_mismatched_request_keys_invalidates_comparison_group(self) -> None:
        """Negative case 2: Keeping A/B/C but mutating C's request key must invalidate the comparison group."""
        with tempfile.TemporaryDirectory() as tmp:
            run_dir = Path(tmp)
            _write_manifest(run_dir, scenarios="multi-card", strategies="V1_POOL,V2_CARD,V2_CARD_HASHED", rounds=1)
            _write_valid_round(run_dir / "raw" / "same-pool-multi-card" / "V1_POOL" / "round-1", strategy="V1_POOL", run_tag="meas-r1")
            _write_valid_round(run_dir / "raw" / "same-pool-multi-card" / "V2_CARD" / "round-1", strategy="V2_CARD", run_tag="meas-r1")
            _write_valid_round(
                run_dir / "raw" / "same-pool-multi-card" / "V2_CARD_HASHED" / "round-1",
                strategy="V2_CARD_HASHED",
                run_tag="meas-r1-tampered",
            )

            summary, md = MOD.discover_and_summarize(run_dir)
            self.assertFalse(summary["all_rounds_valid"])
            self.assertFalse(summary["all_groups_valid"])
            grp = summary["input_key_parity"]["same-pool-multi-card/round-1"]
            self.assertFalse(grp["identical_request_inputs"])
            self.assertFalse(grp["group_valid"])
            self.assertIn("request_input_key_mismatch", grp["group_invalid_reasons"])
            self.assertTrue(all(not r["round_valid"] for r in summary["rounds"]))
            self.assertIn("MISMATCH", md)
            self.assertIn("0/1", md)

    def test_hotspot_incomplete_or_duplicate_subrounds_fail_validation(self) -> None:
        """Negative case 3: Manifest/hotspot declares 3 sub-rounds but only 1 (or duplicate) sub-round present -> FAIL."""
        with tempfile.TemporaryDirectory() as tmp:
            run_dir = Path(tmp)
            _write_manifest(run_dir, scenarios="hotspot", strategies="V1_POOL", rounds=1, hotspot_rounds=3)
            one_passing = [
                {
                    "sub_round": 1,
                    "db_reservations": 1,
                    "db_slot_claims": 2,
                    "k6_201": 1,
                    "k6_409_no_card": 99,
                    "k6_503": 0,
                    "k6_other": 0,
                    "k6_timeout": 0,
                }
            ]
            _write_hotspot_round(run_dir / "raw" / "hotspot" / "V1_POOL" / "round-1", one_passing, declared_total=3)

            summary, _ = MOD.discover_and_summarize(run_dir)
            self.assertFalse(summary["all_rounds_valid"])
            hs = summary["rounds"][0]["hotspot_rounds_check"]
            self.assertEqual(hs["status"], "FAILED")
            self.assertFalse(hs["all_passed"])
            self.assertTrue(any("sub_round_set_mismatch" in e for e in hs["integrity_errors"]))

            # Also check duplicate sub-round IDs [1, 1, 2] instead of [1, 2, 3]
            dup_rounds = [dict(one_passing[0], sub_round=1), dict(one_passing[0], sub_round=1), dict(one_passing[0], sub_round=2)]
            _write_hotspot_round(run_dir / "raw" / "hotspot" / "V1_POOL" / "round-1", dup_rounds, declared_total=3)
            summary_dup, _ = MOD.discover_and_summarize(run_dir)
            self.assertFalse(summary_dup["all_rounds_valid"])
            hs_dup = summary_dup["rounds"][0]["hotspot_rounds_check"]
            self.assertEqual(hs_dup["status"], "FAILED")
            self.assertIn("duplicate_sub_round_ids", hs_dup["integrity_errors"])

    def test_k6_only_missing_evidence_marks_round_invalid_and_never_fakes_ok_or_zero(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run_dir = Path(tmp)
            _write_manifest(run_dir, scenarios="multi-card", strategies="V1_POOL", rounds=1)
            round_dir = run_dir / "raw" / "same-pool-multi-card" / "V1_POOL" / "round-1"
            round_dir.mkdir(parents=True)
            (round_dir / "k6-summary.json").write_text(
                json.dumps(
                    {
                        "slotlab_meta": {
                            "scenario": "same-pool-multi-card",
                            "duration": "10s",
                            "rate": 20,
                            "seed": 42,
                            "runTag": "meas-r1",
                            "sampleIdemKeys": ["k0"],
                        },
                        "metrics": {"hold_status_201": {"values": {"count": 100}}},
                    }
                ),
                encoding="utf-8",
            )

            summary, md = MOD.discover_and_summarize(run_dir)
            self.assertFalse(summary["all_rounds_valid"])
            r = summary["rounds"][0]
            self.assertFalse(r["round_valid"])
            self.assertFalse(r["db_matches_k6"])
            self.assertEqual(r["db_evidence_status"], "MISSING")
            self.assertEqual(r["prom_evidence_status"], "MISSING")
            self.assertIsNone(r["hold_retry_rate"])
            self.assertIsNone(r["hold_reselect_rate"])
            self.assertEqual(r["lock_waits"]["status"], "MISSING")
            self.assertIn("0/1", md)
            self.assertIn("MISSING / MISSING", md)
            self.assertNotIn("0.00%", md)

    def test_lock_wait_sampler_failure_distinguished_from_measured_zero(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            p_zero = Path(tmp) / "zero.jsonl"
            p_zero.write_text(
                json.dumps({"tick": 1, "query_ok": True, "error": None, "active_wait_count": 0, "waits": []}) + "\n",
                encoding="utf-8",
            )
            res_zero = MOD.summarize_lock_waits(p_zero)
            self.assertEqual(res_zero["status"], "OK")
            self.assertEqual(res_zero["total_wait_observations"], 0)

            p_fail = Path(tmp) / "fail.jsonl"
            p_fail.write_text(
                json.dumps({"tick": 1, "query_ok": False, "error": "access denied", "active_wait_count": None, "waits": []})
                + "\n",
                encoding="utf-8",
            )
            res_fail = MOD.summarize_lock_waits(p_fail)
            self.assertEqual(res_fail["status"], "FAILED")
            self.assertEqual(res_fail["failed_ticks"], 1)

            run_dir = Path(tmp) / "run"
            _write_manifest(run_dir, scenarios="multi-card", strategies="V2_CARD", rounds=1)
            r1 = run_dir / "raw" / "same-pool-multi-card" / "V2_CARD" / "round-1"
            _write_valid_round(r1)
            (r1 / "lock-waits.jsonl").write_text(p_fail.read_text(encoding="utf-8"), encoding="utf-8")
            summary, _ = MOD.discover_and_summarize(run_dir)
            self.assertFalse(summary["all_rounds_valid"])
            self.assertIn("lock_waits_failed", summary["rounds"][0]["invalid_reasons"])

    def test_hotspot_detects_intermediate_subround_failure(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run_dir = Path(tmp)
            _write_manifest(run_dir, scenarios="hotspot", strategies="V2_CARD", rounds=1, hotspot_rounds=2)
            _write_hotspot_round(
                run_dir / "raw" / "hotspot" / "V2_CARD" / "round-1",
                [
                    {"sub_round": 1, "db_reservations": 1, "db_slot_claims": 2, "k6_201": 1, "k6_409_no_card": 98, "k6_503": 0, "k6_other": 1, "k6_timeout": 0},
                    {"sub_round": 2, "db_reservations": 1, "db_slot_claims": 2, "k6_201": 1, "k6_409_no_card": 99, "k6_503": 0, "k6_other": 0, "k6_timeout": 0},
                ],
                declared_total=2,
            )
            summary, _ = MOD.discover_and_summarize(run_dir)
            self.assertFalse(summary["all_rounds_valid"])
            self.assertIn("hotspot_rounds_failed", summary["rounds"][0]["invalid_reasons"])

    def test_p99_suppressed_when_sample_below_100(self) -> None:
        trend = MOD.k6_trend({"hold_201_duration": {"values": {"count": 42, "p(95)": 10.0, "p(99)": 99.0}}}, "hold_201_duration")
        self.assertFalse(trend["p99_valid"])
        self.assertIsNone(trend["p99"])
        self.assertEqual(MOD.fmt_p99(trend), "N/A (n=42 < 100)")


if __name__ == "__main__":
    unittest.main()
