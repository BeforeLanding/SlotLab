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


class SummarizeBenchTest(unittest.TestCase):
    def test_prometheus_delta_and_rates_across_two_instances(self) -> None:
        prom_before_1 = """
# TYPE slotlab_booking_operation_seconds summary
slotlab_booking_operation_seconds_count{operation="hold",outcome="created",strategy="v2_card"} 10
slotlab_booking_operation_seconds_count{operation="hold",outcome="busy",strategy="v2_card"} 0
slotlab_booking_retry_total{operation="hold",reason="slot_taken",strategy="v2_card"} 1
slotlab_booking_retry_total{operation="cancel",reason="deadlock",strategy="v2_card"} 2
slotlab_booking_hold_retried_requests_total{outcome="created",strategy="v2_card"} 1
slotlab_booking_hold_reselected_requests_total{outcome="created",strategy="v2_card"} 1
slotlab_booking_stage_duration_seconds_count{operation="hold",stage="write_sql",strategy="v2_card"} 10
slotlab_booking_stage_duration_seconds_sum{operation="hold",stage="write_sql",strategy="v2_card"} 0.05
slotlab_booking_stage_duration_seconds_count{operation="hold",stage="tx_total",strategy="v2_card"} 10
slotlab_booking_stage_duration_seconds_sum{operation="hold",stage="tx_total",strategy="v2_card"} 0.10
"""
        prom_after_1 = """
slotlab_booking_operation_seconds_count{operation="hold",outcome="created",strategy="v2_card"} 110
slotlab_booking_operation_seconds_count{operation="hold",outcome="busy",strategy="v2_card"} 2
slotlab_booking_retry_total{operation="hold",reason="slot_taken",strategy="v2_card"} 15
slotlab_booking_retry_total{operation="hold",reason="deadlock",strategy="v2_card"} 2
slotlab_booking_retry_total{operation="cancel",reason="deadlock",strategy="v2_card"} 7
slotlab_booking_hold_retried_requests_total{outcome="created",strategy="v2_card"} 11
slotlab_booking_hold_retried_requests_total{outcome="busy",strategy="v2_card"} 2
slotlab_booking_hold_reselected_requests_total{outcome="created",strategy="v2_card"} 10
slotlab_booking_hold_reselected_requests_total{outcome="busy",strategy="v2_card"} 2
slotlab_booking_card_assigned_total{card="21",pool="2",strategy="v2_card"} 60
slotlab_booking_card_assigned_total{card="22",pool="2",strategy="v2_card"} 40
slotlab_booking_stage_duration_seconds_count{operation="hold",stage="write_sql",strategy="v2_card"} 110
slotlab_booking_stage_duration_seconds_sum{operation="hold",stage="write_sql",strategy="v2_card"} 0.55
slotlab_booking_stage_duration_seconds_count{operation="hold",stage="tx_total",strategy="v2_card"} 120
slotlab_booking_stage_duration_seconds_sum{operation="hold",stage="tx_total",strategy="v2_card"} 1.20
"""
        prom_before_2 = """
slotlab_booking_operation_seconds_count{operation="hold",outcome="created",strategy="v2_card"} 5
"""
        prom_after_2 = """
slotlab_booking_operation_seconds_count{operation="hold",outcome="created",strategy="v2_card"} 103
slotlab_booking_retry_total{operation="hold",reason="slot_taken",strategy="v2_card"} 6
slotlab_booking_hold_retried_requests_total{outcome="created",strategy="v2_card"} 7
slotlab_booking_hold_reselected_requests_total{outcome="created",strategy="v2_card"} 6
slotlab_booking_card_assigned_total{card="21",pool="2",strategy="v2_card"} 50
slotlab_booking_card_assigned_total{card="22",pool="2",strategy="v2_card"} 48
"""
        with tempfile.TemporaryDirectory() as tmp:
            run_dir = Path(tmp)
            round_dir = run_dir / "raw" / "same-pool-multi-card" / "V2_CARD" / "round-1"
            round_dir.mkdir(parents=True)

            (round_dir / "prom-app1-before.txt").write_text(prom_before_1, encoding="utf-8")
            (round_dir / "prom-app1-after.txt").write_text(prom_after_1, encoding="utf-8")
            (round_dir / "prom-app2-before.txt").write_text(prom_before_2, encoding="utf-8")
            (round_dir / "prom-app2-after.txt").write_text(prom_after_2, encoding="utf-8")

            k6_summary = {
                "slotlab_meta": {"scenario": "same-pool-multi-card", "duration": "10s", "rate": 20, "seed": 42},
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
            (round_dir / "db-summary.json").write_text(
                json.dumps({"distinct_created_reservations": 198}), encoding="utf-8"
            )
            (round_dir / "reconciler-java.json").write_text(json.dumps({"clean": True}), encoding="utf-8")
            (round_dir / "reconcile-sql.txt").write_text(
                "QUERY_A_ROWS=0\nQUERY_B_ROWS=0\nQUERY_C_ROWS=0\n", encoding="utf-8"
            )
            (round_dir / "lock-waits.jsonl").write_text(
                json.dumps(
                    {
                        "tick": 1,
                        "sampled_at_utc": "2026-12-20T03:00:00Z",
                        "active_wait_count": 1,
                        "waits": [
                            {
                                "blk_table": "card_day",
                                "blk_index": "PRIMARY",
                                "wait_age_secs_at_sample_time": 1,
                            }
                        ],
                    }
                )
                + "\n",
                encoding="utf-8",
            )

            summary, md = MOD.discover_and_summarize(run_dir)
            self.assertTrue(summary["all_reconcilers_clean"])
            r = summary["rounds"][0]
            # Total hold server ops across both instances: (100 + 2) + 98 = 200
            self.assertEqual(r["server_hold_total_post_validation"], 200)
            # Retried hold requests: (10 + 2) + 7 = 19 -> 9.5%
            self.assertEqual(r["hold_retried_requests"], 19)
            self.assertAlmostEqual(r["hold_retry_rate"], 19 / 200)
            # Reselected hold requests (slot_taken only): (9 + 2) + 6 = 17 -> 8.5%
            self.assertEqual(r["hold_reselected_requests"], 17)
            self.assertAlmostEqual(r["hold_reselect_rate"], 17 / 200)
            # Hold retry count excludes cancel deadlocks! (14 + 2) + 6 = 22
            self.assertEqual(r["hold_retry_total"], 22)
            self.assertEqual(r["hold_retries_by_reason"], {"deadlock": 2, "slot_taken": 20})
            self.assertAlmostEqual(r["created_rps"], 19.8)
            self.assertTrue(r["hold_201_latency_ms"]["p99_valid"])
            self.assertEqual(r["lock_waits"]["by_target"], {"card_day.PRIMARY": 1})
            self.assertEqual(r["lock_waits"]["max_wait_age_secs_at_sample_time"], 1)
            self.assertIn("创建请求重试率", md)
            self.assertIn("选卡重选率", md)

    def test_p99_suppressed_when_sample_below_100(self) -> None:
        trend = MOD.k6_trend({"hold_201_duration": {"values": {"count": 42, "p(95)": 10.0, "p(99)": 99.0}}}, "hold_201_duration")
        self.assertFalse(trend["p99_valid"])
        self.assertIsNone(trend["p99"])
        self.assertEqual(MOD.fmt_p99(trend), "N/A (n=42 < 100)")


if __name__ == "__main__":
    unittest.main()
