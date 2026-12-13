"""Regression tests for SQLite, rollup, curve, log-tail, and HTTP response optimizations."""

import importlib.util
import sqlite3
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

from core.state_store import StateStore, get_db_write_generation
from core.wallet_snapshot_rollup import (
    ensure_wallet_snapshot_rollups_backfilled,
    load_four_hour_wallet_snapshot_candidates,
    load_hourly_wallet_snapshot_candidates,
    merge_rollup_sample,
)
from dashboard_server import DashboardDataProvider

SCHEMA_PATH = str((Path(__file__).resolve().parents[1] / "schema.sql").resolve())


class PerformanceOptimizationTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.root = Path(self.temp_dir.name)
        self.db_path = str(self.root / "state.db")
        self.log_file = str(self.root / "strategy.log")
        self.store = StateStore(self.db_path, schema_path=SCHEMA_PATH, account_id="acc01")
        self.store.init_schema()

    def tearDown(self) -> None:
        self.temp_dir.cleanup()

    def test_rollup_strategy_pnl_uses_previous_raw_snapshot(self) -> None:
        base = datetime(2026, 8, 10, tzinfo=timezone.utc)
        with self.store.unit_of_work():
            for i in range(26 * 60):
                self.store.add_wallet_snapshot((base + timedelta(minutes=i)).isoformat(), 100 + i)
        ensure_wallet_snapshot_rollups_backfilled(self.db_path)
        provider = DashboardDataProvider(self.db_path, self.log_file, "UTC", 7, 40)
        try:
            data = provider.snapshot(account_id="acc01", curve_points=100)
            curve = data["strategy_equity_curve"]
            self.assertEqual(curve[-1]["cum_pnl"], 1559.0)
            self.assertEqual({point["pnl"] for point in curve[1:]}, {1.0})
        finally:
            provider.close_read_connections()

    def test_backfill_keeps_concurrent_wallet_insert(self) -> None:
        self.store.add_wallet_snapshot("2026-08-10T02:10:00+00:00", 100.0)
        # Inject a separate commit after the first aggregate has been computed.
        def merge_and_insert(
            previous: tuple[tuple[int, str, float, int], ...] | None,
            sample: tuple[int, str, float, int],
        ) -> tuple[tuple[int, str, float, int], ...]:
            result = merge_rollup_sample(previous, sample)
            if merge.call_count == 1:
                self.store.add_wallet_snapshot("2026-08-10T02:20:00+00:00", 200.0)
            return result

        with patch("core.wallet_snapshot_rollup.merge_rollup_sample", side_effect=merge_and_insert) as merge:
            self.assertEqual(ensure_wallet_snapshot_rollups_backfilled(self.db_path), 1)
        with self.store._connect_ctx() as conn:
            for load in (load_hourly_wallet_snapshot_candidates, load_four_hour_wallet_snapshot_candidates):
                rows = load(conn, "acc01", None)
                assert rows is not None
                self.assertEqual([row[2] for row in rows], [100.0, 200.0])

    def test_shutdown_closes_worker_read_connection(self) -> None:
        provider = DashboardDataProvider(self.db_path, self.log_file, "UTC", 7, 40)
        with ThreadPoolExecutor(max_workers=1) as executor:
            executor.submit(provider.db_version_token).result()
            conn, = provider._read_conns
            provider.close_read_connections()
            with self.assertRaisesRegex(sqlite3.ProgrammingError, "closed"):
                executor.submit(conn.execute, "SELECT 1").result()

    def test_atomic_rollup_upsert_matches_reference_merge(self) -> None:
        """Single-SQL ON CONFLICT rollup merge must match merge_rollup_sample tie-breaking."""
        samples = [
            ("2026-08-10T02:10:00+00:00", 100.0),
            ("2026-08-10T02:05:00+00:00", 120.0),  # earlier -> becomes first & max
            ("2026-08-10T02:15:00+00:00", 120.0),  # tie max -> keep earlier
            ("2026-08-10T02:20:00+00:00", 80.0),   # min
            ("2026-08-10T02:25:00+00:00", 80.0),   # tie min -> keep earlier
            ("2026-08-10T02:30:00+00:00", 95.0),   # last
        ]
        ids = [self.store.add_wallet_snapshot(ts, bal, source="API") for ts, bal in samples]

        ref = None
        for sid, (ts, bal) in zip(ids, samples):
            dt = datetime.fromisoformat(ts)
            epoch_us = int(dt.timestamp() * 1_000_000)
            ref = merge_rollup_sample(ref, (sid, ts, bal, epoch_us))
        assert ref is not None

        with self.store._connect_ctx() as conn:
            row = conn.execute(
                """
                SELECT first_snapshot_id, first_balance_usdt,
                       min_snapshot_id, min_balance_usdt,
                       max_snapshot_id, max_balance_usdt,
                       last_snapshot_id, last_balance_usdt
                FROM wallet_snapshot_hourly_rollups
                WHERE account_id = 'acc01'
                """
            ).fetchone()
        self.assertIsNotNone(row)
        self.assertEqual(row["first_snapshot_id"], ref[0][0])
        self.assertEqual(row["min_snapshot_id"], ref[1][0])
        self.assertEqual(row["max_snapshot_id"], ref[2][0])
        self.assertEqual(row["last_snapshot_id"], ref[3][0])

    def test_auto_backfill_populates_missing_accounts_idempotently(self) -> None:
        base = datetime(2026, 8, 10, 2, 0, 0, tzinfo=timezone.utc)
        for i in range(12):
            self.store.add_wallet_snapshot(
                (base + timedelta(hours=i)).isoformat(),
                100.0 + i,
                source="API",
            )
        # Simulate legacy DB where rollup tables were empty.
        with self.store._connect_ctx() as conn:
            conn.execute("DELETE FROM wallet_snapshot_hourly_rollups")
            conn.execute("DELETE FROM wallet_snapshot_hourly_rollup_state")
            conn.execute("DELETE FROM wallet_snapshot_four_hour_rollups")
            conn.execute("DELETE FROM wallet_snapshot_four_hour_rollup_state")

        backfilled = ensure_wallet_snapshot_rollups_backfilled(self.db_path)
        self.assertEqual(backfilled, 1)
        # Second call is a fast no-op.
        self.assertEqual(ensure_wallet_snapshot_rollups_backfilled(self.db_path), 0)

        with self.store._connect_ctx() as conn:
            hourly = load_hourly_wallet_snapshot_candidates(conn, "acc01", None)
            four_hour = load_four_hour_wallet_snapshot_candidates(conn, "acc01", None)
        self.assertIsNotNone(hourly)
        self.assertIsNotNone(four_hour)
        self.assertEqual(len(hourly), 12)
        self.assertGreaterEqual(len(four_hour), 3)
        self.assertEqual(four_hour[0][2], 100.0)
        self.assertEqual(four_hour[-1][2], 111.0)

    def test_put_daily_open_prices_batch_and_write_generation(self) -> None:
        gen_before = get_db_write_generation(self.db_path)
        self.store.put_daily_open_prices(
            "2026-08-10",
            {"btcusdt": 60000.0, "ethusdt": 3000.0, "solusdt": 150.0},
            "REST_KLINE",
        )
        gen_after = get_db_write_generation(self.db_path)
        self.assertGreater(gen_after, gen_before)
        loaded = self.store.get_daily_open_prices("2026-08-10")
        self.assertEqual(loaded, {"BTCUSDT": 60000.0, "ETHUSDT": 3000.0, "SOLUSDT": 150.0})

    def test_fast_curve_indices_preserves_8_decimal_tie_breaking(self) -> None:
        # Include ties that only match when rounded to 8 decimals.
        equities = [100.0]
        for i in range(1, 500):
            if i == 10:
                equities.append(50.000000004)  # rounds to 50.00000000 (earlier tie)
            elif i == 20:
                equities.append(50.000000001)  # strictly smaller float, same 8-decimal value
            elif i == 30:
                equities.append(200.000000001)  # rounds to 200.00000000 (earlier tie)
            elif i == 40:
                equities.append(200.000000004)  # strictly larger float, same 8-decimal value
            else:
                equities.append(100.0 + (i % 17) - 8)
        fast = DashboardDataProvider._curve_indices(equities, 40)

        # Reference implementation using explicit round(v, 8)
        target = 40
        total_points = len(equities)
        interior_count = total_points - 2
        bucket_count = max(1, target // 4)
        ref = [0]
        for bucket in range(bucket_count):
            start = 1 + int(bucket * interior_count / bucket_count)
            end = 1 + int((bucket + 1) * interior_count / bucket_count)
            if end <= start:
                continue
            values = [round(v, 8) for v in equities[start:end]]
            min_idx = start + values.index(min(values))
            max_idx = start + values.index(max(values))
            ref.extend(sorted({start, min_idx, max_idx, end - 1}))
        ref.append(total_points - 1)
        if len(ref) > target:
            interior = ref[1:-1]
            step = (len(interior) - 1) / (target - 3)
            ref = [0, *[interior[round(i * step)] for i in range(target - 2)], total_points - 1]

        self.assertEqual(fast, ref)

    def test_reverse_seek_tail_log_handles_multi_chunk_utf8(self) -> None:
        lines = [f"2026-08-10 08:00:{i % 60:02d} - INFO - 巡检日志第 {i:04d} 行 payload={'x' * 80}" for i in range(500)]
        Path(self.log_file).write_text("\n".join(lines) + "\n", encoding="utf-8")
        provider = DashboardDataProvider(self.db_path, self.log_file, "UTC", 7, 40)
        try:
            self.assertEqual(provider._tail_log(1), lines[-1:])
            self.assertEqual(provider._tail_log(80), lines[-80:])
            self.assertEqual(provider._tail_log(300), lines[-300:])
            self.assertEqual(provider._tail_log(1000), lines)
            self.assertEqual(provider._tail_log(0), [])
        finally:
            provider.close_read_connections()

    def test_fastapi_etag_304_gzip_and_instant_write_invalidation(self) -> None:
        if importlib.util.find_spec("fastapi") is None or importlib.util.find_spec("httpx") is None:
            self.skipTest("fastapi/httpx not installed")
        from fastapi.testclient import TestClient
        from dashboard_fastapi import create_app

        cfg_path = self.root / "config.ini"
        cfg_path.write_text(
            f"""
[runtime]
timezone = UTC
entry_hour = 7
entry_minute = 40
run_service_with_dashboard = false
db_path = {self.db_path}
log_dir = {self.root}

[accounts]
enabled = acc01
equity_comparison_accounts = acc01
mode.acc01 = full
""".strip()
            + "\n",
            encoding="utf-8",
        )
        base = datetime(2026, 8, 10, 2, 0, 0, tzinfo=timezone.utc)
        for i in range(20):
            self.store.add_wallet_snapshot(
                (base + timedelta(minutes=i * 5)).isoformat(),
                100.0 + i,
                source="API",
            )

        app = create_app(config_path=str(cfg_path))
        with TestClient(app) as client:
            # 1. Cold request returns 200 with ETag and gzip encoding
            r1 = client.get(
                "/api/accounts/equity-comparison?all_time=true",
                headers={"Accept-Encoding": "gzip"},
            )
            self.assertEqual(r1.status_code, 200)
            self.assertEqual(r1.headers.get("cache-control"), "no-store")
            etag1 = r1.headers.get("etag")
            self.assertTrue(etag1 and etag1.startswith('W/"'))
            latest1 = r1.json()["series"][0]["latest_equity"]
            self.assertEqual(latest1, 119.0)

            # 2. Conditional request with matching ETag returns 304 and empty body
            r2 = client.get(
                "/api/accounts/equity-comparison?all_time=true",
                headers={"If-None-Match": etag1, "Accept-Encoding": "gzip"},
            )
            self.assertEqual(r2.status_code, 304)
            self.assertEqual(r2.content, b"")
            self.assertEqual(r2.headers.get("etag"), etag1)
            self.assertEqual(r2.headers.get("cache-control"), "no-store")

            chart_url = "/api/accounts/equity-comparison?all_time=true&include_events=false"
            chart_etag = client.get(chart_url).headers["etag"]
            self.store.scoped("acc02").add_wallet_snapshot(base.isoformat(), 500.0)
            with patch.object(app.state.ctx.provider, "accounts_equity_comparison", side_effect=AssertionError):
                unrelated = client.get(
                    chart_url,
                    headers={"If-None-Match": chart_etag},
                )
                self.assertEqual(unrelated.status_code, 304)

            # 3. DB write instantaneously invalidates cached response & ETag
            self.store.add_wallet_snapshot(
                (base + timedelta(minutes=200)).isoformat(),
                155.5,
                source="API",
            )
            r3 = client.get(
                "/api/accounts/equity-comparison?all_time=true",
                headers={"If-None-Match": etag1, "Accept-Encoding": "gzip"},
            )
            self.assertEqual(r3.status_code, 200)
            self.assertNotEqual(r3.headers.get("etag"), etag1)
            self.assertEqual(r3.json()["series"][0]["latest_equity"], 155.5)
            chart = client.get(chart_url, headers={"If-None-Match": chart_etag})
            self.assertEqual(chart.status_code, 200)
            self.assertEqual(chart.json()["series"][0]["latest_equity"], 155.5)

            with patch.object(app.state.ctx.provider, "snapshot", return_value={"db_error": "busy"}):
                self.assertEqual(client.get("/api/account/acc01/core").status_code, 503)
            self.assertEqual(client.get("/api/account/acc01/core").status_code, 200)


if __name__ == "__main__":
    unittest.main()
