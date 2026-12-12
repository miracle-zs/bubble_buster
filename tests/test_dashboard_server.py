import tempfile
import unittest
import sqlite3
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Dict
from pathlib import Path
from unittest.mock import Mock, patch

from dashboard_server import (
    DashboardDataProvider,
    render_account_dashboard_html,
    render_accounts_overview_html,
)
from core.state_store import StateStore


class DashboardServerTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        root = Path(self.temp_dir.name)
        self.db_path = str(root / "state.db")
        self.log_file = str(root / "strategy.log")

        schema_path = str(Path(__file__).resolve().parents[1] / "schema.sql")
        self.store = StateStore(db_path=self.db_path, schema_path=schema_path)
        self.store.init_schema()

        with open(self.log_file, "w", encoding="utf-8") as f:
            f.write("line-a\nline-b\nline-c\n")

    def tearDown(self) -> None:
        self.temp_dir.cleanup()

    def _backdate_runs(self, timestamp: str = "2026-01-01T00:00:00+00:00") -> None:
        with sqlite3.connect(self.db_path) as conn:
            conn.execute("UPDATE runs SET started_at_utc = ?", (timestamp,))

    def test_overview_latest_wallet_balance_is_per_account_and_uses_seek_index(self) -> None:
        provider = DashboardDataProvider(
            db_path=self.db_path, log_file=self.log_file, timezone_name="UTC", entry_hour=7, entry_minute=40,
            overview_account_ids=["acc01", "acc02"],
        )
        store1, store2 = self.store.scoped("acc01"), self.store.scoped("acc02")
        store1.add_wallet_snapshot("2026-01-01T00:00:00+00:00", 100, source="API")
        store1.add_wallet_snapshot("2026-01-02T00:00:00+00:00", 0, source="API", error="fetch failed")
        store1.add_wallet_snapshot("2026-01-03T00:00:00+00:00", 90, source="API")
        store2.add_wallet_snapshot("2026-01-01T00:00:00+00:00", 200, source="API")
        with sqlite3.connect(self.db_path) as raw:
            raw.row_factory = sqlite3.Row
            rows = provider._configured_accounts_summary_rows(raw, ["acc01", "acc02"])
            plan = raw.execute(
                "EXPLAIN QUERY PLAN SELECT balance_usdt FROM wallet_snapshots WHERE account_id = ? AND error IS NULL ORDER BY id DESC LIMIT 1",
                ("acc01",),
            ).fetchall()
        self.assertEqual([row["wallet_balance_usdt"] for row in rows], [90, 200])
        self.assertTrue(any("idx_wallet_snapshots_account_id_id" in str(tuple(row)) for row in plan))

    def test_snapshot_without_runs_keeps_cashflows_and_skips_trade_history(self) -> None:
        provider = DashboardDataProvider(self.db_path, self.log_file, "UTC", 7, 40)
        for account, amount in (("acc01", 10.0), ("acc02", 20.0)):
            self.store.scoped(account).add_cashflow_event(
                "2026-01-01T00:00:00+00:00", "USDT", amount, "TRANSFER"
            )
        self.store.scoped("acc02").create_run("2026-01-01")
        with patch.object(provider, "_load_trade_outcome_stats") as stats, patch.object(
            provider, "_list_unpriced_closed_positions"
        ) as unpriced:
            snapshot = provider.snapshot(account_id="acc01", include_curves=False)
        stats.assert_not_called()
        unpriced.assert_not_called()
        self.assertNotIn("db_error", snapshot)
        self.assertEqual([row["amount"] for row in snapshot["cashflow_events"]], [10.0])
        self.assertEqual(snapshot["events"], [])
        timestamp = datetime.fromisoformat(snapshot["generated_at_utc"])
        with provider._connect_ctx() as conn:
            expected = provider._load_trade_outcome_stats(conn, timestamp, "acc01")
        self.assertEqual(snapshot["trade_outcome_stats"], expected)

    def test_latest_displayed_tasks_seek_by_account_task_and_id(self) -> None:
        provider = DashboardDataProvider(self.db_path, self.log_file, "UTC", 7, 40)
        for account, summary in (("acc01", "old"), ("acc02", "other"), ("acc01", "new")):
            self.store.record_task_execution(
                account_id=account, task_name="manage", status="SUCCESS", summary=summary,
            )
        with provider._connect_ctx() as conn:
            statements: list[str] = []
            conn.set_trace_callback(statements.append)
            tasks = provider._latest_task_executions_from_db(conn, ["acc01", "acc02", "acc03"])
            query = next(sql for sql in statements if "FROM task_executions" in sql)
            plan = conn.execute("EXPLAIN QUERY PLAN " + query).fetchall()
        self.assertEqual(tasks["acc01"]["manage"]["summary"], "new")
        self.assertEqual(tasks["acc02"]["manage"]["summary"], "other")
        self.assertNotIn("acc03", tasks)
        self.assertTrue(any("idx_task_executions_account_task_id" in row["detail"]
                            and "task_name=?" in row["detail"] for row in plan))

    def test_snapshot_contains_runs_positions_events(self) -> None:
        run_id, _ = self.store.create_run("2026-02-13")
        self.store.finalize_run(run_id, "SUCCESS", "done")

        now = datetime.now(timezone.utc).replace(microsecond=0)
        position_id = self.store.insert_position(
            run_id=run_id,
            symbol="BTCUSDT",
            side="SHORT",
            qty=0.01,
            entry_price=50000.0,
            liq_price_open=60000.0,
            tp_price=40000.0,
            sl_price=59000.0,
            tp_order_id=1001,
            sl_order_id=1002,
            tp_client_order_id="tp-x",
            sl_client_order_id="sl-x",
            opened_at_utc=now.isoformat(),
            expire_at_utc=now.isoformat(),
            status="OPEN",
        )

        self.store.add_order_event(
            symbol="BTCUSDT",
            position_id=position_id,
            event_time_utc=now.isoformat(),
            order_payload={
                "orderId": 1001,
                "clientOrderId": "tp-x",
                "type": "TAKE_PROFIT_MARKET",
                "side": "BUY",
                "price": "0",
                "origQty": "0.01",
                "status": "NEW",
            },
        )

        provider = DashboardDataProvider(
            db_path=self.db_path,
            log_file=self.log_file,
            timezone_name="UTC",
            entry_hour=7,
            entry_minute=40,
        )

        snapshot = provider.snapshot(log_lines=2)

        self.assertEqual(snapshot["summary"]["open_positions"], 1)
        self.assertEqual(snapshot["summary"]["open_symbols"], 1)
        self.assertEqual(snapshot["summary"]["last_run_status"], "SUCCESS")
        self.assertEqual(len(snapshot["runs"]), 1)
        self.assertEqual(len(snapshot["open_positions"]), 1)
        self.assertEqual(len(snapshot["events"]), 1)
        self.assertEqual(snapshot["log_tail"], ["line-b", "line-c"])
        self.assertIn("next_entry_local", snapshot)
        self.assertGreaterEqual(snapshot["seconds_to_next_entry"], 0)
        self.assertIn("equity_curve", snapshot)
        self.assertIn("drawdown_stats", snapshot)
        self.assertIn("wallet", snapshot)
        self.assertIn("cashflow_events", snapshot)
        self.assertIn("unpriced_closed_details", snapshot)
        self.assertIn("net_cashflow_usdt", snapshot["summary"])
        self.assertEqual(snapshot["open_positions"][0]["notional"], 500.0)
        self.assertEqual(snapshot["open_positions"][0]["notional_source"], "ENTRY_PRICE_ESTIMATE")

    def test_loss_cut_uses_current_risk_cycle_not_historical_lock(self) -> None:
        scoped = self.store.scoped("acc04")
        scoped.set_lock_state("portfolio_loss_cut_v1", {
            "cycle_date": "2026-10-07", "baseline_equity_usdt": 289.77563058,
            "threshold_equity_usdt": 279.63348351, "loss_pct": 3.5,
        })
        scoped.save_risk_cycle_target_set("LOSS_CUT", "2026-10-09", {
            "cycle_date": "2026-10-09", "baseline_equity_usdt": 276.70522059,
            "threshold_equity_usdt": 267.02053787, "loss_pct": 3.5,
        }, "MONITORING")
        provider = DashboardDataProvider(db_path=self.db_path, log_file=self.log_file,
                                         timezone_name="Asia/Shanghai", entry_hour=7, entry_minute=40)
        with provider._connect_ctx() as conn:
            stop = provider._load_portfolio_loss_cut_state(conn, account_id="acc04",
                                                         current_equity_usdt=276.5609, open_positions=3)
        self.assertEqual(stop["cycle_date"], "2026-10-09")
        self.assertEqual(stop["status"], "MONITORING")
        self.assertAlmostEqual(stop["current_return_pct"], -0.05215680)
        self.assertAlmostEqual(stop["distance_pct"], 3.44784320)
        self.assertEqual(stop["source"], "RISK_CYCLE_TARGET_SET")

    def test_snapshot_exposes_backend_portfolio_loss_cut_state(self) -> None:
        account_id = "acc04"
        run_id, _ = self.store.create_run("2026-08-23", account_id=account_id)
        now = "2026-08-23T12:00:00+00:00"
        position_id = self.store.insert_position(
            run_id=run_id,
            symbol="TUTUSDT",
            side="SHORT",
            qty=558.0,
            entry_price=0.06096,
            liq_price_open=0.12,
            tp_price=0.055,
            sl_price=0.07198,
            tp_order_id=None,
            sl_order_id=None,
            tp_client_order_id=None,
            sl_client_order_id=None,
            opened_at_utc=now,
            expire_at_utc=now,
            status="OPEN",
        )
        account_store = self.store.scoped(account_id)
        account_store.add_wallet_snapshot(
            "2026-08-22T23:59:38+00:00",
            283.78986596,
            source="API",
        )
        account_store.add_wallet_snapshot(
            "2026-08-23T00:00:38+00:00",
            282.29224992,
            source="API",
        )
        account_store.add_wallet_snapshot(
            "2026-08-23T11:37:30+00:00",
            273.62408136,
            source="API",
        )
        account_store.set_lock_state(
            "portfolio_loss_cut_v1",
            {
                "cycle_date": "2026-08-23",
                "baseline_equity_usdt": 282.29224992,
                "baseline_captured_at_utc": "2026-08-23T00:00:38+00:00",
                "threshold_equity_usdt": 272.41202117,
                "current_equity_usdt": 273.62408136,
                "loss_pct": 3.5,
                "triggered": False,
                "close_complete": False,
            },
        )
        provider = DashboardDataProvider(
            db_path=self.db_path,
            log_file=self.log_file,
            timezone_name="Asia/Shanghai",
            entry_hour=7,
            entry_minute=40,
        )

        payload = provider.snapshot(
            log_lines=0,
            account_id=account_id,
            include_details=False,
            include_curves=False,
            include_trade_stats=False,
        )

        stop = payload["portfolio_loss_cut"]
        self.assertEqual(stop["status"], "MONITORING")
        self.assertFalse(stop["threshold_reached"])
        self.assertFalse(stop["triggered"])
        self.assertFalse(stop["close_complete"])
        self.assertEqual(stop["open_positions"], 1)
        self.assertAlmostEqual(stop["baseline_equity"], 282.29224992)
        self.assertAlmostEqual(stop["threshold_equity"], 272.41202117)
        self.assertAlmostEqual(stop["current_equity"], 273.62408136)

        account_store.set_lock_state(
            "portfolio_loss_cut_v1",
            {
                "cycle_date": "2026-08-23",
                "baseline_equity_usdt": 282.29224992,
                "baseline_captured_at_utc": "2026-08-23T00:00:38+00:00",
                "threshold_equity_usdt": 272.41202117,
                "current_equity_usdt": 272.29564335,
                "loss_pct": 3.5,
                "triggered": False,
                "close_complete": False,
            },
        )
        account_store.add_wallet_snapshot(
            "2026-08-23T12:11:30+00:00",
            272.29564335,
            source="API",
        )
        threshold_reached = provider.snapshot(
            log_lines=0,
            account_id=account_id,
            include_details=False,
            include_curves=False,
            include_trade_stats=False,
        )["portfolio_loss_cut"]
        self.assertEqual(threshold_reached["status"], "THRESHOLD_REACHED")
        self.assertTrue(threshold_reached["threshold_reached"])
        self.assertFalse(threshold_reached["triggered"])

        account_store.set_lock_state(
            "portfolio_loss_cut_v1",
            {
                "cycle_date": "2026-08-23",
                "baseline_equity_usdt": 282.29224992,
                "baseline_captured_at_utc": "2026-08-23T00:00:38+00:00",
                "threshold_equity_usdt": 272.41202117,
                "current_equity_usdt": 272.29564335,
                "loss_pct": 3.5,
                "triggered": True,
                "close_complete": True,
                "triggered_at_utc": "2026-08-23T12:11:30+00:00",
            },
        )

        inconsistent = provider.snapshot(
            log_lines=0,
            account_id=account_id,
            include_details=False,
            include_curves=False,
            include_trade_stats=False,
        )["portfolio_loss_cut"]
        self.assertEqual(inconsistent["status"], "CLOSING")
        self.assertTrue(inconsistent["reported_close_complete"])
        self.assertFalse(inconsistent["close_complete"])
        self.assertTrue(inconsistent["state_inconsistent"])

        self.store.mark_position_closed(
            position_id=position_id,
            status="CLOSED_PORTFOLIO_LOSS_CUT",
            close_reason="PORTFOLIO_EQUITY_LOSS_CUT",
            close_order_id=9001,
        )
        completed = provider.snapshot(
            log_lines=0,
            account_id=account_id,
            include_details=False,
            include_curves=False,
            include_trade_stats=False,
        )["portfolio_loss_cut"]
        self.assertEqual(completed["status"], "TRIGGERED_COMPLETE")
        self.assertTrue(completed["close_complete"])
        self.assertFalse(completed["state_inconsistent"])
        overview_row = next(
            row for row in provider.accounts_summary()["accounts"] if row["account_id"] == account_id
        )
        self.assertEqual(overview_row["portfolio_loss_cut"]["status"], "TRIGGERED_COMPLETE")

    @patch("socket.socket.connect")
    def test_snapshot_enriches_positions_from_live_exchange_data(self, connect) -> None:
        run_id, _ = self.store.create_run("2026-02-13")
        now = datetime.now(timezone.utc).replace(microsecond=0)
        self.store.insert_position(
            run_id=run_id,
            symbol="BTCUSDT",
            side="SHORT",
            qty=0.01,
            entry_price=50000.0,
            liq_price_open=60000.0,
            tp_price=40000.0,
            sl_price=59000.0,
            tp_order_id=1001,
            sl_order_id=1002,
            tp_client_order_id="tp-x",
            sl_client_order_id="sl-x",
            opened_at_utc=now.isoformat(),
            expire_at_utc=now.isoformat(),
            status="OPEN",
        )

        self.store.replace_account_state(
            captured_at_utc=now.isoformat(),
            wallet_balance=1000.0,
            unrealized_pnl=-10.0,
            equity=990.0,
            available_balance=800.0,
            positions=[
                {
                    "symbol": "BTCUSDT",
                    "positionAmt": "-0.01",
                    "positionSide": "BOTH",
                    "entryPrice": "50000",
                    "markPrice": "51000",
                    "unRealizedProfit": "-10",
                    "liquidationPrice": "60000",
                    "isolatedMargin": "100",
                }
            ],
        )
        self.store.upsert_exchange_order_state(
            {
                "symbol": "BTCUSDT",
                "orderId": 1001,
                "clientOrderId": "tp-x",
                "type": "TAKE_PROFIT_MARKET",
                "status": "NEW",
            },
            source="USER_STREAM",
        )
        self.store.upsert_exchange_order_state(
            {
                "symbol": "BTCUSDT",
                "orderId": 1002,
                "clientOrderId": "sl-x",
                "type": "STOP_MARKET",
                "status": "NEW",
            },
            source="USER_STREAM",
        )
        provider = DashboardDataProvider(
            db_path=self.db_path,
            log_file=self.log_file,
            timezone_name="UTC",
            entry_hour=7,
            entry_minute=40,
        )

        row = provider.snapshot(log_lines=0)["open_positions"][0]

        self.assertTrue(row["live_data_available"])
        self.assertEqual(row["mark_price"], 51000.0)
        self.assertEqual(row["unrealized_pnl"], -10.0)
        self.assertEqual(row["unrealized_pnl_pct"], -10.0)
        self.assertEqual(row["notional"], 510.0)
        self.assertEqual(row["notional_source"], "MARK_PRICE")
        self.assertEqual(row["tp_order_status"], "NEW")
        self.assertEqual(row["sl_order_status"], "NEW")
        connect.assert_not_called()

    @patch("socket.socket.connect")
    def test_readonly_snapshot_shows_exchange_positions_without_strategy_rows(self, connect) -> None:
        readonly_store = self.store.scoped("readonly01")
        readonly_store.replace_account_state(
            captured_at_utc=datetime.now(timezone.utc).replace(microsecond=0).isoformat(),
            wallet_balance=1000.0,
            unrealized_pnl=250.0,
            equity=1250.0,
            available_balance=500.0,
            positions=[
                {
                    "symbol": "BTCUSDT",
                    "positionAmt": "-0.25",
                    "positionSide": "BOTH",
                    "entryPrice": "65000",
                    "markPrice": "64000",
                    "unRealizedProfit": "250",
                    "liquidationPrice": "72000",
                    "isolatedMargin": "1000",
                    "positionInitialMargin": "1000",
                    "notional": "16000",
                    "leverage": "16",
                },
                {
                    "symbol": "ETHUSDT",
                    "positionAmt": "0",
                    "positionSide": "BOTH",
                },
            ],
        )
        readonly_store.upsert_exchange_order_state(
            {
                "symbol": "BTCUSDT",
                "orderId": 1001,
                "clientOrderId": "readonly-tp",
                "type": "TAKE_PROFIT_MARKET",
                "side": "BUY",
                "positionSide": "BOTH",
                "stopPrice": "63000",
                "status": "NEW",
                "closePosition": True,
            },
            source="USER_STREAM",
        )
        readonly_store.upsert_exchange_order_state(
            {
                "symbol": "BTCUSDT",
                "orderId": 1002,
                "clientOrderId": "readonly-sl",
                "type": "STOP_MARKET",
                "side": "BUY",
                "positionSide": "BOTH",
                "stopPrice": "72000",
                "status": "NEW",
                "closePosition": True,
            },
            source="USER_STREAM",
        )

        provider = DashboardDataProvider(
            db_path=self.db_path,
            log_file=self.log_file,
            timezone_name="UTC",
            entry_hour=7,
            entry_minute=40,
            account_modes={"readonly01": "readonly"},
            overview_account_ids=["readonly01"],
        )

        snapshot = provider.snapshot(
            log_lines=0,
            account_id="readonly01",
            include_curves=False,
            include_balance_curve=False,
            include_trade_stats=False,
        )

        self.assertEqual(snapshot["summary"]["open_positions"], 1)
        self.assertEqual(snapshot["summary"]["open_symbols"], 1)
        self.assertEqual(snapshot["live_position_source"], "LOCAL_ACCOUNT_STATE")
        self.assertEqual(len(snapshot["open_positions"]), 1)
        row = snapshot["open_positions"][0]
        self.assertTrue(row["readonly_live"])
        self.assertEqual(row["live_position_source"], "LOCAL_ACCOUNT_STATE")
        self.assertEqual(row["symbol"], "BTCUSDT")
        self.assertEqual(row["side"], "SHORT")
        self.assertAlmostEqual(row["qty"], 0.25)
        self.assertEqual(row["entry_price"], 65000.0)
        self.assertEqual(row["mark_price"], 64000.0)
        self.assertEqual(row["unrealized_pnl"], 250.0)
        self.assertAlmostEqual(row["unrealized_pnl_notional_pct"], 1.5625)
        self.assertAlmostEqual(row["unrealized_pnl_margin_pct"], 25.0)
        self.assertAlmostEqual(row["unrealized_pnl_pct"], 25.0)
        self.assertEqual(row["notional_source"], "EXCHANGE_NOTIONAL")
        self.assertEqual(row["actual_margin"], 1000.0)
        self.assertEqual(row["actual_margin_source"], "ACCOUNT_POSITION_INITIAL_MARGIN")
        self.assertEqual(row["tp_price"], 63000.0)
        self.assertEqual(row["sl_price"], 72000.0)
        self.assertEqual(row["tp_order_status"], "NEW")
        self.assertEqual(row["sl_order_status"], "NEW")
        self.assertEqual(row["tp_order_id"], 1001)
        self.assertEqual(row["sl_order_id"], 1002)

        summary_row = provider.accounts_summary()["accounts"][0]
        self.assertEqual(summary_row["account_id"], "readonly01")
        self.assertEqual(summary_row["open_positions"], 1)
        self.assertEqual(summary_row["open_symbols"], 1)
        connect.assert_not_called()

    def test_snapshot_without_trade_stats_still_returns_curve_stats(self) -> None:
        now = datetime.now(timezone.utc).replace(microsecond=0)
        self.store.scoped("acc01").add_wallet_snapshot(
            (now - timedelta(minutes=1)).isoformat(),
            1000.0,
            source="API",
        )
        self.store.scoped("acc01").add_wallet_snapshot(now.isoformat(), 990.0, source="API")

        provider = DashboardDataProvider(
            db_path=self.db_path,
            log_file=self.log_file,
            timezone_name="UTC",
            entry_hour=7,
            entry_minute=40,
        )

        snapshot = provider.snapshot(
            log_lines=0,
            window_hours=24,
            account_id="acc01",
            include_details=False,
            include_log=False,
            include_curves=True,
            include_balance_curve=True,
            include_trade_stats=False,
        )

        self.assertEqual(len(snapshot["strategy_equity_curve"]), 2)
        self.assertEqual(snapshot["drawdown_stats_strategy"]["realized_fill_count"], 0)

    def test_accounts_equity_comparison_starts_at_portfolio_take_profit_launch(self) -> None:
        self.store.scoped("acc01").add_wallet_snapshot(
            "2026-08-09T23:00:00+00:00",
            900.0,
            source="API",
        )
        self.store.scoped("acc01").add_wallet_snapshot(
            "2026-08-10T02:00:00+00:00",
            1000.0,
            source="API",
        )
        self.store.scoped("acc01").add_wallet_snapshot(
            "2026-08-10T03:00:00+00:00",
            1100.0,
            source="API",
        )

        provider = DashboardDataProvider(
            db_path=self.db_path,
            log_file=self.log_file,
            timezone_name="UTC",
            entry_hour=7,
            entry_minute=40,
            overview_account_ids=["acc01"],
        )

        payload = provider.accounts_equity_comparison(window_hours=None)
        self.assertEqual(
            payload["comparison_start_at_utc"],
            "2026-08-10T01:32:10+00:00",
        )
        self.assertEqual(
            payload["baseline"],
            "first_valid_snapshot_at_or_after_portfolio_take_profit_launch",
        )
        row = payload["series"][0]
        self.assertEqual(row["status"], "OK")
        self.assertEqual(row["baseline_at_utc"], "2026-08-10T02:00:00+00:00")
        self.assertEqual(len(row["points"]), 2)
        self.assertAlmostEqual(row["change_pct"], 10.0, places=5)

    def test_accounts_equity_comparison_distinguishes_take_profit_retry_events(self) -> None:
        self.store.scoped("acc01").add_wallet_snapshot(
            "2026-08-10T02:00:00+00:00",
            1000.0,
            source="API",
        )
        with open(self.log_file, "w", encoding="utf-8") as f:
            f.write(
                "\n".join(
                    [
                        "2026-08-10 03:00:00,000 - WARNING - core.runtime_service - service portfolio take-profit account=acc01 result={'status': 'TRIGGERED', 'actual_profit_pct': 2.5}",
                        "2026-08-10 03:01:00,000 - WARNING - core.runtime_service - service portfolio take-profit account=acc01 result={'status': 'TRIGGERED_RETRY', 'actual_profit_pct': 2.4}",
                    ]
                )
                + "\n"
            )

        provider = DashboardDataProvider(
            db_path=self.db_path,
            log_file=self.log_file,
            timezone_name="UTC",
            entry_hour=7,
            entry_minute=40,
            overview_account_ids=["acc01"],
        )

        events = provider.accounts_equity_comparison(window_hours=None)["events"]
        self.assertEqual([event["status"] for event in events], ["TRIGGERED", "TRIGGERED_RETRY"])
        self.assertEqual(
            [event["label"] for event in events],
            ["组合止盈首次触发", "组合止盈重试"],
        )

    def test_accounts_equity_comparison_coalesces_retries_and_marks_completion(self) -> None:
        self.store.scoped("acc01").add_wallet_snapshot(
            "2026-08-10T02:00:00+00:00",
            1000.0,
            source="API",
        )
        with open(self.log_file, "w", encoding="utf-8") as f:
            f.write(
                "\n".join(
                    [
                        "2026-08-10 03:00:00,000 - WARNING - core.runtime_service - service portfolio take-profit account=acc01 result={'status': 'TRIGGERED', 'cycle_date': '2026-08-10', 'close_complete': False, 'actual_profit_pct': 2.5}",
                        "2026-08-10 03:01:00,000 - WARNING - core.runtime_service - service portfolio take-profit account=acc01 result={'status': 'TRIGGERED_RETRY', 'cycle_date': '2026-08-10', 'close_complete': False, 'actual_profit_pct': 2.4, 'pending': 4, 'errors': 0}",
                        "2026-08-10 03:02:00,000 - WARNING - core.runtime_service - service portfolio take-profit account=acc01 result={'status': 'TRIGGERED_RETRY', 'cycle_date': '2026-08-10', 'close_complete': False, 'actual_profit_pct': 2.3, 'pending': 2, 'errors': 0}",
                        "2026-08-10 03:03:00,000 - WARNING - core.runtime_service - service portfolio take-profit account=acc01 result={'status': 'TRIGGERED_RETRY', 'cycle_date': '2026-08-10', 'close_complete': True, 'actual_profit_pct': 2.2, 'pending': 0, 'errors': 0}",
                        "2026-08-10 03:04:00,000 - WARNING - core.runtime_service - service portfolio take-profit account=acc01 result={'status': 'ALREADY_TRIGGERED', 'cycle_date': '2026-08-10', 'close_complete': True, 'actual_profit_pct': 2.1, 'pending': 0, 'errors': 0}",
                    ]
                )
                + "\n"
            )

        provider = DashboardDataProvider(
            db_path=self.db_path,
            log_file=self.log_file,
            timezone_name="UTC",
            entry_hour=7,
            entry_minute=40,
            overview_account_ids=["acc01"],
        )

        events = provider.accounts_equity_comparison(window_hours=None)["events"]
        self.assertEqual(
            [event["label"] for event in events],
            ["组合止盈首次触发", "组合止盈重试", "组合止盈完成"],
        )
        self.assertEqual(events[1]["retry_count"], 2)
        self.assertEqual(events[1]["pending"], 2)
        self.assertEqual(events[1]["first_retry_at_utc"], "2026-08-10T03:01:00+00:00")
        self.assertEqual(events[1]["last_retry_at_utc"], "2026-08-10T03:02:00+00:00")
        self.assertEqual(events[2]["status"], "ALREADY_TRIGGERED")
        self.assertTrue(events[2]["close_complete"])
        self.assertEqual(events[2]["retry_count"], 3)
        self.assertEqual(events[2]["t_utc"], "2026-08-10T03:03:00+00:00")

    def test_accounts_equity_comparison_reads_completion_from_manage_summary(self) -> None:
        self.store.scoped("acc01").add_wallet_snapshot(
            "2026-08-10T02:00:00+00:00",
            1000.0,
            source="API",
        )
        with open(self.log_file, "w", encoding="utf-8") as f:
            f.write(
                "\n".join(
                    [
                        "2026-08-10 03:00:00,000 - WARNING - core.runtime_service - service portfolio take-profit account=acc01 result={'status': 'TRIGGERED', 'cycle_date': '2026-08-10', 'close_complete': False, 'actual_profit_pct': 2.5}",
                        "2026-08-10 03:01:00,000 - WARNING - core.runtime_service - service portfolio take-profit account=acc01 result={'status': 'TRIGGERED_RETRY', 'cycle_date': '2026-08-10', 'close_complete': False, 'actual_profit_pct': 2.4, 'pending': 1, 'errors': 0}",
                        "2026-08-10 03:02:00,000 - INFO - core.runtime_service - service manage summary: {'acc01': {'portfolio_take_profit': {'status': 'ALREADY_TRIGGERED', 'cycle_date': '2026-08-10', 'close_complete': True, 'actual_profit_pct': 2.3}}}",
                    ]
                )
                + "\n"
            )

        provider = DashboardDataProvider(
            db_path=self.db_path,
            log_file=self.log_file,
            timezone_name="UTC",
            entry_hour=7,
            entry_minute=40,
            overview_account_ids=["acc01"],
        )

        events = provider.accounts_equity_comparison(window_hours=None)["events"]
        self.assertEqual([event["label"] for event in events], ["组合止盈首次触发", "组合止盈重试", "组合止盈完成"])
        self.assertEqual(events[-1]["t_utc"], "2026-08-10T03:02:00+00:00")
        self.assertEqual(events[-1]["retry_count"], 1)

    def test_accounts_equity_comparison_excludes_readonly_accounts(self) -> None:
        self.store.scoped("acc01").add_wallet_snapshot(
            "2026-08-10T02:00:00+00:00",
            1000.0,
            source="API",
        )
        self.store.scoped("readonly01").add_wallet_snapshot(
            "2026-08-10T02:00:00+00:00",
            2000.0,
            source="API",
        )

        provider = DashboardDataProvider(
            db_path=self.db_path,
            log_file=self.log_file,
            timezone_name="UTC",
            entry_hour=7,
            entry_minute=40,
            account_modes={"readonly01": "readonly"},
            overview_account_ids=["acc01", "readonly01"],
        )

        payload = provider.accounts_equity_comparison(window_hours=None)
        self.assertEqual(
            [row["account_id"] for row in payload["series"]],
            ["acc01"],
        )

    def test_accounts_equity_comparison_includes_explicitly_configured_readonly_accounts(self) -> None:
        for account_id, balance in (
            ("acc01", 1000.0),
            ("acc02", 1100.0),
            ("acc03", 1200.0),
            ("acc04", 1300.0),
            ("readonly01", 2000.0),
        ):
            self.store.scoped(account_id).add_wallet_snapshot(
                "2026-08-10T02:00:00+00:00",
                balance,
                source="API",
            )

        provider = DashboardDataProvider(
            db_path=self.db_path,
            log_file=self.log_file,
            timezone_name="UTC",
            entry_hour=7,
            entry_minute=40,
            account_modes={
                "acc01": "readonly",
                "acc02": "readonly",
                "acc03": "readonly",
                "acc04": "full",
                "readonly01": "readonly",
            },
            overview_account_ids=["acc01", "acc02", "acc03", "acc04", "readonly01"],
            equity_comparison_account_ids=["acc01", "acc02", "acc03", "acc04"],
        )

        payload = provider.accounts_equity_comparison(window_hours=None)
        self.assertEqual(
            [row["account_id"] for row in payload["series"]],
            ["acc01", "acc02", "acc03", "acc04"],
        )

    def test_snapshot_without_db_file(self) -> None:
        missing_db = str(Path(self.temp_dir.name) / "missing.db")
        provider = DashboardDataProvider(
            db_path=missing_db,
            log_file=self.log_file,
            timezone_name="UTC",
            entry_hour=7,
            entry_minute=40,
        )
        snapshot = provider.snapshot(log_lines=1)
        self.assertEqual(snapshot["summary"]["open_positions"], 0)
        self.assertEqual(snapshot["log_tail"], ["line-c"])

    def test_connect_ctx_closes_connection(self) -> None:
        provider = DashboardDataProvider(
            db_path=self.db_path,
            log_file=self.log_file,
            timezone_name="UTC",
            entry_hour=7,
            entry_minute=40,
        )
        conn = None
        with provider._connect_ctx() as active:
            conn = active
            active.execute("SELECT 1").fetchone()
        self.assertIsNotNone(conn)
        with self.assertRaises(sqlite3.ProgrammingError):
            conn.execute("SELECT 1").fetchone()  # type: ignore[union-attr]

    def test_connections_enable_wal_and_busy_timeout(self) -> None:
        provider = DashboardDataProvider(
            db_path=self.db_path,
            log_file=self.log_file,
            timezone_name="UTC",
            entry_hour=7,
            entry_minute=40,
        )
        conn = provider._connect()
        try:
            busy_timeout = conn.execute("PRAGMA busy_timeout").fetchone()[0]
            journal_mode = conn.execute("PRAGMA journal_mode").fetchone()[0]
        finally:
            conn.close()

        self.assertGreaterEqual(int(busy_timeout), 30000)
        self.assertEqual(str(journal_mode).lower(), "wal")

    def test_window_picker_refreshes_curve_without_core_request(self) -> None:
        dashboard_js = (Path(__file__).resolve().parents[1] / "app_static/dashboard.js").read_text(encoding="utf-8")
        handler = dashboard_js.split('el.windowRow.addEventListener("click"', 1)[1].split(
            "refreshCurveFast({ forceChart: true });",
            1,
        )[0]
        self.assertNotIn("refreshCore", handler)
        # Also confirm refreshCore does not trigger ECharts rebuilds on every 5s poll
        core_block = dashboard_js.split("function refreshCore(", 1)[1].split("function refreshCurveFast(", 1)[0]
        self.assertIn("rerenderFromLatest({ updateChart: false })", core_block)

    def test_accounts_summary_returns_grouped_metrics(self) -> None:
        run1, _ = self.store.create_run("2026-02-13", account_id="acc01")
        run2, _ = self.store.create_run("2026-02-13", account_id="acc02")
        now = datetime.now(timezone.utc).replace(microsecond=0).isoformat()
        self.store.insert_position(
            run_id=run1,
            symbol="AUSDT",
            side="SHORT",
            qty=1.0,
            entry_price=100.0,
            liq_price_open=150.0,
            tp_price=90.0,
            sl_price=120.0,
            tp_order_id=None,
            sl_order_id=None,
            tp_client_order_id=None,
            sl_client_order_id=None,
            opened_at_utc=now,
            expire_at_utc=now,
            status="OPEN",
        )
        self.store.insert_position(
            run_id=run2,
            symbol="BUSDT",
            side="SHORT",
            qty=2.0,
            entry_price=200.0,
            liq_price_open=250.0,
            tp_price=180.0,
            sl_price=220.0,
            tp_order_id=None,
            sl_order_id=None,
            tp_client_order_id=None,
            sl_client_order_id=None,
            opened_at_utc=now,
            expire_at_utc=now,
            status="OPEN",
        )
        self.store.scoped("acc01").add_wallet_snapshot(now, 1000.0, source="API")
        self.store.scoped("acc02").add_wallet_snapshot(now, 2000.0, source="API")

        provider = DashboardDataProvider(
            db_path=self.db_path,
            log_file=self.log_file,
            timezone_name="UTC",
            entry_hour=7,
            entry_minute=40,
        )
        payload = provider.accounts_summary()
        account_ids = [row["account_id"] for row in payload["accounts"]]
        self.assertIn("acc01", account_ids)
        self.assertIn("acc02", account_ids)

    def test_task_status_parser_reads_only_appended_log_data(self) -> None:
        with open(self.log_file, "w", encoding="utf-8") as f:
            f.write(
                "2026-08-28 07:40:15,865 - INFO - core.runtime_service - "
                "service entry result: {'acc01': {'status': 'SUCCESS', 'opened': 1, 'failed': 0, 'skipped': 0}}\n"
            )

        provider = DashboardDataProvider(
            db_path=self.db_path,
            log_file=self.log_file,
            timezone_name="UTC",
            entry_hour=7,
            entry_minute=40,
        )

        first = provider._parse_task_statuses_from_logs()
        self.assertEqual(first["acc01"]["entry"]["status"], "SUCCESS")

        with open(self.log_file, "a", encoding="utf-8") as f:
            f.write(
                "2026-08-28 08:00:15,865 - INFO - core.runtime_service - "
                "service manage summary: {'acc01': {'account_id': 'acc01', 'summary': {'total': 2, 'errors': 0}}}\n"
            )

        second = provider._parse_task_statuses_from_logs()
        self.assertEqual(second["acc01"]["entry"]["status"], "SUCCESS")
        self.assertEqual(second["acc01"]["manage"]["status"], "SUCCESS")
        self.assertIs(first, second)

    def test_accounts_summary_fast_omits_expensive_task_details(self) -> None:
        provider = DashboardDataProvider(
            db_path=self.db_path,
            log_file=self.log_file,
            timezone_name="UTC",
            entry_hour=7,
            entry_minute=40,
            overview_account_ids=["acc01"],
        )

        payload = provider.accounts_summary(include_details=False)

        self.assertEqual(payload["accounts"][0]["account_id"], "acc01")
        self.assertNotIn("tasks", payload["accounts"][0])
        self.assertNotIn("entry_progress", payload["accounts"][0])

    def test_accounts_summary_cache_serves_fast_and_details_views(self) -> None:
        provider = DashboardDataProvider(
            db_path=self.db_path,
            log_file=self.log_file,
            timezone_name="UTC",
            entry_hour=7,
            entry_minute=40,
            overview_account_ids=["acc01"],
        )

        provider.refresh_accounts_summary_cache()
        provider.accounts_summary = Mock(side_effect=AssertionError("cache should be warm"))  # type: ignore[method-assign]

        fast = provider.cached_accounts_summary_fast()
        details = provider.cached_accounts_summary_details()
        complete = provider.cached_accounts_summary()

        self.assertEqual(fast["accounts"][0]["account_id"], "acc01")
        self.assertNotIn("tasks", fast["accounts"][0])
        self.assertTrue(details["ready"])
        self.assertIn("tasks", details["accounts"][0])
        self.assertIn("tasks", complete["accounts"][0])

    def test_accounts_summary_uses_configured_accounts_without_wallet_account_scan(self) -> None:
        run1, _ = self.store.create_run("2026-02-13", account_id="acc01")
        now = datetime.now(timezone.utc).replace(microsecond=0).isoformat()
        self.store.insert_position(
            run_id=run1,
            symbol="AUSDT",
            side="SHORT",
            qty=1.0,
            entry_price=100.0,
            liq_price_open=150.0,
            tp_price=90.0,
            sl_price=120.0,
            tp_order_id=None,
            sl_order_id=None,
            tp_client_order_id=None,
            sl_client_order_id=None,
            opened_at_utc=now,
            expire_at_utc=now,
            status="OPEN",
        )
        self.store.scoped("acc01").add_wallet_snapshot(now, 1000.0, source="API")
        self.store.scoped("acc02").add_wallet_snapshot(now, 2000.0, source="API")

        provider = DashboardDataProvider(
            db_path=self.db_path,
            log_file=self.log_file,
            timezone_name="UTC",
            entry_hour=7,
            entry_minute=40,
            overview_account_ids=["acc01", "acc02"],
        )
        seen_sql = []
        original_query_rows = provider._query_rows

        def recording_query_rows(conn, sql, params=()):
            seen_sql.append(" ".join(str(sql).split()))
            return original_query_rows(conn, sql, params)

        provider._query_rows = recording_query_rows  # type: ignore[method-assign]

        payload = provider.accounts_summary()
        rows = {row["account_id"]: row for row in payload["accounts"]}

        self.assertEqual(set(rows), {"acc01", "acc02"})
        self.assertAlmostEqual(float(rows["acc01"]["wallet_balance_usdt"]), 1000.0)
        self.assertAlmostEqual(float(rows["acc02"]["wallet_balance_usdt"]), 2000.0)
        combined_sql = "\n".join(seen_sql)
        self.assertNotIn("SELECT DISTINCT account_id FROM wallet_snapshots", combined_sql)
        self.assertNotIn("MAX(id) AS max_id FROM wallet_snapshots GROUP BY account_id", combined_sql)
        wallet_queries = [sql for sql in seen_sql if "FROM wallet_snapshots" in sql]
        self.assertEqual(len(wallet_queries), 1)
        self.assertIn("WHERE account_id = ?", wallet_queries[0])
        self.assertIn("ORDER BY id DESC LIMIT 1", wallet_queries[0])

    def test_accounts_summary_reads_cached_trade_stats_without_live_fetch(self) -> None:
        class CachedFetcher:
            def __init__(self) -> None:
                self.cached_calls = 0

            def get_cached_stats(self, *, account_id: str, lookback_days: int) -> SimpleNamespace:
                self.cached_calls += 1
                return SimpleNamespace(
                    total_realized_pnl=1.0,
                    total_trades=2,
                    win_count=1,
                    loss_count=1,
                    win_rate_pct=50.0,
                    gross_profit=2.0,
                    gross_loss=1.0,
                    profit_factor=2.0,
                    avg_win=2.0,
                    avg_loss=1.0,
                    last_updated_utc="2026-08-15T00:00:00+00:00",
                    net_realized_pnl=0.8,
                    commission_usdt=-0.1,
                    funding_fee_usdt=-0.1,
                )

            def refresh_stats(self, **kwargs):
                raise AssertionError("homepage must not fetch Binance synchronously")

        fetcher = CachedFetcher()
        provider = DashboardDataProvider(
            db_path=self.db_path,
            log_file=self.log_file,
            timezone_name="UTC",
            entry_hour=7,
            entry_minute=40,
            overview_account_ids=["readonly01"],
            account_modes={"readonly01": "readonly"},
            trade_stats_fetchers={"readonly01": fetcher},
        )

        row = provider.accounts_summary()["accounts"][0]

        self.assertEqual(row["trade_stats"]["total_trades"], 2)
        self.assertEqual(fetcher.cached_calls, 1)

    def test_accounts_summary_includes_task_status_from_service_logs(self) -> None:
        self.store.create_run("2026-02-13", account_id="acc01")
        self.store.create_run("2026-02-13", account_id="acc02")
        self.store.create_run("2026-02-13", account_id="acc03")
        self._backdate_runs()
        with open(self.log_file, "w", encoding="utf-8") as f:
            f.write(
                "\n".join(
                    [
                        "2026-02-27 07:40:15,865 - INFO - core.runtime_service - service entry result: {'acc01': {'status': 'SUCCESS', 'opened': 10, 'failed': 0, 'skipped': 0}, 'acc02': {'status': 'FAILED', 'opened': 2, 'failed': 8, 'skipped': 0}}",
                        "2026-02-27 11:55:01,180 - INFO - core.runtime_service - service daily loss-cut result: {'acc01': {'total': 16, 'closed_loss_cut': 5, 'errors': 0}, 'acc02': {'total': 10, 'closed_loss_cut': 4, 'errors': 1}}",
                        "2026-02-27 12:00:08,090 - INFO - core.runtime_service - service noon protection result: {'acc01': {'total': 11, 'updated_sl': 11, 'skipped': 0, 'errors': 0}, 'acc02': {'total': 6, 'updated_sl': 1, 'skipped': 0, 'errors': 5}}",
                        "2026-02-27 12:01:08,090 - INFO - core.runtime_service - service manage summary: {'acc01': {'account_id': 'acc01', 'summary': {'total': 3, 'closed_tp': 0, 'closed_sl': 0, 'closed_timeout': 0, 'closed_external': 0, 'updated_sl': 0, 'errors': 0}}, 'acc02': {'account_id': 'acc02', 'error': 'cooling-off'}}",
                        "2026-02-27 12:02:08,090 - INFO - core.runtime_service - service equity recovery take-profit account=acc01 result: {'status': 'TRIGGERED', 'adjusted': 4, 'errors': 0, 'reduced_notional': 320.5}",
                        "2026-02-27 13:02:08,090 - WARNING - core.runtime_service - service portfolio take-profit account=acc02 result={'status': 'TRIGGERED', 'cycle_date': '2026-02-27', 'baseline_equity': 1000.0, 'current_equity': 1090.0, 'threshold_equity': 1090.0, 'actual_profit_pct': 9.0, 'closed_take_profit': 6, 'errors': 0}",
                    ]
                )
                + "\n"
            )

        provider = DashboardDataProvider(
            db_path=self.db_path,
            log_file=self.log_file,
            timezone_name="UTC",
            entry_hour=7,
            entry_minute=40,
        )
        payload = provider.accounts_summary()
        rows = {row["account_id"]: row for row in payload["accounts"]}

        self.assertEqual(rows["acc01"]["tasks"]["entry"]["status"], "SUCCESS")
        self.assertIn("opened=10", rows["acc01"]["tasks"]["entry"]["summary"])
        self.assertEqual(rows["acc02"]["tasks"]["entry"]["status"], "FAILED")
        self.assertEqual(rows["acc02"]["tasks"]["daily_loss_cut"]["status"], "PARTIAL")
        self.assertEqual(rows["acc02"]["tasks"]["noon_protection"]["status"], "PARTIAL")
        self.assertEqual(rows["acc02"]["tasks"]["manage"]["status"], "FAILED")
        self.assertEqual(rows["acc01"]["tasks"]["equity_recovery_take_profit"]["status"], "SUCCESS")
        self.assertEqual(rows["acc02"]["tasks"]["equity_recovery_take_profit"]["status"], "SUCCESS")
        self.assertIn("profit=9.00%", rows["acc02"]["tasks"]["equity_recovery_take_profit"]["summary"])
        self.assertEqual(rows["acc03"]["tasks"]["entry"]["status"], "RUNNING")

    def test_accounts_summary_falls_back_to_persisted_entry_run_when_log_is_missing(self) -> None:
        run_id, _ = self.store.create_run("2026-07-18", account_id="acc01")
        self.store.finalize_run(
            run_id,
            "SUCCESS",
            "run_id=x, opened=4, failed=1, entry_failed=1, exit_setup_failed=0, skipped_existing=2",
        )

        provider = DashboardDataProvider(
            db_path=self.db_path,
            log_file=self.log_file,
            timezone_name="UTC",
            entry_hour=7,
            entry_minute=40,
        )

        payload = provider.accounts_summary()
        row = next(item for item in payload["accounts"] if item["account_id"] == "acc01")

        self.assertEqual(row["tasks"]["entry"]["status"], "SUCCESS")
        self.assertIn("opened=4", row["tasks"]["entry"]["summary"])
        self.assertIn("failed=1", row["tasks"]["entry"]["summary"])
        self.assertIn("skipped=2", row["tasks"]["entry"]["summary"])
        self.assertIsNotNone(row["tasks"]["entry"]["time_local"])

    def test_entry_progress_reads_new_plan_instead_of_stale_legacy_lock(self) -> None:
        run_id, _ = self.store.create_run("2026-10-09", account_id="acc04")
        scoped = self.store.scoped("acc04")
        scoped.set_lock_state("bearish_hour_entry_wait_v1", {
            "run_id": "yesterday", "pending": {"0": {"symbol": "OLDUSDT"}},
        })
        scoped.save_entry_plan(
            plan_id="bearish_hour_entry_wait_v1", symbol="ALL", status="WAITING_KLINE",
            next_wakeup_utc="2026-10-08T23:59:50+00:00",
            plan_payload={
                "run_id": run_id, "entry_scale_in_mode": "after_bullish_bearish_independent",
                "deadline_utc": "2026-10-09T15:40:00+00:00",
                "pending": {str(i): {"symbol": f"COIN{i}USDT", "phase": "INITIAL",
                                      "hour_open_utc": "2026-10-08T23:00:00+00:00"} for i in range(10)},
            },
        )
        provider = DashboardDataProvider(db_path=self.db_path, log_file=self.log_file,
                                         timezone_name="Asia/Shanghai", entry_hour=7, entry_minute=40)
        row = next(a for a in provider.accounts_summary()["accounts"] if a["account_id"] == "acc04")
        progress = row["entry_progress"]
        self.assertEqual(progress["status"], "WAITING")
        self.assertEqual(progress["waiting_count"], 10)
        self.assertEqual(progress["entry_action_target_count"], 20)
        self.assertEqual(progress["entry_action_scale_in_mode"], "after_bullish_bearish_independent")
        self.assertEqual(progress["next_check_local"], "2026-10-09 07:59:50")
        self.assertIn("waiting=10", row["tasks"]["entry"]["summary"])

    def test_completed_new_plan_does_not_resurrect_legacy_wait(self) -> None:
        scoped = self.store.scoped("acc04")
        scoped.set_lock_state("bearish_hour_entry_wait_v1", {"pending": {"0": {"symbol": "OLDUSDT"}}})
        scoped.save_entry_plan(plan_id="bearish_hour_entry_wait_v1", symbol="ALL", status="COMPLETED", plan_payload={})
        provider = DashboardDataProvider(db_path=self.db_path, log_file=self.log_file,
                                         timezone_name="UTC", entry_hour=7, entry_minute=40)
        with provider._connect_ctx() as conn:
            states = provider._entry_wait_states_from_db(conn, ["acc04"])
        self.assertFalse(states.get("acc04", {}).get("pending"))

    def test_accounts_summary_reports_persisted_bearish_entry_wait_as_running(self) -> None:
        run_id, _ = self.store.create_run("2026-07-18", account_id="acc01")
        now = datetime.now(timezone.utc).replace(microsecond=0)
        self.store.insert_position(
            run_id=run_id,
            symbol="BTCUSDT",
            side="SHORT",
            qty=1.0,
            entry_price=100.0,
            liq_price_open=150.0,
            tp_price=None,
            sl_price=120.0,
            tp_order_id=None,
            sl_order_id=1001,
            tp_client_order_id=None,
            sl_client_order_id="sl-btc",
            opened_at_utc=now.isoformat(),
            expire_at_utc=(now + timedelta(days=2)).isoformat(),
            status="OPEN",
        )
        self.store.scoped("acc01").set_lock_state(
            "bearish_hour_entry_wait_v1",
            {
                "run_id": run_id,
                "deadline_utc": (now + timedelta(hours=8)).isoformat(),
                "updated_at_utc": now.isoformat(),
                "pending": {
                    "1": {
                        "symbol": "ETHUSDT",
                        "signal_time_utc": now.isoformat(),
                        "hour_open_utc": now.replace(minute=0, second=0).isoformat(),
                    },
                    "2": {
                        "symbol": "SOLUSDT",
                        "signal_time_utc": now.isoformat(),
                        "hour_open_utc": now.replace(minute=0, second=0).isoformat(),
                    },
                },
            },
        )

        provider = DashboardDataProvider(
            db_path=self.db_path,
            log_file=self.log_file,
            timezone_name="UTC",
            entry_hour=7,
            entry_minute=40,
        )

        payload = provider.accounts_summary()
        row = next(item for item in payload["accounts"] if item["account_id"] == "acc01")

        self.assertEqual(row["tasks"]["entry"]["status"], "RUNNING")
        self.assertIn("waiting=2", row["tasks"]["entry"]["summary"])
        progress = row["entry_progress"]
        self.assertEqual(progress["status"], "WAITING")
        self.assertEqual(progress["target_count"], 3)
        self.assertEqual(progress["opened_count"], 1)
        self.assertEqual(progress["waiting_count"], 2)
        self.assertEqual([item["symbol"] for item in progress["opened_symbols"]], ["BTCUSDT"])
        self.assertEqual(
            [item["symbol"] for item in progress["waiting_symbols"]],
            ["ETHUSDT", "SOLUSDT"],
        )
        self.assertIsNotNone(progress["next_check_local"])
        self.assertIsNotNone(progress["deadline_local"])

    def test_accounts_summary_keeps_completed_entry_progress_after_wait_state_is_cleared(self) -> None:
        run_id, _ = self.store.create_run("2026-07-18", account_id="acc01")
        now = datetime.now(timezone.utc).replace(microsecond=0)
        for symbol in ("BTCUSDT", "ETHUSDT"):
            self.store.insert_position(
                run_id=run_id,
                symbol=symbol,
                side="SHORT",
                qty=1.0,
                entry_price=100.0,
                liq_price_open=150.0,
                tp_price=None,
                sl_price=120.0,
                tp_order_id=None,
                sl_order_id=1001,
                tp_client_order_id=None,
                sl_client_order_id=f"sl-{symbol}",
                opened_at_utc=now.isoformat(),
                expire_at_utc=(now + timedelta(days=2)).isoformat(),
                status="OPEN",
            )
        self.store.finalize_run(
            run_id,
            "SUCCESS",
            "run_id=x, opened=2, failed=2, entry_failed=1, exit_setup_failed=1, skipped_existing=1",
        )
        self.store.scoped("acc01").set_lock_state("bearish_hour_entry_wait_v1", {})

        provider = DashboardDataProvider(
            db_path=self.db_path,
            log_file=self.log_file,
            timezone_name="UTC",
            entry_hour=7,
            entry_minute=40,
        )

        row = provider.accounts_summary()["accounts"][0]
        progress = row["entry_progress"]
        self.assertEqual(progress["status"], "PARTIAL")
        self.assertEqual(progress["target_count"], 4)
        self.assertEqual(progress["opened_count"], 2)
        self.assertEqual(progress["waiting_count"], 0)
        self.assertEqual(progress["failed_count"], 2)
        self.assertEqual(progress["entry_failed_count"], 1)
        self.assertEqual(progress["exit_setup_failed_count"], 1)
        self.assertEqual(progress["skipped_count"], 1)
        self.assertEqual(
            [item["symbol"] for item in progress["opened_symbols"]],
            ["BTCUSDT", "ETHUSDT"],
        )

    def test_accounts_summary_counts_entry_actions_separately_from_position_rows(self) -> None:
        run_id, _ = self.store.create_run("2026-07-18", account_id="acc01")
        account_store = self.store.scoped("acc01")
        initial_one = self.store.insert_position(
            run_id=run_id,
            symbol="BTCUSDT",
            side="SHORT",
            qty=1.0,
            entry_price=100.0,
            liq_price_open=150.0,
            tp_price=None,
            sl_price=120.0,
            tp_order_id=None,
            sl_order_id=None,
            tp_client_order_id=None,
            sl_client_order_id=None,
            opened_at_utc="2026-07-18T00:00:00+00:00",
            expire_at_utc="2026-07-20T00:00:00+00:00",
            status="OPEN",
        )
        initial_two = self.store.insert_position(
            run_id=run_id,
            symbol="ETHUSDT",
            side="SHORT",
            qty=1.0,
            entry_price=100.0,
            liq_price_open=150.0,
            tp_price=None,
            sl_price=120.0,
            tp_order_id=None,
            sl_order_id=None,
            tp_client_order_id=None,
            sl_client_order_id=None,
            opened_at_utc="2026-07-18T00:00:00+00:00",
            expire_at_utc="2026-07-20T00:00:00+00:00",
            status="OPEN",
        )
        independent_row = self.store.insert_position(
            run_id=run_id,
            symbol="SOLUSDT",
            side="SHORT",
            qty=1.0,
            entry_price=100.0,
            liq_price_open=150.0,
            tp_price=None,
            sl_price=120.0,
            tp_order_id=None,
            sl_order_id=None,
            tp_client_order_id=None,
            sl_client_order_id=None,
            opened_at_utc="2026-07-18T02:00:00+00:00",
            expire_at_utc="2026-07-20T02:00:00+00:00",
            status="OPEN",
        )

        for position_id, symbol in ((initial_one, "BTCUSDT"), (initial_two, "ETHUSDT")):
            account_store.add_order_event(
                symbol=symbol,
                position_id=position_id,
                event_time_utc="2026-07-18T00:00:00+00:00",
                order_payload={
                    "orderId": position_id,
                    "clientOrderId": f"t10s-ent-{symbol}",
                    "type": "MARKET",
                    "side": "SELL",
                    "status": "FILLED",
                    "origQty": "1",
                },
            )
        account_store.add_order_event(
            symbol="BTCUSDT",
            position_id=initial_one,
            event_time_utc="2026-07-18T01:00:00+00:00",
            order_payload={
                "orderId": 101,
                "clientOrderId": "t10s-add-BTCUSDT",
                "type": "MARKET",
                "side": "SELL",
                "status": "FILLED",
                "origQty": "1",
                "entry_audit": {"entry_stage": "SCALE_IN", "signal_independent": False},
            },
        )
        account_store.add_order_event(
            symbol="SOLUSDT",
            position_id=independent_row,
            event_time_utc="2026-07-18T02:00:00+00:00",
            order_payload={
                "orderId": 102,
                "clientOrderId": "t10s-add-SOLUSDT",
                "type": "MARKET",
                "side": "SELL",
                "status": "FILLED",
                "origQty": "1",
                "entry_audit": {"entry_stage": "SCALE_IN", "signal_independent": True},
            },
        )
        self.store.finalize_run(
            run_id,
            "SUCCESS",
            "opened=3, failed=0, entry_failed=0, entry_scale_in_mode=after_bullish_bearish_independent, "
            "scale_in_added=1, scale_in_failed=0, scale_in_skipped=0, skipped_existing=0",
        )

        provider = DashboardDataProvider(
            db_path=self.db_path,
            log_file=self.log_file,
            timezone_name="UTC",
            entry_hour=7,
            entry_minute=40,
        )

        progress = provider.accounts_summary()["accounts"][0]["entry_progress"]
        self.assertEqual(progress["position_count"], 3)
        self.assertEqual(progress["entry_action_completed_count"], 4)
        self.assertEqual(progress["entry_action_target_count"], 4)
        self.assertEqual(progress["entry_action_initial_count"], 2)
        self.assertEqual(progress["entry_action_scale_in_count"], 2)
        self.assertEqual(
            [(item["entry_stage"], item["symbol"]) for item in progress["entry_actions"]],
            [
                ("INITIAL", "BTCUSDT"),
                ("INITIAL", "ETHUSDT"),
                ("SCALE_IN", "BTCUSDT"),
                ("SCALE_IN", "SOLUSDT"),
            ],
        )
        self.assertTrue(progress["entry_actions"][-1]["signal_independent"])

    def test_entry_progress_uses_entry_cycle_instead_of_calendar_day(self) -> None:
        run_id, _ = self.store.create_run("2026-07-24", account_id="acc01")
        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """
                UPDATE runs
                SET started_at_utc = ?, completed_at_utc = ?, status = ?, message = ?
                WHERE run_id = ?
                """,
                (
                    "2026-07-24T23:40:00+00:00",
                    "2026-07-25T07:00:00+00:00",
                    "SUCCESS",
                    "opened=10, failed=0, entry_failed=0, exit_setup_failed=0, skipped_existing=0",
                    run_id,
                ),
            )

        provider = DashboardDataProvider(
            db_path=self.db_path,
            log_file=self.log_file,
            timezone_name="Asia/Shanghai",
            entry_hour=7,
            entry_minute=40,
        )
        with provider._connect_ctx() as conn:
            before_next_entry = provider._entry_progresses_from_db(
                conn,
                ["acc01"],
                now_local=datetime(2026, 7, 26, 1, 30, tzinfo=provider.local_tz),
            )
            after_next_entry = provider._entry_progresses_from_db(
                conn,
                ["acc01"],
                now_local=datetime(2026, 7, 26, 7, 40, tzinfo=provider.local_tz),
            )

        self.assertTrue(before_next_entry["acc01"]["is_today"])
        self.assertFalse(after_next_entry["acc01"]["is_today"])

    def test_accounts_summary_finds_morning_entry_result_in_large_current_log(self) -> None:
        self.store.create_run("2026-06-29", account_id="acc01")
        self._backdate_runs()
        with open(self.log_file, "w", encoding="utf-8") as f:
            f.write(
                "2026-06-29 07:40:14,932 - INFO - core.runtime_service - "
                "service entry result: {'acc01': {'status': 'SUCCESS', 'opened': 9, "
                "'failed': 1, 'skipped': 0, 'entry_failed_symbols': ['OUSDT']}}\n"
            )
            for i in range(25001):
                f.write(
                    f"2026-06-29 15:00:{i % 60:02d},000 - INFO - core.runtime_service - "
                    f"service wallet snapshot account=acc01: {{'snapshot_id': {i}}}\n"
                )

        provider = DashboardDataProvider(
            db_path=self.db_path,
            log_file=self.log_file,
            timezone_name="UTC",
            entry_hour=7,
            entry_minute=40,
        )
        payload = provider.accounts_summary()
        row = payload["accounts"][0]

        self.assertEqual(row["tasks"]["entry"]["status"], "SUCCESS")
        self.assertEqual(row["tasks"]["entry"]["time_local"], "2026-06-29 07:40:14")
        self.assertIn("opened=9", row["tasks"]["entry"]["summary"])
        self.assertIn("failed_symbols=OUSDT", row["tasks"]["entry"]["summary"])

    def test_accounts_summary_keeps_full_symbol_lists_for_task_details(self) -> None:
        self.store.create_run("2026-02-13", account_id="acc01")
        self._backdate_runs()
        with open(self.log_file, "w", encoding="utf-8") as f:
            f.write(
                "\n".join(
                    [
                        "2026-02-27 07:40:15,865 - INFO - core.runtime_service - service entry result: {'acc01': {'status': 'PARTIAL', 'opened': 5, 'failed': 4, 'skipped': 1, 'entry_failed_symbols': ['OPNUSDT', 'METUSDT', 'BTCUSDT', 'ETHUSDT', 'SOLUSDT', 'DOGEUSDT'], 'skipped_symbols': ['XRPUSDT']}}",
                        "2026-02-27 11:55:01,180 - INFO - core.runtime_service - service daily loss-cut result: {'acc01': {'total': 7, 'closed_loss_cut': 3, 'errors': 1, 'closed_symbols': ['BTCUSDT', 'ETHUSDT', 'SOLUSDT', 'DOGEUSDT'], 'failed_symbols': ['OPNUSDT']}}",
                    ]
                )
                + "\n"
            )

        provider = DashboardDataProvider(
            db_path=self.db_path,
            log_file=self.log_file,
            timezone_name="UTC",
            entry_hour=7,
            entry_minute=40,
        )
        payload = provider.accounts_summary()
        rows = {row["account_id"]: row for row in payload["accounts"]}

        self.assertIn(
            "failed_symbols=OPNUSDT,METUSDT,BTCUSDT,ETHUSDT,SOLUSDT,DOGEUSDT",
            rows["acc01"]["tasks"]["entry"]["summary"],
        )
        self.assertIn("skipped_symbols=XRPUSDT", rows["acc01"]["tasks"]["entry"]["summary"])
        self.assertIn(
            "closed_symbols=BTCUSDT,ETHUSDT,SOLUSDT,DOGEUSDT",
            rows["acc01"]["tasks"]["daily_loss_cut"]["summary"],
        )
        self.assertIn("failed_symbols=OPNUSDT", rows["acc01"]["tasks"]["daily_loss_cut"]["summary"])

    def test_account_snapshot_filters_by_account_id(self) -> None:
        now = datetime.now(timezone.utc).replace(microsecond=0).isoformat()
        run1, _ = self.store.create_run("2026-02-13", account_id="acc01")
        run2, _ = self.store.create_run("2026-02-13", account_id="acc02")
        self.store.insert_position(
            run_id=run1,
            symbol="ACC01USDT",
            side="SHORT",
            qty=1.0,
            entry_price=100.0,
            liq_price_open=150.0,
            tp_price=90.0,
            sl_price=120.0,
            tp_order_id=None,
            sl_order_id=None,
            tp_client_order_id=None,
            sl_client_order_id=None,
            opened_at_utc=now,
            expire_at_utc=now,
            status="OPEN",
        )
        self.store.insert_position(
            run_id=run2,
            symbol="ACC02USDT",
            side="SHORT",
            qty=1.0,
            entry_price=100.0,
            liq_price_open=150.0,
            tp_price=90.0,
            sl_price=120.0,
            tp_order_id=None,
            sl_order_id=None,
            tp_client_order_id=None,
            sl_client_order_id=None,
            opened_at_utc=now,
            expire_at_utc=now,
            status="OPEN",
        )
        self.store.scoped("acc01").add_wallet_snapshot(now, 111.0, source="API")
        self.store.scoped("acc02").add_wallet_snapshot(now, 222.0, source="API")

        provider = DashboardDataProvider(
            db_path=self.db_path,
            log_file=self.log_file,
            timezone_name="UTC",
            entry_hour=7,
            entry_minute=40,
        )
        payload = provider.snapshot(log_lines=0, account_id="acc01")
        symbols = {row["symbol"] for row in payload["open_positions"]}
        self.assertEqual(symbols, {"ACC01USDT"})
        self.assertEqual(payload["account_id"], "acc01")

    def test_equity_curve_and_wallet_cache(self) -> None:
        run_id, _ = self.store.create_run("2026-02-14")
        now = datetime.now(timezone.utc).replace(microsecond=0)
        position_id = self.store.insert_position(
            run_id=run_id,
            symbol="TESTUSDT",
            side="SHORT",
            qty=2.0,
            entry_price=100.0,
            liq_price_open=140.0,
            tp_price=80.0,
            sl_price=120.0,
            tp_order_id=2001,
            sl_order_id=2002,
            tp_client_order_id="tp-t",
            sl_client_order_id="sl-t",
            opened_at_utc=now.isoformat(),
            expire_at_utc=now.isoformat(),
            status="OPEN",
        )
        close_payload: Dict[str, object] = {
            "orderId": 2001,
            "clientOrderId": "tp-close",
            "type": "MARKET",
            "side": "BUY",
            "price": "0",
            "origQty": "2",
            "executedQty": "2",
            "avgPrice": "80",
            "realizedPnl": "40",
            "status": "FILLED",
        }
        self.store.add_order_event(
            symbol="TESTUSDT",
            position_id=position_id,
            event_time_utc=now.isoformat(),
            order_payload=close_payload,
        )
        self.store.mark_position_closed(
            position_id=position_id,
            status="CLOSED_TP",
            close_reason="TAKE_PROFIT_FILLED",
            close_order_id=2001,
        )

        self.store.add_wallet_snapshot("2026-02-13T00:00:00+00:00", 120.0, source="API")

        provider = DashboardDataProvider(
            db_path=self.db_path,
            log_file=self.log_file,
            timezone_name="UTC",
            entry_hour=7,
            entry_minute=40,
        )

        first = provider.snapshot(log_lines=0)

        self.assertEqual(first["wallet"]["source"], "DB")

        strategy_stats = first["drawdown_stats_strategy"]
        balance_stats = first["drawdown_stats_balance"]
        self.assertAlmostEqual(strategy_stats["total_realized_pnl"], 0.0)
        self.assertEqual(strategy_stats["closed_trades_priced"], 1)
        self.assertAlmostEqual(strategy_stats["win_rate_pct"], 100.0)
        self.assertAlmostEqual(strategy_stats["trade_realized_pnl"], 40.0)
        self.assertAlmostEqual(strategy_stats["gross_profit"], 40.0)
        self.assertAlmostEqual(strategy_stats["gross_loss_abs"], 0.0)
        self.assertAlmostEqual(strategy_stats["avg_win"], 40.0)
        self.assertAlmostEqual(strategy_stats["avg_loss_abs"], 0.0)
        self.assertIsNone(strategy_stats["profit_factor"])
        self.assertAlmostEqual(strategy_stats["net_cashflow_usdt"], 0.0)
        self.assertAlmostEqual(balance_stats["wallet_balance_usdt"], 120.0)
        self.assertEqual(balance_stats["closed_trades_priced"], 0)

        curve = first["balance_curve"]
        self.assertEqual(len(curve), 1)
        self.assertAlmostEqual(curve[0]["pnl"], 0.0)
        self.assertAlmostEqual(curve[0]["cum_pnl"], 0.0)
        self.assertAlmostEqual(curve[0]["equity"], 120.0)

    def test_equity_curve_prefers_wallet_snapshots(self) -> None:
        self.store.add_wallet_snapshot("2026-02-13T00:00:00+00:00", 100.0, source="API")
        self.store.add_wallet_snapshot("2026-02-13T00:01:00+00:00", 95.0, source="API")
        self.store.add_wallet_snapshot("2026-02-13T00:02:00+00:00", 110.0, source="API")

        provider = DashboardDataProvider(
            db_path=self.db_path,
            log_file=self.log_file,
            timezone_name="UTC",
            entry_hour=7,
            entry_minute=40,
        )
        snapshot = provider.snapshot(log_lines=0)
        curve = snapshot["balance_curve"]
        stats = snapshot["drawdown_stats_balance"]

        self.assertEqual(len(curve), 3)
        self.assertAlmostEqual(curve[0]["equity"], 100.0)
        self.assertAlmostEqual(curve[1]["equity"], 95.0)
        self.assertAlmostEqual(curve[-1]["equity"], 110.0)
        self.assertAlmostEqual(stats["max_drawdown"], 5.0)
        self.assertAlmostEqual(stats["max_drawdown_pct"], 5.0)

    def test_invalid_wallet_snapshot_does_not_poison_dashboard_equity(self) -> None:
        now = datetime.now(timezone.utc).replace(microsecond=0)
        self.store.add_wallet_snapshot(
            (now - timedelta(minutes=1)).isoformat(),
            1000.0,
            source="API",
        )
        self.store.add_wallet_snapshot(
            now.isoformat(),
            1200.0,
            source="API",
            error="position_risk: network down",
        )

        provider = DashboardDataProvider(
            db_path=self.db_path,
            log_file=self.log_file,
            timezone_name="UTC",
            entry_hour=7,
            entry_minute=40,
        )
        snapshot = provider.snapshot(
            log_lines=0,
            window_hours=24,
            include_details=False,
            include_log=False,
            include_curves=True,
            include_balance_curve=True,
            include_trade_stats=False,
        )

        self.assertEqual(snapshot["wallet"]["balance_usdt"], 1000.0)
        self.assertEqual(snapshot["balance_curve"][-1]["equity"], 1000.0)

    def test_downsampling_preserves_rounded_ties_and_endpoints(self) -> None:
        equities = [10.0, 10.0, 8.0, 7.999999999, 12.0, 11.0, 10.0]
        self.assertEqual(DashboardDataProvider._curve_indices(equities, 5), [0, 1, 4, 5, 6])
        self.assertEqual(DashboardDataProvider._curve_indices(equities, 6), [0, 1, 2, 4, 5, 6])

    def test_sampled_strategy_pnl_uses_previous_raw_balance_and_flow(self) -> None:
        start = datetime(2026, 2, 13, tzinfo=timezone.utc)
        times = [(start + timedelta(minutes=i)).isoformat() for i in range(252)]
        with sqlite3.connect(self.db_path) as conn:
            conn.executemany(
                """INSERT INTO wallet_snapshots(captured_at_utc, balance_usdt, created_at_utc)
                   VALUES (?, ?, ?)""",
                [(t, 100 + i + (50 if i >= 7 else 0), t) for i, t in enumerate(times)],
            )
        self.store.add_cashflow_event(times[7], "USDT", 50, "TRANSFER")
        provider = DashboardDataProvider(self.db_path, self.log_file, "UTC", 7, 40)
        snapshot = provider.snapshot(curve_points=100, include_trade_stats=False)
        strategy = snapshot["strategy_equity_curve"]
        self.assertEqual([point["t"] for point in strategy[:3]], [times[0], times[1], times[10]])
        self.assertEqual(strategy[2]["cum_cashflow"], 50)
        self.assertEqual(strategy[2]["pnl"], 1)
        self.assertEqual(strategy[2]["cum_pnl"], 10)
        self.assertEqual(snapshot["balance_curve"][2]["cum_pnl"], 60)
        self.assertEqual(strategy[-1]["t"], times[-1])

    def test_strategy_equity_ignores_cashflow(self) -> None:
        self.store.add_wallet_snapshot("2026-02-13T00:00:00+00:00", 100.0, source="API")
        self.store.add_wallet_snapshot("2026-02-13T00:01:00+00:00", 130.0, source="API")
        self.store.add_wallet_snapshot("2026-02-13T00:02:00+00:00", 125.0, source="API")
        self.store.add_cashflow_event(
            event_time_utc="2026-02-13T00:00:30+00:00",
            asset="USDT",
            amount=30.0,
            income_type="TRANSFER",
            tran_id="t-1",
        )

        provider = DashboardDataProvider(
            db_path=self.db_path,
            log_file=self.log_file,
            timezone_name="UTC",
            entry_hour=7,
            entry_minute=40,
        )
        snapshot = provider.snapshot(log_lines=0)
        strategy_curve = snapshot["strategy_equity_curve"]
        balance_curve = snapshot["balance_curve"]
        strategy_stats = snapshot["drawdown_stats_strategy"]

        self.assertEqual([round(x["equity"], 8) for x in balance_curve[:3]], [100.0, 130.0, 125.0])
        self.assertEqual([round(x["equity"], 8) for x in strategy_curve[:3]], [100.0, 100.0, 95.0])
        self.assertAlmostEqual(strategy_stats["net_cashflow_usdt"], 30.0)
        self.assertAlmostEqual(strategy_stats["total_realized_pnl"], -5.0)

    def test_strategy_equity_starts_equal_to_balance_when_prior_cashflow_exists(self) -> None:
        self.store.add_cashflow_event(
            event_time_utc="2026-02-12T23:59:00+00:00",
            asset="USDT",
            amount=50.0,
            income_type="TRANSFER",
            tran_id="t-prior",
        )
        self.store.add_wallet_snapshot("2026-02-13T00:00:00+00:00", 100.0, source="API")
        self.store.add_wallet_snapshot("2026-02-13T00:01:00+00:00", 120.0, source="API")

        provider = DashboardDataProvider(
            db_path=self.db_path,
            log_file=self.log_file,
            timezone_name="UTC",
            entry_hour=7,
            entry_minute=40,
        )
        snapshot = provider.snapshot(log_lines=0)
        strategy_curve = snapshot["strategy_equity_curve"]
        balance_curve = snapshot["balance_curve"]
        strategy_stats = snapshot["drawdown_stats_strategy"]

        self.assertEqual(round(strategy_curve[0]["equity"], 8), round(balance_curve[0]["equity"], 8))
        self.assertEqual(round(strategy_curve[1]["equity"], 8), round(balance_curve[1]["equity"], 8))
        self.assertAlmostEqual(strategy_stats["net_cashflow_usdt"], 0.0)

    def test_curve_window_uses_resample_instead_of_tail_limit(self) -> None:
        base = datetime.now(timezone.utc).replace(second=0, microsecond=0) - timedelta(minutes=179)
        for i in range(180):
            ts = (base + timedelta(minutes=i)).isoformat()
            equity = 1000.0 + (35.0 if i % 2 == 0 else -22.0) + i * 0.1
            self.store.add_wallet_snapshot(ts, equity, source="API")

        provider = DashboardDataProvider(
            db_path=self.db_path,
            log_file=self.log_file,
            timezone_name="UTC",
            entry_hour=7,
            entry_minute=40,
        )
        snapshot = provider.snapshot(log_lines=0, window_hours=12, curve_points=100)
        balance_curve = snapshot["balance_curve"]
        strategy_curve = snapshot["strategy_equity_curve"]

        self.assertLessEqual(len(balance_curve), 100)
        self.assertLessEqual(len(strategy_curve), 100)
        self.assertEqual(balance_curve[0]["t"], base.isoformat())
        self.assertEqual(balance_curve[-1]["t"], (base + timedelta(minutes=179)).isoformat())
        self.assertEqual(strategy_curve[0]["t"], base.isoformat())
        self.assertEqual(strategy_curve[-1]["t"], (base + timedelta(minutes=179)).isoformat())

    def test_trade_outcome_stats_require_exchange_realized_pnl(self) -> None:
        run_id, _ = self.store.create_run("2026-02-15")
        now = datetime.now(timezone.utc).replace(microsecond=0)
        position_id = self.store.insert_position(
            run_id=run_id,
            symbol="AZTECUSDT",
            side="SHORT",
            qty=10,
            entry_price=1.0,
            liq_price_open=2.0,
            tp_price=0.8,
            sl_price=1.2,
            tp_order_id=7001,
            sl_order_id=7002,
            tp_client_order_id="tp-az",
            sl_client_order_id="sl-az",
            opened_at_utc=now.isoformat(),
            expire_at_utc=now.isoformat(),
            status="OPEN",
        )
        self.store.mark_position_closed(
            position_id=position_id,
            status="CLOSED_EXTERNAL",
            close_reason="SHORT_POSITION_NOT_FOUND",
            close_order_id=None,
        )

        provider = DashboardDataProvider(
            db_path=self.db_path,
            log_file=self.log_file,
            timezone_name="UTC",
            entry_hour=7,
            entry_minute=40,
        )
        snapshot = provider.snapshot(log_lines=0)
        strategy_stats = snapshot["drawdown_stats_strategy"]
        unpriced = snapshot["unpriced_closed_details"]

        self.assertEqual(strategy_stats["closed_trades_priced"], 0)
        self.assertAlmostEqual(strategy_stats["trade_realized_pnl"], 0.0)
        self.assertEqual(len(unpriced), 1)
        self.assertEqual(unpriced[0]["detected_reason"], "MISSING_EXCHANGE_REALIZED_PNL")

    def test_trade_outcome_stats_include_profit_factor_and_avg_ratio(self) -> None:
        run_id, _ = self.store.create_run("2026-02-16")
        now = datetime.now(timezone.utc).replace(microsecond=0)

        win_id = self.store.insert_position(
            run_id=run_id,
            symbol="WINUSDT",
            side="SHORT",
            qty=1.0,
            entry_price=100.0,
            liq_price_open=130.0,
            tp_price=80.0,
            sl_price=120.0,
            tp_order_id=8101,
            sl_order_id=8102,
            tp_client_order_id="tp-win",
            sl_client_order_id="sl-win",
            opened_at_utc=now.isoformat(),
            expire_at_utc=now.isoformat(),
            status="OPEN",
        )
        self.store.add_order_event(
            symbol="WINUSDT",
            position_id=win_id,
            event_time_utc=now.isoformat(),
            order_payload={
                "orderId": 8101,
                "clientOrderId": "tp-win",
                "type": "MARKET",
                "side": "BUY",
                "price": "90",
                "origQty": "1",
                "executedQty": "1",
                "realizedPnl": "10",
                "status": "FILLED",
            },
        )
        self.store.mark_position_closed(
            position_id=win_id,
            status="CLOSED_TP",
            close_reason="TAKE_PROFIT_FILLED",
            close_order_id=8101,
        )

        loss_id = self.store.insert_position(
            run_id=run_id,
            symbol="LOSSUSDT",
            side="SHORT",
            qty=1.0,
            entry_price=100.0,
            liq_price_open=130.0,
            tp_price=80.0,
            sl_price=120.0,
            tp_order_id=8201,
            sl_order_id=8202,
            tp_client_order_id="tp-loss",
            sl_client_order_id="sl-loss",
            opened_at_utc=now.isoformat(),
            expire_at_utc=now.isoformat(),
            status="OPEN",
        )
        self.store.add_order_event(
            symbol="LOSSUSDT",
            position_id=loss_id,
            event_time_utc=now.isoformat(),
            order_payload={
                "orderId": 8202,
                "clientOrderId": "sl-loss",
                "type": "MARKET",
                "side": "BUY",
                "price": "110",
                "origQty": "1",
                "executedQty": "1",
                "realizedPnl": "-10",
                "status": "FILLED",
            },
        )
        self.store.mark_position_closed(
            position_id=loss_id,
            status="CLOSED_SL",
            close_reason="STOP_LOSS_FILLED",
            close_order_id=8202,
        )

        provider = DashboardDataProvider(
            db_path=self.db_path,
            log_file=self.log_file,
            timezone_name="UTC",
            entry_hour=7,
            entry_minute=40,
        )
        snapshot = provider.snapshot(log_lines=0)
        stats = snapshot["drawdown_stats_strategy"]

        self.assertEqual(stats["closed_trades_priced"], 2)
        self.assertAlmostEqual(stats["gross_profit"], 10.0)
        self.assertAlmostEqual(stats["gross_loss_abs"], 10.0)
        self.assertAlmostEqual(stats["avg_win"], 10.0)
        self.assertAlmostEqual(stats["avg_loss_abs"], 10.0)
        self.assertAlmostEqual(stats["profit_factor"], 1.0)
        self.assertAlmostEqual(stats["avg_win_loss_ratio"], 1.0)

    def test_trade_outcome_stats_use_exchange_realized_pnl_for_partial_exits(self) -> None:
        run_id, _ = self.store.create_run("2026-02-17")
        now = datetime.now(timezone.utc).replace(microsecond=0)
        position_id = self.store.insert_position(
            run_id=run_id,
            symbol="PARTIALUSDT",
            side="SHORT",
            qty=10.0,
            entry_price=100.0,
            liq_price_open=130.0,
            tp_price=80.0,
            sl_price=120.0,
            tp_order_id=8301,
            sl_order_id=8302,
            tp_client_order_id="tp-partial",
            sl_client_order_id="sl-partial",
            opened_at_utc=now.isoformat(),
            expire_at_utc=now.isoformat(),
            status="OPEN",
        )
        self.store.add_order_event(
            symbol="PARTIALUSDT",
            position_id=position_id,
            event_time_utc=now.isoformat(),
            order_payload={
                "orderId": 8301,
                "clientOrderId": "tp-partial-1",
                "type": "MARKET",
                "side": "BUY",
                "origQty": "4",
                "executedQty": "4",
                "avgPrice": "90",
                "realizedPnl": "4.0",
                "commission": "0.04",
                "commissionAsset": "USDT",
                "status": "FILLED",
            },
        )
        self.store.add_order_event(
            symbol="PARTIALUSDT",
            position_id=position_id,
            event_time_utc=(now + timedelta(seconds=1)).isoformat(),
            order_payload={
                "orderId": 8302,
                "clientOrderId": "tp-partial-2",
                "type": "MARKET",
                "side": "BUY",
                "origQty": "6",
                "executedQty": "6",
                "avgPrice": "105",
                "realizedPnl": "-3.0",
                "commission": "0.06",
                "commissionAsset": "USDT",
                "status": "FILLED",
            },
        )
        self.store.mark_position_closed(
            position_id=position_id,
            status="CLOSED_TP",
            close_reason="TAKE_PROFIT_FILLED",
            close_order_id=8302,
        )

        provider = DashboardDataProvider(
            db_path=self.db_path,
            log_file=self.log_file,
            timezone_name="UTC",
            entry_hour=7,
            entry_minute=40,
        )

        stats = provider.snapshot(log_lines=0)["drawdown_stats_strategy"]

        self.assertEqual(stats["closed_trades_priced"], 2)
        self.assertAlmostEqual(stats["trade_realized_pnl"], 1.0)
        self.assertAlmostEqual(stats["gross_profit"], 4.0)
        self.assertAlmostEqual(stats["gross_loss_abs"], 3.0)
        self.assertAlmostEqual(stats["trading_fees_usdt"], 0.1)
        self.assertAlmostEqual(stats["net_trade_pnl"], 0.9)

    def test_strategy_stats_include_all_time_account_pnl_adjusted_for_later_cashflows(self) -> None:
        now = datetime.now(timezone.utc).replace(microsecond=0)
        baseline = now - timedelta(days=2)
        self.store.add_cashflow_event(
            event_time_utc=(baseline - timedelta(minutes=1)).isoformat(),
            asset="USDT",
            amount=1000.0,
            income_type="TRANSFER",
            tran_id="before-baseline",
        )
        self.store.add_wallet_snapshot(baseline.isoformat(), 1000.0, source="API")
        self.store.add_cashflow_event(
            event_time_utc=(baseline + timedelta(minutes=1)).isoformat(),
            asset="USDT",
            amount=50.0,
            income_type="TRANSFER",
            tran_id="after-baseline",
        )
        self.store.add_wallet_snapshot(now.isoformat(), 371.0, source="API")

        provider = DashboardDataProvider(
            db_path=self.db_path,
            log_file=self.log_file,
            timezone_name="UTC",
            entry_hour=7,
            entry_minute=40,
        )

        stats = provider.snapshot(log_lines=0, window_hours=24)["drawdown_stats_strategy"]

        self.assertAlmostEqual(stats["all_time_account_pnl"], -679.0)
        self.assertAlmostEqual(stats["all_time_account_cashflow_usdt"], 50.0)
        self.assertAlmostEqual(stats["all_time_account_baseline_usdt"], 1000.0)

    def test_cashflow_stats_and_details_deduplicate_same_transfer_id(self) -> None:
        now = datetime.now(timezone.utc).replace(microsecond=0)
        self.store.add_wallet_snapshot((now - timedelta(hours=2)).isoformat(), 1000.0, source="API")
        self.store.add_wallet_snapshot(now.isoformat(), 900.0, source="API")
        with sqlite3.connect(self.db_path) as conn:
            for row_id in (1, 2):
                conn.execute(
                    """
                    INSERT INTO cashflow_events (
                        account_id, unique_key, event_time_utc, asset, amount, income_type,
                        symbol, tran_id, info, raw_json, created_at_utc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        "default",
                        f"duplicate-{row_id}",
                        (now - timedelta(hours=1)).isoformat(),
                        "USDT",
                        50.0,
                        "TRANSFER",
                        None,
                        "same-transfer",
                        "TRANSFER",
                        None,
                        now.isoformat(),
                    ),
                )
            conn.commit()

        provider = DashboardDataProvider(
            db_path=self.db_path,
            log_file=self.log_file,
            timezone_name="UTC",
            entry_hour=7,
            entry_minute=40,
        )
        snapshot = provider.snapshot(log_lines=0, window_hours=24)

        self.assertAlmostEqual(snapshot["drawdown_stats_strategy"]["all_time_account_cashflow_usdt"], 50.0)
        self.assertEqual(len(snapshot["cashflow_events"]), 1)

    def test_render_account_dashboard_html_escapes_account_id(self) -> None:
        html = render_account_dashboard_html(
            refresh_sec=5,
            account_id='acc01";alert(1);//',
            account_mode="full",
            strategy_note="TP 9% / 减仓50% / 浮亏砍仓ON",
            portfolio_loss_cut_enabled=True,
            portfolio_loss_cut_pct=3.5,
            portfolio_loss_cut_hour=8,
            portfolio_loss_cut_minute=0,
        )
        dashboard_js = (Path(__file__).resolve().parents[1] / "app_static/dashboard.js").read_text(encoding="utf-8")
        ops_js = (Path(__file__).resolve().parents[1] / "app_static/ops.js").read_text(encoding="utf-8")
        self.assertIn("encodeURIComponent(accountId)", dashboard_js)
        self.assertNotIn('/api/account/acc01";alert(1);//', html)
        self.assertIn('class="account-command-bar"', html)
        self.assertIn('class="summary-rail"', html)
        self.assertIn('class="surface risk-panel"', html)
        self.assertIn('class="surface readonly-stats-panel"', html)
        self.assertIn('class="surface section-block positions-panel"', html)
        self.assertIn('class="activity-tabs"', html)
        self.assertIn('class="diagnostics-panel"', html)
        self.assertIn("距组合止损", html)
        self.assertIn("当前持仓", html)
        self.assertIn("当前剩余金额 / 当前剩余数量", html)
        self.assertIn("账户活动", html)
        self.assertIn("诊断信息", html)
        self.assertIn('"accountMode": "full"', html)
        self.assertIn('"portfolioStopEnabled": true', html)
        self.assertIn('"portfolioStopPct": 3.5', html)
        self.assertIn("data && data.portfolio_loss_cut", dashboard_js)
        self.assertIn("ops.evaluatePortfolioStopState(", dashboard_js)
        self.assertIn('status === "TRIGGERED_COMPLETE"', ops_js)
        self.assertIn("if (afterIndex < 0) return null;", ops_js)
        self.assertIn("TP 9% / 减仓50% / 浮亏砍仓ON", html)
        self.assertNotIn("Bubble Buster Runtime Console", html)
        self.assertNotIn("<style>", html)

    def test_render_account_dashboard_html_blocks_inline_script_termination(self) -> None:
        baseline = render_account_dashboard_html(
            refresh_sec=5,
            account_id="acc01",
            strategy_note="TP 9%",
        )
        html = render_account_dashboard_html(
            refresh_sec=5,
            account_id="</script><script>alert(1)</script>",
            strategy_note="</script><script>alert(2)</script>",
        )

        # 4 script tags: JSON page-config + ops.js + dashboard_render.js + dashboard.js (zero inline executable scripts)
        self.assertEqual(baseline.count("</script>"), 4)
        self.assertEqual(html.count("</script>"), baseline.count("</script>"))
        self.assertNotIn("<script>alert", html)
        self.assertIn("\\u003c/script\\u003e", html)

    def test_render_account_dashboard_html_prevents_placeholder_collision(self) -> None:
        html = render_account_dashboard_html(
            refresh_sec=5,
            account_id="__PORTFOLIO_STOP_PCT__",
            strategy_note="note __PORTFOLIO_STOP_HOUR__",
            portfolio_loss_cut_pct=4.5,
            portfolio_loss_cut_hour=9,
        )
        self.assertIn('"accountId": "__PORTFOLIO_STOP_PCT__"', html)
        self.assertIn('"strategyNote": "note __PORTFOLIO_STOP_HOUR__"', html)
        self.assertIn('"portfolioStopPct": 4.5', html)
        self.assertIn('"portfolioStopHour": 9', html)

    def test_overview_popover_and_parse_summary_pairs_regression(self) -> None:
        html = render_accounts_overview_html(refresh_sec=5, portfolio_loss_cut_enabled=True)
        overview_css = (Path(__file__).resolve().parents[1] / "app_static/overview.css").read_text(encoding="utf-8")
        overview_js = (Path(__file__).resolve().parents[1] / "app_static/overview.js").read_text(encoding="utf-8")
        self.assertNotIn('popover="auto"', html)
        self.assertNotIn('popovertarget=', html)
        self.assertNotIn('popover="auto"', overview_js)
        self.assertIn(".metric-value.spark-down", overview_css)
        self.assertNotIn('style="grid-template-columns:', html)
        # Popover close restores focus instead of calling .blur()
        self.assertNotIn(".blur()", overview_js)
        self.assertIn("focusTarget.focus()", overview_js)

    def test_phase2_primer_quiet_ops_shared_assets_and_nav(self) -> None:
        from web.template_loader import static_asset_version

        ops_css_v = static_asset_version("ops.css")
        ops_js_v = static_asset_version("ops.js")
        overview_css_v = static_asset_version("overview.css")
        overview_render_js_v = static_asset_version("overview_render.js")
        overview_js_v = static_asset_version("overview.js")
        dashboard_css_v = static_asset_version("dashboard.css")
        dashboard_render_js_v = static_asset_version("dashboard_render.js")
        dashboard_js_v = static_asset_version("dashboard.js")
        favicon_v = static_asset_version("favicon.svg")

        nav = [{"id": "acc01", "mode": "full"}, {"id": "readonly01", "mode": "readonly"}]
        overview_html = render_accounts_overview_html(refresh_sec=5, nav_accounts=nav)
        overview_css = (Path(__file__).resolve().parents[1] / "app_static/overview.css").read_text(encoding="utf-8")
        dashboard_css = (Path(__file__).resolve().parents[1] / "app_static/dashboard.css").read_text(encoding="utf-8")
        self.assertIn(f'href="static/ops.css?v={ops_css_v}"', overview_html)
        self.assertIn(f'href="static/overview.css?v={overview_css_v}"', overview_html)
        self.assertIn(f'src="static/ops.js?v={ops_js_v}"', overview_html)
        self.assertIn(f'src="static/overview_render.js?v={overview_render_js_v}"', overview_html)
        self.assertIn(f'src="static/overview.js?v={overview_js_v}"', overview_html)
        self.assertIn(f'href="static/favicon.svg?v={favicon_v}"', overview_html)
        self.assertIn('id="overview-refresh-btn"', overview_html)
        self.assertIn('id="overview-anomaly-btn"', overview_html)
        self.assertIn('class="ops-topbar"', overview_html)
        self.assertIn('"id": "readonly01"', overview_html)
        self.assertNotIn("!important", overview_css)
        self.assertNotIn("<style>", overview_html)

        detail_html = render_account_dashboard_html(
            refresh_sec=5,
            account_id="acc01",
            account_mode="full",
            nav_accounts=nav,
        )
        self.assertIn(f'href="../../static/ops.css?v={ops_css_v}"', detail_html)
        self.assertIn(f'href="../../static/dashboard.css?v={dashboard_css_v}"', detail_html)
        self.assertIn(f'src="../../static/ops.js?v={ops_js_v}"', detail_html)
        self.assertIn(f'src="../../static/dashboard_render.js?v={dashboard_render_js_v}"', detail_html)
        self.assertIn(f'src="../../static/dashboard.js?v={dashboard_js_v}"', detail_html)
        self.assertIn(f'href="../../static/favicon.svg?v={favicon_v}"', detail_html)
        self.assertIn('id="detailRefreshBtn"', detail_html)
        self.assertIn('id="chartSparseHint"', detail_html)
        self.assertIn('class="ops-topbar"', detail_html)
        self.assertIn('"id": "readonly01"', detail_html)
        self.assertNotIn("!important", dashboard_css)
        self.assertNotIn("<style>", detail_html)

    def test_render_overview_uses_readable_task_layout(self) -> None:
        html = render_accounts_overview_html(
            refresh_sec=5,
            portfolio_loss_cut_enabled=True,
            portfolio_loss_cut_pct=3.5,
        )
        overview_render_js = (Path(__file__).resolve().parents[1] / "app_static/overview_render.js").read_text(encoding="utf-8")
        overview_js = (Path(__file__).resolve().parents[1] / "app_static/overview.js").read_text(encoding="utf-8")
        overview_bundle = overview_render_js + "\n" + overview_js
        overview_css = (Path(__file__).resolve().parents[1] / "app_static/overview.css").read_text(encoding="utf-8")
        self.assertIn('class="command-bar"', html)
        self.assertIn("组合止损 -3.5% 已启用", html)
        self.assertIn('id="fleet-incident-banner"', html)
        self.assertIn('id="entry-progress-toggle"', html)
        self.assertIn('id="entry-progress-board"', html)
        self.assertIn('id="entry-progress-updated"', html)
        self.assertIn("今日开单进度", html)
        self.assertIn('id="task-board"', html)
        self.assertIn('id="task-updated-at"', html)
        self.assertIn('id="task-filter-all"', html)
        self.assertIn('id="task-filter-anomaly"', html)
        self.assertIn('id="task-filter-symbols"', html)
        self.assertIn('href="accounts/comparison/"', html)
        self.assertIn('class="managed-grid"', overview_bundle)
        self.assertIn('class="readonly-strip"', overview_bundle)
        self.assertIn("平仓订单数", overview_bundle)
        self.assertIn('class="strategy-popover"', overview_bundle)
        self.assertIn('class="strategy-trigger"', overview_bundle)
        self.assertIn("策略配置", overview_bundle)
        self.assertIn("closeStrategyPopovers", overview_bundle)
        self.assertIn('event.key !== "Escape"', overview_bundle)
        self.assertIn("近30日净盈亏", overview_bundle)
        self.assertIn("net_realized_pnl", overview_bundle)
        self.assertIn("盈亏比", overview_bundle)
        self.assertIn("renderEntryProgress", overview_bundle)
        self.assertIn("buildCommonEntryTimeline", overview_bundle)
        self.assertIn("与共同榜单一致", overview_bundle)
        self.assertIn("renderTaskBoard", overview_bundle)
        self.assertIn("formatTaskResultLines", overview_bundle)
        self.assertIn(".task-table", overview_css)
        self.assertIn(".task-row", overview_css)
        self.assertIn(".task-filter-chip", overview_css)
        self.assertIn("组合止盈监控", overview_bundle)
        self.assertIn('var summaryFastApi = summaryApi + "/fast";', overview_js)
        self.assertIn('var summaryDetailsApi = summaryApi + "/details";', overview_js)
        self.assertIn("mergePortfolioStopState(aid, r.portfolio_loss_cut || null)", overview_js)
        self.assertIn("ops.evaluatePortfolioStopState(", overview_js)

    def test_render_overview_throttles_refresh_and_uses_lightweight_curve_points(self) -> None:
        html = render_accounts_overview_html(refresh_sec=5)
        overview_js = (Path(__file__).resolve().parents[1] / "app_static/overview.js").read_text(encoding="utf-8")
        self.assertIn('"refreshSec": 15', html)
        self.assertIn("setInterval(function () { fetchSummary(); }, refreshSec * 1000)", overview_js)
        self.assertIn("/api/accounts/curves", overview_js)
        self.assertIn("/curve?window_hours=24&curve_points=160&curve_type=balance", overview_js)
        self.assertIn('event.key === "ArrowLeft"', overview_js)

    def test_task_status_reads_from_task_executions_table(self) -> None:
        self.store.record_task_execution(
            task_name="daily_loss_cut",
            task_cycle="2026-09-25",
            status="SUCCESS",
            summary="total=10 closed=0 errors=0",
            time_local="2026-09-25 11:55:00",
            account_id="acc01",
        )
        self.store.record_task_execution(
            task_name="noon_protection",
            task_cycle="2026-09-25",
            status="SUCCESS",
            summary="total=10 updated=2 skipped=8 errors=0",
            time_local="2026-09-25 12:00:00",
            account_id="acc01",
        )
        self.store.record_task_execution(
            task_name="manage",
            status="SUCCESS",
            summary="total=3 tp=1 sl=0 timeout=0 updated=0 errors=0",
            time_local="2026-09-25 12:01:00",
            account_id="acc01",
        )
        self.store.record_task_execution(
            task_name="equity_recovery_take_profit",
            status="SUCCESS",
            summary="equity=1050.00/1040.00 profit=5.00% adjusted=2 closed=2 errors=0",
            time_local="2026-09-25 12:02:00",
            account_id="acc01",
        )

        provider = DashboardDataProvider(
            db_path=self.db_path,
            log_file=self.log_file,
            timezone_name="UTC",
            entry_hour=7,
            entry_minute=40,
            overview_account_ids=["acc01"],
        )

        with provider._connect_ctx() as conn:
            statuses = provider._latest_task_statuses_for_accounts(["acc01"], conn=conn)

        acc01_tasks = statuses["acc01"]
        self.assertEqual(acc01_tasks["daily_loss_cut"]["status"], "SUCCESS")
        self.assertEqual(acc01_tasks["daily_loss_cut"]["summary"], "total=10 closed=0 errors=0")
        self.assertEqual(acc01_tasks["noon_protection"]["status"], "SUCCESS")
        self.assertEqual(acc01_tasks["noon_protection"]["summary"], "total=10 updated=2 skipped=8 errors=0")
        self.assertEqual(acc01_tasks["manage"]["status"], "SUCCESS")
        self.assertEqual(acc01_tasks["manage"]["summary"], "total=3 tp=1 sl=0 timeout=0 updated=0 errors=0")
        self.assertEqual(acc01_tasks["equity_recovery_take_profit"]["status"], "SUCCESS")
        self.assertIn("equity=1050.00", acc01_tasks["equity_recovery_take_profit"]["summary"])

    def test_readonly_account_snapshot_populates_trade_stats(self) -> None:
        class CachedFetcher:
            def get_cached_stats(self, *, account_id: str, lookback_days: int) -> SimpleNamespace:
                return SimpleNamespace(
                    total_realized_pnl=12.5,
                    total_trades=4,
                    win_count=3,
                    loss_count=1,
                    win_rate_pct=75.0,
                    gross_profit=15.0,
                    gross_loss=2.5,
                    profit_factor=6.0,
                    avg_win=5.0,
                    avg_loss=2.5,
                    last_updated_utc="2026-08-15T00:00:00+00:00",
                    net_realized_pnl=11.0,
                    commission_usdt=-1.0,
                    funding_fee_usdt=-0.5,
                )

        provider = DashboardDataProvider(
            db_path=self.db_path,
            log_file=self.log_file,
            timezone_name="UTC",
            entry_hour=7,
            entry_minute=40,
            overview_account_ids=["readonly01"],
            account_modes={"readonly01": "readonly"},
            trade_stats_fetchers={"readonly01": CachedFetcher()},
        )
        snap = provider.snapshot(
            log_lines=0,
            account_id="readonly01",
            include_details=False,
            include_log=False,
            include_curves=False,
            include_trade_stats=True,
        )
        self.assertIn("trade_stats", snap)
        self.assertEqual(snap["trade_stats"]["total_trades"], 4)
        self.assertAlmostEqual(float(snap["trade_stats"]["net_realized_pnl"]), 11.0)

    def test_balance_curve_includes_net_cashflow_and_strategy_only_does_not_alias_balance_stats(self) -> None:
        now = datetime.now(timezone.utc).replace(microsecond=0)
        t1 = (now - timedelta(hours=2)).isoformat()
        t_cf = (now - timedelta(hours=1)).isoformat()
        t2 = now.isoformat()
        self.store.scoped("acc01").add_wallet_snapshot(t1, 1000.0, source="API")
        self.store.scoped("acc01").add_wallet_snapshot(t2, 1200.0, source="API")
        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """
                INSERT INTO cashflow_events (account_id, unique_key, tran_id, event_time_utc, asset, amount, income_type, created_at_utc)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                ("acc01", "cf-1", "t-1", t_cf, "USDT", 150.0, "TRANSFER", t_cf),
            )
            conn.commit()

        provider = DashboardDataProvider(
            db_path=self.db_path,
            log_file=self.log_file,
            timezone_name="UTC",
            entry_hour=7,
            entry_minute=40,
        )
        bal_snap = provider.snapshot(
            log_lines=0,
            window_hours=24,
            account_id="acc01",
            include_details=False,
            include_log=False,
            include_curves=True,
            include_strategy_curve=False,
            include_balance_curve=True,
        )
        self.assertAlmostEqual(float(bal_snap["drawdown_stats_balance"]["net_cashflow_usdt"]), 150.0)
        self.assertIsNone(bal_snap["drawdown_stats_strategy"])

        strat_snap = provider.snapshot(
            log_lines=0,
            window_hours=24,
            account_id="acc01",
            include_details=False,
            include_log=False,
            include_curves=True,
            include_strategy_curve=True,
            include_balance_curve=False,
        )
        self.assertIsNone(strat_snap["drawdown_stats_balance"])


if __name__ == "__main__":
    unittest.main()
