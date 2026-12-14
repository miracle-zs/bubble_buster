import unittest
from concurrent.futures import Future
from datetime import datetime, timedelta, timezone
from threading import Event, Thread
from unittest.mock import MagicMock
import time
from unittest.mock import patch
from zoneinfo import ZoneInfo

from core.runtime_service import ServiceRuntimeConfig, StrategyRuntimeService
from infra.binance_user_stream import BinanceUserStreamState


class CoordinatorStub:
    def __init__(self, strategy=None, manager=None, account_id="default"):
        self.strategy = strategy
        self.manager = manager
        self.account_id = account_id
        self.calls = 0

    def step(self, action=None, **kwargs):
        self.calls += 1
        if action == "entry":
            if self.strategy and hasattr(self.strategy, "run_entry"):
                import inspect
                try:
                    sig = inspect.signature(self.strategy.run_entry)
                    kwargs_call = {}
                    if "trade_day_utc" in sig.parameters or any(p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()):
                        if kwargs.get("trade_day_utc"):
                            kwargs_call["trade_day_utc"] = kwargs.get("trade_day_utc")
                    if "shared_top_gainers" in sig.parameters or any(p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()):
                        if kwargs.get("shared_top_gainers") is not None:
                            kwargs_call["shared_top_gainers"] = kwargs.get("shared_top_gainers")
                    return self.strategy.run_entry(**kwargs_call)
                except (TypeError, ValueError):
                    return self.strategy.run_entry()
            return {"status": "SUCCESS"}
        elif action == "manage":
            res = {}
            if self.manager and hasattr(self.manager, "run_once"):
                res = self.manager.run_once() or {}
            return res if res else {"total": 0}
        elif action == "loss_cut":
            if self.manager and hasattr(self.manager, "run_daily_loss_cut"):
                return self.manager.run_daily_loss_cut()
            return {"total": 0, "closed_loss_cut": 0, "errors": 0}
        elif action == "noon_protection":
            if self.manager and hasattr(self.manager, "run_noon_protection_stop"):
                if kwargs.get("symbols"):
                    return self.manager.run_noon_protection_stop(
                        day_start_utc=kwargs.get("day_start_utc"),
                        noon_time_utc=kwargs.get("noon_time_utc"),
                        symbols=kwargs["symbols"],
                    )
                return self.manager.run_noon_protection_stop(
                    day_start_utc=kwargs.get("day_start_utc"),
                    noon_time_utc=kwargs.get("noon_time_utc"),
                )
            return {"status": "SUCCESS"}
        elif action == "morning_protection":
            if self.manager and hasattr(self.manager, "run_morning_protection_stop"):
                return self.manager.run_morning_protection_stop(
                    check_time_utc=kwargs.get("check_time_utc"),
                    min_hold_hours=kwargs.get("min_hold_hours", 4.0),
                )
            return {"status": "SUCCESS"}
        elif action == "hourly_take_profit":
            if self.manager and hasattr(self.manager, "run_hourly_exchange_take_profit"):
                return self.manager.run_hourly_exchange_take_profit(
                    now_local=kwargs.get("now_local"),
                    drop_pct=float(kwargs.get("config", {}).get("hourly_exchange_take_profit_drop_pct", 0.03)),
                )
            return {"status": "SUCCESS"}
        elif action == "orphan_cleanup":
            if self.manager and hasattr(self.manager, "cleanup_orphan_exit_orders_once_per_day"):
                return self.manager.cleanup_orphan_exit_orders_once_per_day()
            return {"canceled": 0, "details": [], "day_key": "2026-02-13"}
        return {"status": "SUCCESS"}


class _AccountRuntimesDict(dict):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        for k, v in list(self.items()):
            self[k] = v

    def __setitem__(self, key, value):
        if isinstance(value, dict) and ("coordinator" not in value or value["coordinator"] is None):
            value = dict(value)
            value["coordinator"] = CoordinatorStub(
                strategy=value.get("strategy"),
                manager=value.get("manager"),
                account_id=key,
            )
        super().__setitem__(key, value)


_orig_runtime_init = StrategyRuntimeService.__init__


def _test_runtime_init(self, *args, **kwargs):
    _orig_runtime_init(self, *args, **kwargs)
    runtimes = _AccountRuntimesDict()
    for aid, actx in list(self._account_runtimes.items()):
        runtimes[aid] = actx
    self._account_runtimes = runtimes


def _get_account_runtimes(self):
    return getattr(self, "_account_runtimes", {})


def _set_account_runtimes(self, val):
    self._account_runtimes = _AccountRuntimesDict(val or {})


StrategyRuntimeService.__init__ = _test_runtime_init
StrategyRuntimeService.account_runtimes = property(_get_account_runtimes, _set_account_runtimes)


def _wait_until(predicate, timeout: float = 1.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return predicate()


class RuntimeServiceTest(unittest.TestCase):
    def test_previous_stop_keeps_0740_entry_schedule_after_restart(self):
        from types import SimpleNamespace
        for _restart in range(2):
            service, strategy, _, _ = self._create_service(
                timezone_name="Asia/Shanghai", entry_misfire_grace_min=20,
            )
            service.account_runtimes["default"]["portfolio_loss_cut_enabled"] = True
            strategy.store = SimpleNamespace(get_risk_cycle_target_set=lambda kind, key: {
                "targets": {"cycle_date": "2026-10-10", "triggered": True},
            } if key == "2026-10-10" else None)
            tz = ZoneInfo("Asia/Shanghai")
            self.assertFalse(service._should_run_entry("default", datetime(2026, 10, 11, 7, 39, 59, tzinfo=tz)))
            self.assertTrue(service._should_run_entry("default", datetime(2026, 10, 11, 7, 40, tzinfo=tz)))
            self.assertTrue(service._should_run_entry("default", datetime(2026, 10, 11, 7, 59, 59, tzinfo=tz)))
            self.assertFalse(service._should_run_entry("default", datetime(2026, 10, 11, 8, 0, 1, tzinfo=tz)))

    def test_no_previous_stop_retains_original_entry_window(self):
        from types import SimpleNamespace
        service, strategy, _, _ = self._create_service(timezone_name="Asia/Shanghai", entry_misfire_grace_min=20)
        service.account_runtimes["default"]["portfolio_loss_cut_enabled"] = True
        strategy.store = SimpleNamespace(get_risk_cycle_target_set=lambda kind, key: {
            "targets": {"cycle_date": key, "triggered": False},
        })
        tz = ZoneInfo("Asia/Shanghai")
        self.assertTrue(service._should_run_entry("default", datetime(2026, 10, 11, 7, 40, tzinfo=tz)))
        self.assertFalse(service._should_run_entry("default", datetime(2026, 10, 11, 8, 0, 1, tzinfo=tz)))

    def _create_service(self, **overrides):
        cfg = ServiceRuntimeConfig(
            timezone_name=overrides.get("timezone_name", "UTC"),
            entry_hour=overrides.get("entry_hour", 7),
            entry_minute=overrides.get("entry_minute", 40),
            entry_misfire_grace_min=overrides.get("entry_misfire_grace_min", 120),
            entry_catchup_enabled=overrides.get("entry_catchup_enabled", True),
            daily_loss_cut_enabled=overrides.get("daily_loss_cut_enabled", True),
            daily_loss_cut_hour=overrides.get("daily_loss_cut_hour", 11),
            daily_loss_cut_minute=overrides.get("daily_loss_cut_minute", 55),
            manager_interval_sec=overrides.get("manager_interval_sec", 60),
            manager_max_catch_up_runs=overrides.get("manager_max_catch_up_runs", 3),
            loop_sleep_sec=overrides.get("loop_sleep_sec", 1.0),
            run_manage_on_startup=overrides.get("run_manage_on_startup", False),
            account_task_timeout_sec=overrides.get("account_task_timeout_sec", 30.0),
            orphan_exit_order_cleanup_enabled=overrides.get("orphan_exit_order_cleanup_enabled", True),
            orphan_exit_order_cleanup_hour=overrides.get("orphan_exit_order_cleanup_hour", 3),
            orphan_exit_order_cleanup_minute=overrides.get("orphan_exit_order_cleanup_minute", 30),
            readonly_wallet_snapshot_interval_sec=overrides.get("readonly_wallet_snapshot_interval_sec", 60.0),
        )

        class StrategyStub:
            def __init__(self):
                self.calls = 0
                self.equity_recovery_calls = 0

            def run_entry(self):
                self.calls += 1
                return {"status": "SUCCESS"}

            def run_equity_recovery_take_profit(self):
                self.equity_recovery_calls += 1
                return {"status": "SKIPPED", "reason": "THRESHOLD_NOT_REACHED"}

        class ManagerStub:
            def __init__(self):
                self.calls = 0
                self.daily_loss_calls = 0
                self.orphan_cleanup_calls = 0

            def run_once(self):
                self.calls += 1
                return {"total": 0}

            def run_daily_loss_cut(self):
                self.daily_loss_calls += 1
                return {"total": 0, "closed_loss_cut": 0, "errors": 0}

            def cleanup_orphan_exit_orders_once_per_day(self):
                self.orphan_cleanup_calls += 1
                return {"canceled": 0, "details": [], "day_key": "2026-02-13"}

        class WalletSamplerStub:
            def __init__(self):
                self.calls = 0

            def run_once(self):
                self.calls += 1
                return {"snapshot_id": self.calls}

        strategy = StrategyStub()
        manager = ManagerStub()
        sampler = WalletSamplerStub() if overrides.get("with_sampler", False) else None
        service = StrategyRuntimeService(
            strategy=strategy,
            manager=manager,
            cfg=cfg,
            balance_sampler=sampler,
            now_monotonic=overrides.get("start_monotonic", 0.0),
        )
        return service, strategy, manager, sampler

    def test_entry_runs_once_within_grace(self):
        service, strategy, _, _ = self._create_service(
            entry_hour=7,
            entry_minute=40,
            entry_misfire_grace_min=120,
        )

        now_local = datetime(2026, 2, 13, 8, 0, tzinfo=ZoneInfo("UTC"))
        service.run_cycle(now_local=now_local, now_monotonic=100.0)
        service.run_cycle(now_local=now_local, now_monotonic=120.0)

        self.assertEqual(strategy.calls, 1)

    def test_readonly_wallet_snapshot_is_throttled(self):
        service, _, _, sampler = self._create_service(
            with_sampler=True,
            readonly_wallet_snapshot_interval_sec=60.0,
        )
        assert sampler is not None
        service.account_runtimes = {
            "readonly01": {
                "mode": "readonly",
                "balance_sampler": sampler,
            }
        }

        now_local = datetime(2026, 2, 13, 0, 0, tzinfo=ZoneInfo("UTC"))
        for mono in [0.0, 1.0, 2.0, 30.0, 59.0]:
            service.run_cycle(now_local=now_local, now_monotonic=mono)
            for future in service._readonly_snapshot_futures_by_account.values():
                future.result(timeout=1)
        self.assertEqual(sampler.calls, 1)

        service.run_cycle(now_local=now_local, now_monotonic=60.0)
        service._readonly_snapshot_futures_by_account["readonly01"].result(timeout=1)
        self.assertEqual(sampler.calls, 2)

    def test_manage_recovers_preclose_structure_before_position_management(self):
        service, _, _, _ = self._create_service()
        call_order = []

        class StrategyStub:
            def recover_preclose_structure_protections(self):
                call_order.append("recover_structure")
                return {"total": 1, "replaced": 1, "errors": 0}

        class ManagerStub:
            def run_once(self):
                call_order.append("manage")
                return {"total": 1}

        service.account_runtimes = {
            "default": {
                "mode": "full",
                "strategy": StrategyStub(),
                "manager": ManagerStub(),
                "balance_sampler": None,
            }
        }

        result = service._run_manage_for_account("default")

        self.assertEqual(call_order, ["recover_structure", "manage"])
        self.assertEqual(result["preclose_structure_recovery"]["replaced"], 1)

    def test_entry_skips_when_missed_beyond_grace(self):
        service, strategy, _, _ = self._create_service(
            entry_hour=7,
            entry_minute=40,
            entry_misfire_grace_min=30,
        )

        now_local = datetime(2026, 2, 13, 12, 0, tzinfo=ZoneInfo("UTC"))
        service.run_cycle(now_local=now_local, now_monotonic=100.0)
        self.assertEqual(strategy.calls, 0)

        # Same day should stay skipped.
        service.run_cycle(now_local=now_local, now_monotonic=160.0)
        self.assertEqual(strategy.calls, 0)

    def test_entry_skips_when_catchup_disabled(self):
        service, strategy, _, _ = self._create_service(
            entry_hour=7,
            entry_minute=40,
            entry_misfire_grace_min=120,
            entry_catchup_enabled=False,
        )

        missed_local = datetime(2026, 2, 13, 7, 45, tzinfo=ZoneInfo("UTC"))
        service.run_cycle(now_local=missed_local, now_monotonic=100.0)
        self.assertEqual(strategy.calls, 0)

        # Same day should remain skipped even if called again.
        service.run_cycle(now_local=missed_local, now_monotonic=110.0)
        self.assertEqual(strategy.calls, 0)

    def test_entry_waits_for_user_stream_ready_without_completing_the_day(self):
        service, strategy, _, _ = self._create_service(
            entry_hour=7,
            entry_minute=40,
            entry_misfire_grace_min=120,
        )

        class UserStreamStub:
            def __init__(self):
                self.ready = False

            def entry_allowed(self):
                return self.ready

        user_stream = UserStreamStub()
        service.account_runtimes["default"]["user_stream"] = user_stream
        service._get_entry_ranking = MagicMock(return_value=None)
        due = datetime(2026, 2, 13, 8, 0, tzinfo=ZoneInfo("UTC"))

        service.run_cycle(now_local=due, now_monotonic=100.0)
        self.assertEqual(strategy.calls, 0)
        self.assertNotIn("default", service._last_entry_local_date_by_account)

        user_stream.ready = True
        service.run_cycle(now_local=due, now_monotonic=101.0)
        self.assertTrue(
            _wait_until(
                lambda: (service._collect_entry_futures(due) or not service._entry_futures),
            )
        )
        self.assertEqual(strategy.calls, 1)
        self.assertEqual(service._last_entry_local_date_by_account["default"], due.date())
        self.assertFalse(
            service._is_entry_result_complete(
                {"status": "RETRY", "reason": "USER_STREAM_STATE_UNCERTAIN"}
            )
        )
        self.assertFalse(
            service._is_entry_result_complete(
                {"status": "SKIPPED", "reason": "USER_STREAM_STATE_UNCERTAIN"}
            )
        )

    def test_native_entry_completed_is_terminal_and_not_resubmitted(self):
        service, _, _, _ = self._create_service(entry_hour=7, entry_minute=40)
        coordinator = MagicMock()
        coordinator.step.return_value = {"status": "COMPLETED", "opened": 0, "errors": 0}
        coordinator.check_entry_plan_wakeups.return_value = None
        service.account_runtimes["default"]["coordinator"] = coordinator
        service._get_entry_ranking = MagicMock(return_value=[])
        due = datetime(2026, 2, 13, 7, 40, tzinfo=ZoneInfo("UTC"))
        service.run_cycle(now_local=due, now_monotonic=100.0)
        self.assertTrue(_wait_until(lambda: (service._collect_entry_futures(due) or not service._entry_futures)))
        self.assertEqual(service._last_entry_local_date_by_account.get("default"), due.date())
        service.run_cycle(now_local=due, now_monotonic=101.0)
        self.assertFalse(service._entry_futures)
        entries = [c for c in coordinator.step.call_args_list if c.kwargs.get("action") == "entry"]
        self.assertEqual(len(entries), 1)
        coordinator.recover_unknown_attempts.assert_not_called()

    def test_single_account_real_coordinator_entry_completes_once(self):
        from tests.test_account_coordinator import TestAccountCoordinator

        fixture = TestAccountCoordinator()
        fixture.setUp()
        self.addCleanup(fixture.tearDown)
        service, _, _, _ = self._create_service(entry_hour=7, entry_minute=40)
        service.account_runtimes["default"]["coordinator"] = fixture.coordinator
        fixture.client.create_order.return_value = {
            "orderId": 101, "status": "FILLED", "executedQty": "2.0", "avgPrice": "50.0",
        }
        due = datetime(2026, 2, 13, 7, 40, tzinfo=ZoneInfo("UTC"))
        with patch("infra.binance_top10_monitor.build_top_gainers", return_value=[
            {"symbol": "SOLUSDT", "current_price": 50.0},
        ]) as ranker:
            service.run_cycle(now_local=due, now_monotonic=100.0)
            self.assertTrue(_wait_until(lambda: (service._collect_entry_futures(due) or not service._entry_futures)))
            self.assertEqual(service._last_entry_local_date_by_account.get("default"), due.date())
            service.run_cycle(now_local=due, now_monotonic=101.0)
        ranker.assert_called_once()
        fixture.client.create_order.assert_called_once()
        self.assertIsNotNone(fixture.store.get_active_position_episode("SOLUSDT"))

    def test_entry_worker_exception_gets_backoff(self):
        service, _, _, _ = self._create_service(entry_hour=7, entry_minute=40)
        coordinator = MagicMock()
        coordinator.step.side_effect = RuntimeError("worker failed")
        service.account_runtimes["default"]["coordinator"] = coordinator
        service._get_entry_ranking = MagicMock(return_value=[])
        due = datetime(2026, 2, 13, 7, 40, tzinfo=ZoneInfo("UTC"))
        service.run_cycle(now_local=due)
        self.assertTrue(_wait_until(lambda: (service._collect_entry_futures(due) or not service._entry_futures)))
        self.assertTrue(service._entry_retry_blocked("default", due.date()))

    def test_real_coordinator_manage_restores_portfolio_policy_parameters(self):
        from tests.test_account_coordinator import TestAccountCoordinator
        fixture = TestAccountCoordinator()
        fixture.setUp()
        self.addCleanup(fixture.tearDown)
        service, strategy, _, _ = self._create_service()
        manager = MagicMock()
        manager.run_once.return_value = {"total": 2, "errors": 0}
        manager.run_portfolio_take_profit.return_value = {"status": "MONITORING"}
        manager.run_portfolio_loss_cut.return_value = {"status": "MONITORING"}
        fixture.coordinator.manager = manager
        sampler = MagicMock()
        sampler.run_once.return_value = {"wallet_balance": 290, "equity": 300}
        service.account_runtimes["default"].update({
            "coordinator": fixture.coordinator, "manager": manager, "balance_sampler": sampler,
            "portfolio_take_profit_enabled": True, "portfolio_take_profit_pct": 9,
            "portfolio_take_profit_hour": 8, "portfolio_take_profit_minute": 30,
            "portfolio_take_profit_reduce_ratio": 0.5, "portfolio_take_profit_giveback_pct": 15,
            "portfolio_loss_cut_enabled": True, "portfolio_loss_cut_pct": 3.5,
            "portfolio_loss_cut_hour": 11, "portfolio_loss_cut_minute": 55,
        })
        now = datetime(2026, 10, 8, 12, tzinfo=ZoneInfo("UTC"))
        service._run_manage_for_account("default", now)
        manager.run_once.assert_called_once_with()
        manager.run_portfolio_take_profit.assert_called_once_with(
            current_equity_usdt=300.0, now_local=now, profit_pct=9.0,
            reset_hour=8, reset_minute=30, reduce_ratio=0.5, giveback_pct=15.0,
        )
        manager.run_portfolio_loss_cut.assert_called_once_with(
            current_equity_usdt=300.0, now_local=now, loss_pct=3.5, reset_hour=11, reset_minute=55,
        )
        self.assertEqual(strategy.equity_recovery_calls, 0)
        fixture.client.create_order.assert_not_called()

    def test_ranking_failure_and_other_incomplete_results_have_backoff(self):
        service, _, _, _ = self._create_service()
        today = datetime(2026, 2, 13).date()
        for result in ({"status": "RETRY", "reason": "RANKING_UNAVAILABLE", "retry_after_sec": 30},
                       {"status": "FAILED", "errors": 1}):
            with self.subTest(result=result), patch("core.runtime_service.time.monotonic", return_value=100):
                service._schedule_entry_retry("default", today, result)
                self.assertTrue(service._entry_retry_blocked("default", today, now_monotonic=101))
                self.assertFalse(service._entry_retry_blocked("default", today, now_monotonic=161))

    def test_candle_wait_keeps_original_polling_cadence(self):
        service, _, _, _ = self._create_service()
        today = datetime(2026, 2, 13).date()
        result = {"status": "WAITING", "opened": 1}
        self.assertFalse(service._is_entry_result_complete(result))
        service._schedule_entry_retry("default", today, result)
        self.assertFalse(service._entry_retry_blocked("default", today))

    def test_manage_completion_does_not_consume_next_interval(self):
        service, _, _, _ = self._create_service(run_manage_on_startup=True, manager_interval_sec=60)
        service._record_task_execution = MagicMock()
        first, second = Future(), Future()
        with patch.object(service._manage_executor, "submit", side_effect=[first, second]) as submit:
            with patch("core.runtime_service.wait", side_effect=lambda tasks, timeout: (set(), tasks)):
                service._run_manage_if_due(0)
                service._run_manage_if_due(1)
                service._record_task_execution.assert_not_called()
                first.set_result({"summary": {"total": 1}})
                with self.assertLogs("core.runtime_service", level="INFO") as logs:
                    service._run_manage_if_due(2)
                self.assertIn("service manage summary: {'default': {'summary': {'total': 1}}}", logs.output[0])
                service._record_task_execution.assert_called_once_with(
                    account_id="default", task_name="manage", payload=first.result(),
                )
                self.assertEqual(service.cycle_no, 1)
                service._run_manage_if_due(60)
                self.assertEqual(submit.call_count, 2)
                service._run_manage_if_due(120)
                self.assertEqual(submit.call_count, 2)
                second.set_result({"summary": {"total": 2}})
                service._run_manage_if_due(121)
                self.assertEqual(service._record_task_execution.call_count, 2)

    def test_completed_manage_at_deadline_is_recorded_before_new_tick(self):
        service, _, _, _ = self._create_service(manager_interval_sec=60)
        service._record_task_execution = MagicMock()
        previous = Future()
        previous.set_result({"summary": {"total": 3}})
        service._manage_futures_by_account["default"] = previous
        current = Future()
        current.set_result({"summary": {"total": 4}})
        with patch.object(service._manage_executor, "submit", return_value=current) as submit:
            service._run_manage_if_due(60)
            submit.assert_called_once()
        self.assertEqual(service._record_task_execution.call_count, 2)
        self.assertEqual(service._record_task_execution.call_args_list[0].kwargs["payload"], previous.result())

    def test_background_manage_failure_counts_once_without_advancing_cooldown(self):
        service, _, manager, _ = self._create_service(manager_interval_sec=60)
        service._record_task_execution = MagicMock()
        state = service.account_states["default"]
        state.failures = service.cfg.account_failure_threshold - 1
        failed = Future()
        failed.set_exception(RuntimeError("offline"))
        service._manage_futures_by_account["default"] = failed
        service._run_manage_if_due(1)
        service._run_manage_if_due(2)
        service._record_task_execution.assert_called_once_with(
            account_id="default", task_name="manage", payload={"account_id": "default", "error": "offline"},
        )
        self.assertEqual(state.failures, service.cfg.account_failure_threshold)
        self.assertEqual(service.cycle_no, 0)
        service._run_manage_if_due(60)
        self.assertEqual(manager.calls, 0)

    def test_snapshot_sampler_internal_type_error_is_not_retried_without_snapshot(self):
        sampler = MagicMock(side_effect=TypeError("invalid sample"))
        snapshot = object()
        with self.assertRaisesRegex(TypeError, "invalid sample"):
            StrategyRuntimeService._call_with_optional_account_snapshot(sampler, snapshot)
        sampler.assert_called_once_with(account_snapshot=snapshot)

    def test_manage_interval_and_catch_up_limit(self):
        service, _, manager, _ = self._create_service(
            run_manage_on_startup=True,
            manager_interval_sec=60,
            manager_max_catch_up_runs=2,
            entry_hour=23,
            entry_minute=59,
        )

        now_local = datetime(2026, 2, 13, 1, 0, tzinfo=ZoneInfo("UTC"))

        # First run triggers startup manage.
        service.run_cycle(now_local=now_local, now_monotonic=10.0)
        self.assertEqual(manager.calls, 1)
        self.assertEqual(manager.orphan_cleanup_calls, 0)

        # Not due yet.
        service.run_cycle(now_local=now_local, now_monotonic=30.0)
        self.assertEqual(manager.calls, 1)

        # Due once.
        service.run_cycle(now_local=now_local, now_monotonic=70.0)
        self.assertEqual(manager.calls, 2)

        # Far behind: catch-up is capped at 2 runs in one cycle.
        service.run_cycle(now_local=now_local, now_monotonic=400.0)
        self.assertEqual(manager.calls, 4)
        self.assertEqual(manager.orphan_cleanup_calls, 0)

    def test_orphan_exit_order_cleanup_runs_once_at_fixed_time(self):
        service, _, manager, _ = self._create_service(
            run_manage_on_startup=True,
            manager_interval_sec=60,
            orphan_exit_order_cleanup_enabled=True,
            orphan_exit_order_cleanup_hour=3,
            orphan_exit_order_cleanup_minute=30,
            entry_hour=23,
            entry_minute=59,
        )

        before = datetime(2026, 2, 13, 3, 29, tzinfo=ZoneInfo("UTC"))
        due = datetime(2026, 2, 13, 3, 30, tzinfo=ZoneInfo("UTC"))
        next_day = datetime(2026, 2, 14, 3, 30, tzinfo=ZoneInfo("UTC"))

        service.run_cycle(now_local=before, now_monotonic=10.0)
        self.assertEqual(manager.orphan_cleanup_calls, 0)

        service.run_cycle(now_local=due, now_monotonic=70.0)
        self.assertEqual(manager.orphan_cleanup_calls, 1)

        service.run_cycle(now_local=due, now_monotonic=130.0)
        self.assertEqual(manager.orphan_cleanup_calls, 1)

        service.run_cycle(now_local=next_day, now_monotonic=190.0)
        self.assertEqual(manager.orphan_cleanup_calls, 2)

    def test_orphan_exit_order_cleanup_catches_up_after_service_restart(self):
        service, _, manager, _ = self._create_service(
            run_manage_on_startup=False,
            manager_interval_sec=3600,
            orphan_exit_order_cleanup_enabled=True,
            orphan_exit_order_cleanup_hour=3,
            orphan_exit_order_cleanup_minute=30,
            entry_hour=23,
            entry_minute=59,
        )

        missed = datetime(2026, 2, 13, 9, 0, tzinfo=ZoneInfo("UTC"))
        next_day_due = datetime(2026, 2, 14, 3, 30, tzinfo=ZoneInfo("UTC"))

        service.run_cycle(now_local=missed, now_monotonic=10.0)
        self.assertEqual(manager.orphan_cleanup_calls, 1)

        service.run_cycle(now_local=missed, now_monotonic=70.0)
        self.assertEqual(manager.orphan_cleanup_calls, 1)

        service.run_cycle(now_local=next_day_due, now_monotonic=130.0)
        self.assertEqual(manager.orphan_cleanup_calls, 2)

    def test_orphan_exit_order_cleanup_retries_same_day_after_cancel_failure(self):
        service, _, manager, _ = self._create_service(
            run_manage_on_startup=False,
            manager_interval_sec=3600,
            orphan_exit_order_cleanup_enabled=True,
            orphan_exit_order_cleanup_hour=3,
            orphan_exit_order_cleanup_minute=30,
            entry_hour=23,
            entry_minute=59,
        )
        manager.cleanup_orphan_exit_orders_once_per_day = MagicMock(
            side_effect=[
                {"canceled": 0, "failed": 1, "details": []},
                {"canceled": 1, "failed": 0, "details": ["BASUSDT"]},
            ]
        )
        due = datetime(2026, 2, 13, 3, 30, tzinfo=ZoneInfo("UTC"))

        service.run_cycle(now_local=due, now_monotonic=10.0)
        service.run_cycle(now_local=due, now_monotonic=20.0)
        service.run_cycle(now_local=due, now_monotonic=30.0)

        self.assertEqual(manager.cleanup_orphan_exit_orders_once_per_day.call_count, 2)

    def test_readonly_stream_connects_but_waits_for_both_trading_modes_to_verify(self):
        service, _, _, _ = self._create_service(loop_sleep_sec=0.2)
        live, protection = MagicMock(), MagicMock()
        live_ready, protection_ready = Event(), Event()
        live.is_certain.side_effect = live_ready.is_set
        protection.is_certain.side_effect = protection_ready.is_set
        readonly = BinanceUserStreamState(
            account_id="viewer", client=MagicMock(base_url="https://example.test"),
            store=MagicMock(), snapshot_provider=MagicMock(),
        )
        service.account_runtimes = {
            "viewer": {"mode": "readonly", "user_stream": readonly},
            "trader": {"mode": "full", "user_stream": live},
            "protection": {"mode": "loss_cut_only", "user_stream": protection},
        }
        connected, scheduled, verified, stop = Event(), Event(), Event(), Event()
        with patch.object(readonly, "_stream_loop", side_effect=connected.set), patch.object(
            readonly, "verify_rest", side_effect=lambda **kwargs: verified.set()
        ) as verify, patch.object(service, "run_cycle", side_effect=scheduled.set):
            worker = Thread(target=service.run_forever, args=(stop,), daemon=True)
            worker.start()
            try:
                self.assertTrue(connected.wait(2))
                self.assertTrue(scheduled.wait(2))
                self.assertTrue(_wait_until(lambda: live.is_certain.called or verified.is_set()))
                self.assertFalse(verified.is_set())
                live_ready.set()
                self.assertTrue(_wait_until(lambda: protection.is_certain.called))
                self.assertFalse(verified.is_set())
                protection_ready.set()
                self.assertTrue(verified.wait(2))
                verify.assert_called_once_with(full_order_scan=True, force_account_snapshot=False)
            finally:
                stop.set()
                worker.join(2)
            self.assertFalse(worker.is_alive())

    def test_run_forever_can_stop_via_event(self):
        service, _, manager, _ = self._create_service(
            run_manage_on_startup=True,
            manager_interval_sec=1,
            loop_sleep_sec=0.2,
            entry_hour=23,
            entry_minute=59,
        )
        stop_event = Event()

        th = Thread(target=service.run_forever, kwargs={"stop_event": stop_event}, daemon=True)
        th.start()
        stop_event.set()
        th.join(timeout=2)

        self.assertFalse(th.is_alive())
        self.assertGreaterEqual(manager.calls, 0)

    def test_wallet_sampler_runs_with_manage_cycle(self):
        service, _, manager, sampler = self._create_service(
            run_manage_on_startup=True,
            manager_interval_sec=60,
            manager_max_catch_up_runs=2,
            with_sampler=True,
            entry_hour=23,
            entry_minute=59,
        )
        self.assertIsNotNone(sampler)
        now_local = datetime(2026, 2, 13, 1, 0, tzinfo=ZoneInfo("UTC"))

        service.run_cycle(now_local=now_local, now_monotonic=10.0)
        service.run_cycle(now_local=now_local, now_monotonic=70.0)
        service.run_cycle(now_local=now_local, now_monotonic=400.0)

        self.assertEqual(manager.calls, 4)
        self.assertEqual(sampler.calls, 4)  # type: ignore[union-attr]

    def test_equity_recovery_hook_runs_with_manage_cycle(self):
        service, strategy, manager, _ = self._create_service(
            run_manage_on_startup=True,
            manager_interval_sec=60,
            manager_max_catch_up_runs=2,
            entry_hour=23,
            entry_minute=59,
        )
        now_local = datetime(2026, 2, 13, 1, 0, tzinfo=ZoneInfo("UTC"))

        service.run_cycle(now_local=now_local, now_monotonic=10.0)
        service.run_cycle(now_local=now_local, now_monotonic=70.0)
        service.run_cycle(now_local=now_local, now_monotonic=400.0)

        self.assertEqual(manager.calls, 4)
        self.assertEqual(strategy.equity_recovery_calls, 4)

    def test_daily_loss_cut_runs_once_per_day_after_schedule(self):
        service, _, manager, _ = self._create_service(
            run_manage_on_startup=False,
            manager_interval_sec=3600,
            daily_loss_cut_enabled=True,
            daily_loss_cut_hour=11,
            daily_loss_cut_minute=55,
            entry_hour=23,
            entry_minute=59,
        )

        before = datetime(2026, 2, 13, 11, 54, tzinfo=ZoneInfo("UTC"))
        due = datetime(2026, 2, 13, 11, 55, tzinfo=ZoneInfo("UTC"))
        service.run_cycle(now_local=before, now_monotonic=1.0)
        self.assertEqual(manager.daily_loss_calls, 0)
        service.run_cycle(now_local=due, now_monotonic=2.0)
        self.assertEqual(manager.daily_loss_calls, 1)
        service.run_cycle(now_local=due, now_monotonic=3.0)
        self.assertEqual(manager.daily_loss_calls, 1)

    def test_daily_loss_cut_skips_if_strict_window_missed(self):
        service, _, manager, _ = self._create_service(
            run_manage_on_startup=False,
            manager_interval_sec=3600,
            daily_loss_cut_enabled=True,
            daily_loss_cut_hour=11,
            daily_loss_cut_minute=55,
            entry_hour=23,
            entry_minute=59,
        )

        missed = datetime(2026, 2, 13, 22, 25, tzinfo=ZoneInfo("UTC"))
        service.run_cycle(now_local=missed, now_monotonic=1.0)
        self.assertEqual(manager.daily_loss_calls, 0)

        # Same day remains skipped.
        service.run_cycle(now_local=missed, now_monotonic=2.0)
        self.assertEqual(manager.daily_loss_calls, 0)

    def test_daily_loss_cut_retries_after_failure_before_grace_expires(self):
        service, _, manager, _ = self._create_service(
            run_manage_on_startup=False,
            manager_interval_sec=3600,
            daily_loss_cut_enabled=True,
            daily_loss_cut_hour=11,
            daily_loss_cut_minute=55,
            entry_hour=23,
            entry_minute=59,
        )
        manager.run_daily_loss_cut = MagicMock(
            side_effect=[
                {"total": 1, "closed_loss_cut": 0, "errors": 1},
                {"total": 1, "closed_loss_cut": 1, "errors": 0},
            ]
        )
        first = datetime(2026, 2, 13, 11, 55, tzinfo=ZoneInfo("UTC"))
        second = first + timedelta(minutes=1)

        service.run_cycle(now_local=first, now_monotonic=1.0)
        service.run_cycle(now_local=second, now_monotonic=2.0)

        self.assertEqual(manager.run_daily_loss_cut.call_count, 2)
        self.assertEqual(service._last_loss_cut_local_date, first.date())

    def test_daily_loss_cut_skips_accounts_with_daily_loss_cut_disabled(self):
        class StrategyStub:
            def run_entry(self):
                return {"status": "SKIPPED"}

        class ManagerStub:
            def __init__(self):
                self.calls = 0

            def run_once(self):
                return {"total": 0}

            def run_daily_loss_cut(self):
                self.calls += 1
                return {"total": 0, "closed_loss_cut": 0, "errors": 0}

        m_enabled = ManagerStub()
        m_disabled = ManagerStub()
        strategy = StrategyStub()
        cfg = ServiceRuntimeConfig(
            timezone_name="UTC",
            entry_hour=23,
            entry_minute=59,
            entry_misfire_grace_min=120,
            entry_catchup_enabled=True,
            daily_loss_cut_enabled=True,
            daily_loss_cut_hour=11,
            daily_loss_cut_minute=55,
            manager_interval_sec=3600,
            manager_max_catch_up_runs=1,
            loop_sleep_sec=1.0,
            run_manage_on_startup=False,
        )
        service = StrategyRuntimeService(
            strategy=strategy,
            manager=m_enabled,
            cfg=cfg,
            now_monotonic=0.0,
            account_runtimes={
                "acc01": {
                    "mode": "full",
                    "strategy": strategy,
                    "manager": m_enabled,
                    "balance_sampler": None,
                    "daily_loss_cut_enabled": True,
                },
                "acc55": {
                    "mode": "loss_cut_only",
                    "strategy": strategy,
                    "manager": m_disabled,
                    "balance_sampler": None,
                    "daily_loss_cut_enabled": False,
                },
            },
            max_account_workers=2,
        )
        due = datetime(2026, 2, 13, 11, 55, tzinfo=ZoneInfo("UTC"))
        service.run_cycle(now_local=due, now_monotonic=2.0)
        self.assertEqual(m_enabled.calls, 1)
        self.assertEqual(m_disabled.calls, 0)

    def test_entry_runs_only_accounts_due_at_current_time(self):
        class StrategyStub:
            def __init__(self, name: str) -> None:
                self.name = name
                self.entry_calls = 0

            def run_entry(self, shared_top_gainers=None):
                self.entry_calls += 1
                return {"status": "SUCCESS", "shared": shared_top_gainers}

        class ManagerStub:
            def run_once(self):
                return {"total": 0}

            def run_daily_loss_cut(self):
                return {"total": 0, "closed_loss_cut": 0, "errors": 0}

        acc01 = StrategyStub("acc01")
        acc02 = StrategyStub("acc02")
        manager = ManagerStub()
        cfg = ServiceRuntimeConfig(
            timezone_name="UTC",
            entry_hour=7,
            entry_minute=40,
            entry_misfire_grace_min=120,
            entry_catchup_enabled=True,
            daily_loss_cut_enabled=False,
            daily_loss_cut_hour=23,
            daily_loss_cut_minute=59,
            manager_interval_sec=3600,
            manager_max_catch_up_runs=1,
            loop_sleep_sec=1.0,
            run_manage_on_startup=False,
            max_account_workers=2,
        )
        service = StrategyRuntimeService(
            strategy=acc01,
            manager=manager,
            cfg=cfg,
            now_monotonic=0.0,
            account_runtimes={
                "acc01": {
                    "mode": "full",
                    "strategy": acc01,
                    "manager": manager,
                    "balance_sampler": None,
                    "entry_hour": 7,
                    "entry_minute": 40,
                },
                "acc02": {
                    "mode": "full",
                    "strategy": acc02,
                    "manager": manager,
                    "balance_sampler": None,
                    "entry_hour": 7,
                    "entry_minute": 45,
                },
            },
            max_account_workers=2,
        )

        service.run_cycle(
            now_local=datetime(2026, 2, 13, 7, 40, tzinfo=ZoneInfo("UTC")),
            now_monotonic=10.0,
        )
        self.assertEqual(acc01.entry_calls, 1)
        self.assertEqual(acc02.entry_calls, 0)

        service.run_cycle(
            now_local=datetime(2026, 2, 13, 7, 45, tzinfo=ZoneInfo("UTC")),
            now_monotonic=20.0,
        )
        self.assertTrue(_wait_until(lambda: acc02.entry_calls == 1))
        self.assertEqual(acc01.entry_calls, 1)
        self.assertEqual(acc02.entry_calls, 1)

    def test_entry_reuses_cached_ranking_for_staggered_accounts(self):
        class StrategyStub:
            def __init__(self, name: str) -> None:
                self.name = name
                self.shared_payloads = []

            def run_entry(self, shared_top_gainers=None):
                self.shared_payloads.append(shared_top_gainers)
                return {"status": "SUCCESS"}

        class ManagerStub:
            def run_once(self):
                return {"total": 0}

            def run_daily_loss_cut(self):
                return {"total": 0, "closed_loss_cut": 0, "errors": 0}

        ranking = [{"symbol": "AAAUSDT", "pctChange": "10.0"}]
        build_calls = []
        acc01 = StrategyStub("acc01")
        acc03 = StrategyStub("acc03")
        acc02 = StrategyStub("acc02")
        manager = ManagerStub()
        cfg = ServiceRuntimeConfig(
            timezone_name="UTC",
            entry_hour=7,
            entry_minute=40,
            entry_misfire_grace_min=120,
            entry_catchup_enabled=True,
            daily_loss_cut_enabled=False,
            daily_loss_cut_hour=23,
            daily_loss_cut_minute=59,
            manager_interval_sec=3600,
            manager_max_catch_up_runs=1,
            loop_sleep_sec=1.0,
            run_manage_on_startup=False,
            max_account_workers=3,
        )
        service = StrategyRuntimeService(
            strategy=acc01,
            manager=manager,
            cfg=cfg,
            now_monotonic=0.0,
            account_runtimes={
                "acc01": {
                    "mode": "full",
                    "strategy": acc01,
                    "manager": manager,
                    "balance_sampler": None,
                    "entry_hour": 7,
                    "entry_minute": 40,
                },
                "acc03": {
                    "mode": "full",
                    "strategy": acc03,
                    "manager": manager,
                    "balance_sampler": None,
                    "entry_hour": 7,
                    "entry_minute": 40,
                },
                "acc02": {
                    "mode": "full",
                    "strategy": acc02,
                    "manager": manager,
                    "balance_sampler": None,
                    "entry_hour": 7,
                    "entry_minute": 45,
                },
            },
            max_account_workers=3,
        )

        def fake_build(account_ids):
            build_calls.append(tuple(sorted(account_ids)))
            return ranking

        service._build_shared_top_gainers = fake_build  # type: ignore[method-assign]

        service.run_cycle(
            now_local=datetime(2026, 2, 13, 7, 40, tzinfo=ZoneInfo("UTC")),
            now_monotonic=10.0,
        )
        service.run_cycle(
            now_local=datetime(2026, 2, 13, 7, 45, tzinfo=ZoneInfo("UTC")),
            now_monotonic=20.0,
        )

        self.assertTrue(_wait_until(lambda: len(acc01.shared_payloads) == 1 and len(acc03.shared_payloads) == 1 and len(acc02.shared_payloads) == 1))
        self.assertEqual(build_calls, [("acc01", "acc03")])
        self.assertIs(acc01.shared_payloads[0], ranking)
        self.assertIs(acc03.shared_payloads[0], ranking)
        self.assertIs(acc02.shared_payloads[0], ranking)

    def test_entry_failure_remains_due_within_grace_window(self):
        class StrategyStub:
            def __init__(self, results):
                self.results = list(results)
                self.entry_calls = 0

            def run_entry(self, shared_top_gainers=None):
                self.entry_calls += 1
                result = self.results.pop(0)
                if isinstance(result, Exception):
                    raise result
                return result

        class ManagerStub:
            def run_once(self):
                return {"total": 0}

            def run_daily_loss_cut(self):
                return {"total": 0, "closed_loss_cut": 0, "errors": 0}

        acc01 = StrategyStub([{"status": "SUCCESS"}])
        acc03 = StrategyStub([RuntimeError("database is locked"), {"status": "SUCCESS"}])
        manager = ManagerStub()
        cfg = ServiceRuntimeConfig(
            timezone_name="UTC",
            entry_hour=7,
            entry_minute=40,
            entry_misfire_grace_min=20,
            entry_catchup_enabled=True,
            daily_loss_cut_enabled=False,
            daily_loss_cut_hour=23,
            daily_loss_cut_minute=59,
            manager_interval_sec=3600,
            manager_max_catch_up_runs=1,
            loop_sleep_sec=1.0,
            run_manage_on_startup=False,
            max_account_workers=2,
        )
        service = StrategyRuntimeService(
            strategy=acc01,
            manager=manager,
            cfg=cfg,
            now_monotonic=0.0,
            account_runtimes={
                "acc01": {
                    "mode": "full",
                    "strategy": acc01,
                    "manager": manager,
                    "balance_sampler": None,
                },
                "acc03": {
                    "mode": "full",
                    "strategy": acc03,
                    "manager": manager,
                    "balance_sampler": None,
                },
            },
            max_account_workers=2,
        )
        service._build_shared_top_gainers = lambda _account_ids: None  # type: ignore[method-assign]

        service.run_cycle(
            now_local=datetime(2026, 2, 13, 7, 40, tzinfo=ZoneInfo("UTC")),
            now_monotonic=10.0,
        )
        self.assertTrue(_wait_until(lambda: acc03.entry_calls == 1))
        due = datetime(2026, 2, 13, 7, 40, tzinfo=ZoneInfo("UTC"))
        self.assertTrue(_wait_until(lambda: (service._collect_entry_futures(due) or not service._entry_futures)))
        retry_at = service._entry_retry_not_before_by_account["acc03"]
        service.run_cycle(now_local=due, now_monotonic=retry_at - 1.0)
        self.assertEqual(acc03.entry_calls, 1)
        service.run_cycle(
            now_local=datetime(2026, 2, 13, 7, 41, tzinfo=ZoneInfo("UTC")),
            now_monotonic=retry_at + 1.0,
        )
        self.assertTrue(_wait_until(lambda: acc03.entry_calls == 2))

        self.assertEqual(acc01.entry_calls, 1)
        self.assertEqual(acc03.entry_calls, 2)

    def test_entry_success_and_skip_are_marked_done_for_the_day(self):
        class StrategyStub:
            def __init__(self, status: str):
                self.status = status
                self.entry_calls = 0

            def run_entry(self, shared_top_gainers=None):
                self.entry_calls += 1
                return {"status": self.status}

        class ManagerStub:
            def run_once(self):
                return {"total": 0}

            def run_daily_loss_cut(self):
                return {"total": 0, "closed_loss_cut": 0, "errors": 0}

        acc01 = StrategyStub("SUCCESS")
        acc02 = StrategyStub("SKIPPED")
        manager = ManagerStub()
        cfg = ServiceRuntimeConfig(
            timezone_name="UTC",
            entry_hour=7,
            entry_minute=40,
            entry_misfire_grace_min=20,
            entry_catchup_enabled=True,
            daily_loss_cut_enabled=False,
            daily_loss_cut_hour=23,
            daily_loss_cut_minute=59,
            manager_interval_sec=3600,
            manager_max_catch_up_runs=1,
            loop_sleep_sec=1.0,
            run_manage_on_startup=False,
            max_account_workers=2,
        )
        service = StrategyRuntimeService(
            strategy=acc01,
            manager=manager,
            cfg=cfg,
            now_monotonic=0.0,
            account_runtimes={
                "acc01": {
                    "mode": "full",
                    "strategy": acc01,
                    "manager": manager,
                    "balance_sampler": None,
                },
                "acc02": {
                    "mode": "full",
                    "strategy": acc02,
                    "manager": manager,
                    "balance_sampler": None,
                },
            },
            max_account_workers=2,
        )
        service._build_shared_top_gainers = lambda _account_ids: None  # type: ignore[method-assign]

        now_local = datetime(2026, 2, 13, 7, 40, tzinfo=ZoneInfo("UTC"))
        service.run_cycle(now_local=now_local, now_monotonic=10.0)
        service.run_cycle(now_local=now_local, now_monotonic=70.0)
        self.assertTrue(_wait_until(lambda: acc02.entry_calls == 1))

        self.assertEqual(acc01.entry_calls, 1)
        self.assertEqual(acc02.entry_calls, 1)


if __name__ == "__main__":
    unittest.main()


def test_parse_accounts_with_modes_and_overrides() -> None:
    from core.account_config import parse_account_settings

    cfg_text = """
[accounts]
enabled = acc01,55
mode.acc01 = full
mode.55 = loss_cut_only
[binance]
api_key = k
api_secret = s
[account.55.binance]
api_key = k55
api_secret = s55
"""
    settings = parse_account_settings(cfg_text)
    assert settings["acc01"].mode == "full"
    assert settings["55"].mode == "loss_cut_only"
    assert settings["55"].binance["api_key"] == "k55"


def test_service_dispatches_manage_concurrently_per_account() -> None:
    class ManagerStub:
        def __init__(self) -> None:
            self.calls = 0

        def run_once(self):
            self.calls += 1
            return {"total": 1}

    class StrategyStub:
        def run_entry(self):
            return {"status": "SKIPPED"}

    m1 = ManagerStub()
    m2 = ManagerStub()
    s1 = StrategyStub()
    s2 = StrategyStub()

    cfg = ServiceRuntimeConfig(
        timezone_name="UTC",
        entry_hour=23,
        entry_minute=59,
        entry_misfire_grace_min=120,
        entry_catchup_enabled=True,
        daily_loss_cut_enabled=False,
        daily_loss_cut_hour=11,
        daily_loss_cut_minute=55,
        manager_interval_sec=60,
        manager_max_catch_up_runs=1,
        loop_sleep_sec=1.0,
        run_manage_on_startup=True,
    )

    service = StrategyRuntimeService(
        strategy=s1,
        manager=m1,
        cfg=cfg,
        now_monotonic=0.0,
        account_runtimes={
            "acc01": {"strategy": s1, "manager": m1, "balance_sampler": None},
            "acc02": {"strategy": s2, "manager": m2, "balance_sampler": None},
        },
        max_account_workers=2,
    )

    now_local = datetime(2026, 2, 13, 1, 0, tzinfo=ZoneInfo("UTC"))
    service.run_cycle(now_local=now_local, now_monotonic=10.0)

    assert m1.calls == 1
    assert m2.calls == 1


def test_account_breaker_trips_after_consecutive_failures() -> None:
    class FlakyManager:
        def __init__(self, should_fail: bool) -> None:
            self.should_fail = should_fail
            self.calls = 0

        def run_once(self):
            self.calls += 1
            if self.should_fail:
                raise RuntimeError("boom")
            return {"total": 1}

    class StrategyStub:
        def run_entry(self):
            return {"status": "SKIPPED"}

    bad = FlakyManager(True)
    good = FlakyManager(False)
    cfg = ServiceRuntimeConfig(
        timezone_name="UTC",
        entry_hour=23,
        entry_minute=59,
        entry_misfire_grace_min=120,
        entry_catchup_enabled=True,
        daily_loss_cut_enabled=False,
        daily_loss_cut_hour=11,
        daily_loss_cut_minute=55,
        manager_interval_sec=1,
        manager_max_catch_up_runs=1,
        loop_sleep_sec=0.1,
        run_manage_on_startup=True,
        account_failure_threshold=2,
        account_cooldown_cycles=2,
        account_task_timeout_sec=1.0,
    )
    service = StrategyRuntimeService(
        strategy=StrategyStub(),
        manager=bad,
        cfg=cfg,
        now_monotonic=0.0,
        account_runtimes={
            "acc-bad": {"strategy": StrategyStub(), "manager": bad, "balance_sampler": None},
            "acc-good": {"strategy": StrategyStub(), "manager": good, "balance_sampler": None},
        },
        max_account_workers=2,
    )
    now_local = datetime(2026, 2, 13, 1, 0, tzinfo=ZoneInfo("UTC"))

    service.run_cycle(now_local=now_local, now_monotonic=0.0)
    service.run_cycle(now_local=now_local, now_monotonic=1.0)
    # Breaker tripped here for acc-bad; next two cycles should skip it.
    service.run_cycle(now_local=now_local, now_monotonic=2.0)
    service.run_cycle(now_local=now_local, now_monotonic=3.0)

    assert bad.calls == 2
    assert good.calls == 4


def test_entry_dispatches_to_full_accounts_only() -> None:
    class StrategyStub:
        def __init__(self) -> None:
            self.entry_calls = 0

        def run_entry(self):
            self.entry_calls += 1
            return {"status": "SUCCESS"}

    class ManagerStub:
        def run_once(self):
            return {"total": 0}

        def run_daily_loss_cut(self):
            return {"total": 0, "closed_loss_cut": 0, "errors": 0}

    s1 = StrategyStub()
    s2 = StrategyStub()
    s3 = StrategyStub()
    m = ManagerStub()

    cfg = ServiceRuntimeConfig(
        timezone_name="UTC",
        entry_hour=11,
        entry_minute=0,
        entry_misfire_grace_min=120,
        entry_catchup_enabled=True,
        daily_loss_cut_enabled=False,
        daily_loss_cut_hour=23,
        daily_loss_cut_minute=59,
        manager_interval_sec=3600,
        manager_max_catch_up_runs=1,
        loop_sleep_sec=1.0,
        run_manage_on_startup=False,
    )
    service = StrategyRuntimeService(
        strategy=s1,
        manager=m,
        cfg=cfg,
        now_monotonic=0.0,
        account_runtimes={
            "acc01": {"mode": "full", "strategy": s1, "manager": m, "balance_sampler": None},
            "acc02": {"mode": "full", "strategy": s2, "manager": m, "balance_sampler": None},
            "acc03": {"mode": "loss_cut_only", "strategy": s3, "manager": m, "balance_sampler": None},
        },
        max_account_workers=2,
    )
    now_local = datetime(2026, 2, 13, 11, 0, tzinfo=ZoneInfo("UTC"))
    service.run_cycle(now_local=now_local, now_monotonic=10.0)
    assert _wait_until(lambda: s2.entry_calls == 1)
    assert s1.entry_calls == 1
    assert s2.entry_calls == 1
    assert s3.entry_calls == 0


def test_daily_loss_cut_runs_for_full_and_loss_cut_only() -> None:
    class StrategyStub:
        def run_entry(self):
            return {"status": "SKIPPED"}

    class ManagerStub:
        def __init__(self) -> None:
            self.daily_calls = 0

        def run_once(self):
            return {"total": 0}

        def run_daily_loss_cut(self):
            self.daily_calls += 1
            return {"total": 0, "closed_loss_cut": 0, "errors": 0}

    m1 = ManagerStub()
    m2 = ManagerStub()
    s = StrategyStub()

    cfg = ServiceRuntimeConfig(
        timezone_name="UTC",
        entry_hour=23,
        entry_minute=59,
        entry_misfire_grace_min=120,
        entry_catchup_enabled=True,
        daily_loss_cut_enabled=True,
        daily_loss_cut_hour=11,
        daily_loss_cut_minute=55,
        manager_interval_sec=3600,
        manager_max_catch_up_runs=1,
        loop_sleep_sec=1.0,
        run_manage_on_startup=False,
    )
    service = StrategyRuntimeService(
        strategy=s,
        manager=m1,
        cfg=cfg,
        now_monotonic=0.0,
        account_runtimes={
            "acc01": {"mode": "full", "strategy": s, "manager": m1, "balance_sampler": None},
            "acc55": {"mode": "loss_cut_only", "strategy": s, "manager": m2, "balance_sampler": None},
        },
        max_account_workers=2,
    )
    now_local = datetime(2026, 2, 13, 11, 55, tzinfo=ZoneInfo("UTC"))
    service.run_cycle(now_local=now_local, now_monotonic=10.0)
    assert m1.daily_calls == 1
    assert m2.daily_calls == 1


def test_manage_timeout_returns_without_blocking_and_collects_completion_later() -> None:
    class SlowManager:
        def run_once(self):
            time.sleep(0.2)
            return {"total": 1}

    class FastManager:
        def run_once(self):
            return {"total": 1}

    class StrategyStub:
        def run_entry(self):
            return {"status": "SKIPPED"}

    cfg = ServiceRuntimeConfig(
        timezone_name="UTC",
        entry_hour=23,
        entry_minute=59,
        entry_misfire_grace_min=120,
        entry_catchup_enabled=True,
        daily_loss_cut_enabled=False,
        daily_loss_cut_hour=11,
        daily_loss_cut_minute=55,
        manager_interval_sec=1,
        manager_max_catch_up_runs=1,
        loop_sleep_sec=1.0,
        run_manage_on_startup=True,
        account_task_timeout_sec=0.05,
    )
    service = StrategyRuntimeService(
        strategy=StrategyStub(),
        manager=FastManager(),
        cfg=cfg,
        now_monotonic=0.0,
        account_runtimes={
            "slow": {"mode": "full", "strategy": StrategyStub(), "manager": SlowManager(), "balance_sampler": None},
            "fast": {"mode": "full", "strategy": StrategyStub(), "manager": FastManager(), "balance_sampler": None},
        },
        max_account_workers=2,
    )
    now_local = datetime(2026, 2, 13, 1, 0, tzinfo=ZoneInfo("UTC"))
    service.run_cycle(now_local=now_local, now_monotonic=0.0)
    summary = service.run_manage_tick()
    assert "error" not in summary["slow"]
    assert summary["slow"].get("slow") is True
    assert summary["slow"].get("running") is True

    time.sleep(0.25)
    completed = service.run_manage_tick()
    assert completed["slow"]["summary"]["total"] == 1


def test_scheduled_task_timeout_does_not_submit_duplicate_for_same_account() -> None:
    started = Event()
    release = Event()
    calls = 0

    def blocking_call():
        nonlocal calls
        calls += 1
        started.set()
        release.wait(timeout=5)
        return {"total": 1, "errors": 0}

    service, _, _, _ = RuntimeServiceTest()._create_service(account_task_timeout_sec=0.05)

    first = service._run_account_task_calls({"acc01": blocking_call}, "morning-protection")
    assert started.wait(timeout=1)
    second = service._run_account_task_calls({"acc01": blocking_call}, "morning-protection")

    assert first["acc01"]["running"] is True
    assert second["acc01"]["running"] is True
    assert calls == 1

    release.set()
    assert _wait_until(
        lambda: service._scheduled_futures_by_task_account[("morning-protection", "acc01")].done()
    )
    completed = service._run_account_task_calls({"acc01": blocking_call}, "morning-protection")
    assert completed["acc01"]["total"] == 1
    assert calls == 1


def test_completed_scheduled_task_from_previous_day_does_not_swallow_current_day() -> None:
    started = Event()
    release = Event()
    calls = 0

    def blocking_first_then_fast_call():
        nonlocal calls
        calls += 1
        if calls == 1:
            started.set()
            release.wait(timeout=5)
        return {"run": calls, "errors": 0}

    service, _, _, _ = RuntimeServiceTest()._create_service(account_task_timeout_sec=0.05)
    previous_day = datetime(2026, 2, 13, tzinfo=ZoneInfo("UTC")).date()
    current_day = datetime(2026, 2, 14, tzinfo=ZoneInfo("UTC")).date()

    first = service._run_account_task_calls(
        {"acc01": blocking_first_then_fast_call},
        "daily-loss-cut",
        task_day=previous_day,
    )
    assert started.wait(timeout=1)
    assert first["acc01"]["running"] is True

    release.set()
    assert _wait_until(
        lambda: service._scheduled_futures_by_task_account[("daily-loss-cut", "acc01")].done()
    )
    current = service._run_account_task_calls(
        {"acc01": blocking_first_then_fast_call},
        "daily-loss-cut",
        task_day=current_day,
    )

    assert current["acc01"]["run"] == 2
    assert calls == 2


def test_entry_completion_uses_submitted_trade_day_across_midnight() -> None:
    class StrategyStub:
        def __init__(self):
            self.pending = True
            self.trade_days = []

        def has_pending_entry_wait(self):
            return self.pending

        def get_pending_entry_trade_day(self):
            return datetime(2026, 2, 13, tzinfo=ZoneInfo("UTC")).date()

        def run_entry(self, trade_day_utc=None):
            self.trade_days.append(trade_day_utc)
            self.pending = False
            return {"status": "SUCCESS"}

    class ManagerStub:
        def run_once(self):
            return {"total": 0}

        def run_daily_loss_cut(self):
            return {"total": 0, "errors": 0}

    strategy = StrategyStub()
    manager = ManagerStub()
    cfg = ServiceRuntimeConfig(
        timezone_name="UTC",
        entry_hour=7,
        entry_minute=40,
        entry_misfire_grace_min=120,
        entry_catchup_enabled=True,
        daily_loss_cut_enabled=False,
        daily_loss_cut_hour=23,
        daily_loss_cut_minute=59,
        manager_interval_sec=3600,
        manager_max_catch_up_runs=1,
        loop_sleep_sec=1.0,
        run_manage_on_startup=False,
    )
    service = StrategyRuntimeService(
        strategy=strategy,
        manager=manager,
        cfg=cfg,
        now_monotonic=0.0,
        account_runtimes={
            "acc01": {
                "mode": "full",
                "strategy": strategy,
                "manager": manager,
                "balance_sampler": None,
            }
        },
    )
    service._get_entry_ranking = MagicMock(return_value=None)
    next_day = datetime(2026, 2, 14, 7, 40, tzinfo=ZoneInfo("UTC"))
    previous_day = datetime(2026, 2, 13, tzinfo=ZoneInfo("UTC")).date()

    service.run_cycle(now_local=next_day, now_monotonic=1.0)
    assert _wait_until(lambda: (service._collect_entry_futures(next_day) or not service._entry_futures))
    assert strategy.trade_days == ["2026-02-13"]
    assert service._last_entry_local_date_by_account["acc01"] == previous_day

    service.run_cycle(now_local=next_day, now_monotonic=2.0)
    assert _wait_until(lambda: (service._collect_entry_futures(next_day) or not service._entry_futures))
    assert strategy.trade_days == ["2026-02-13", "2026-02-14"]


def test_entry_uses_shared_ranking_once_for_multi_accounts() -> None:
    class StoreStub:
        def __init__(self, symbols):
            self._symbols = symbols

        def list_open_symbols(self):
            return set(self._symbols)

    class ClientStub:
        def __init__(self):
            self.session = object()
            self.base_url = "https://fapi.binance.com"

    class StrategyStub:
        def __init__(self, open_symbols):
            self.top_n = 10
            self.entry_rank_fetch_multiplier = 3
            self.volume_threshold = 0.0
            self.ranker_max_workers = 24
            self.ranker_weight_limit_per_minute = 1000
            self.ranker_min_request_interval_ms = 20
            self.store = StoreStub(open_symbols)
            self.client = ClientStub()
            self.received = None

        def run_entry(self, shared_top_gainers=None):
            self.received = shared_top_gainers
            return {"status": "SUCCESS"}

    class ManagerStub:
        def run_once(self):
            return {"total": 0}

        def run_daily_loss_cut(self):
            return {"total": 0, "closed_loss_cut": 0, "errors": 0}

    s1 = StrategyStub({"A"})
    s2 = StrategyStub({"B", "C"})
    manager = ManagerStub()
    cfg = ServiceRuntimeConfig(
        timezone_name="UTC",
        entry_hour=11,
        entry_minute=0,
        entry_misfire_grace_min=120,
        entry_catchup_enabled=True,
        daily_loss_cut_enabled=False,
        daily_loss_cut_hour=23,
        daily_loss_cut_minute=59,
        manager_interval_sec=3600,
        manager_max_catch_up_runs=1,
        loop_sleep_sec=1.0,
        run_manage_on_startup=False,
    )
    service = StrategyRuntimeService(
        strategy=s1,
        manager=manager,
        cfg=cfg,
        now_monotonic=0.0,
        account_runtimes={
            "acc01": {"mode": "full", "strategy": s1, "manager": manager, "balance_sampler": None},
            "acc02": {"mode": "full", "strategy": s2, "manager": manager, "balance_sampler": None},
        },
        max_account_workers=2,
    )
    shared = [{"symbol": "AAAUSDT", "change": 1.23, "current_price": 2.0, "volume": 1000.0}]
    with patch.object(service, "_build_shared_top_gainers", return_value=shared) as mocked_ranker:
        service.run_cycle(now_local=datetime(2026, 2, 13, 11, 0, tzinfo=ZoneInfo("UTC")), now_monotonic=1.0)

    assert _wait_until(lambda: s2.received == shared)
    assert mocked_ranker.call_count == 1
    assert s1.received == shared
    assert s2.received == shared


def test_entry_runs_in_background_and_does_not_block_manage_cycle() -> None:
    started = Event()
    release = Event()

    class BlockingStrategy:
        def __init__(self):
            self.calls = 0

        def run_entry(self, shared_top_gainers=None):
            self.calls += 1
            started.set()
            release.wait(timeout=5)
            return {"status": "SUCCESS"}

    class ManagerStub:
        def __init__(self):
            self.calls = 0

        def run_once(self):
            self.calls += 1
            return {"total": 0}

        def run_daily_loss_cut(self):
            return {"total": 0, "closed_loss_cut": 0, "errors": 0}

    strategy = BlockingStrategy()
    manager = ManagerStub()
    cfg = ServiceRuntimeConfig(
        timezone_name="UTC",
        entry_hour=7,
        entry_minute=40,
        entry_misfire_grace_min=120,
        entry_catchup_enabled=True,
        daily_loss_cut_enabled=False,
        daily_loss_cut_hour=23,
        daily_loss_cut_minute=59,
        manager_interval_sec=1,
        manager_max_catch_up_runs=1,
        loop_sleep_sec=1.0,
        run_manage_on_startup=True,
        account_task_timeout_sec=0.1,
    )
    service = StrategyRuntimeService(
        strategy=strategy,
        manager=manager,
        cfg=cfg,
        now_monotonic=0.0,
        account_runtimes={
            "acc01": {"mode": "full", "strategy": strategy, "manager": manager, "balance_sampler": None},
        },
        max_account_workers=1,
    )
    service._get_entry_ranking = MagicMock(return_value=None)
    now_local = datetime(2026, 2, 13, 7, 40, tzinfo=ZoneInfo("UTC"))

    start = time.monotonic()
    service.run_cycle(now_local=now_local, now_monotonic=1.0)
    elapsed = time.monotonic() - start

    assert elapsed < 1.0
    assert started.wait(timeout=1)
    service.run_cycle(now_local=now_local, now_monotonic=2.0)
    assert manager.calls >= 1
    assert strategy.calls == 1

    release.set()


def test_noon_protection_runs_once_for_full_and_loss_cut_only_accounts() -> None:
    class StrategyStub:
        def run_entry(self):
            return {"status": "SKIPPED"}

    class ManagerStub:
        def __init__(self) -> None:
            self.noon_calls = 0
            self.last_day_start = None
            self.last_noon_time = None

        def run_once(self):
            return {"total": 0}

        def run_daily_loss_cut(self):
            return {"total": 0, "closed_loss_cut": 0, "errors": 0}

        def run_noon_protection_stop(self, day_start_utc, noon_time_utc):
            self.noon_calls += 1
            self.last_day_start = day_start_utc
            self.last_noon_time = noon_time_utc
            return {"total": 0, "updated_sl": 0, "errors": 0}

    full_manager = ManagerStub()
    loss_cut_only_manager = ManagerStub()
    cfg = ServiceRuntimeConfig(
        timezone_name="UTC",
        entry_hour=23,
        entry_minute=59,
        entry_misfire_grace_min=120,
        entry_catchup_enabled=True,
        daily_loss_cut_enabled=False,
        daily_loss_cut_hour=11,
        daily_loss_cut_minute=55,
        manager_interval_sec=3600,
        manager_max_catch_up_runs=1,
        loop_sleep_sec=1.0,
        run_manage_on_startup=False,
        noon_protection_enabled=True,
        noon_protection_hour=12,
        noon_protection_minute=0,
    )
    service = StrategyRuntimeService(
        strategy=StrategyStub(),
        manager=full_manager,
        cfg=cfg,
        now_monotonic=0.0,
        account_runtimes={
            "acc01": {"mode": "full", "strategy": StrategyStub(), "manager": full_manager, "balance_sampler": None},
            "acc55": {
                "mode": "loss_cut_only",
                "strategy": StrategyStub(),
                "manager": loss_cut_only_manager,
                "balance_sampler": None,
            },
        },
        max_account_workers=2,
    )

    service.run_cycle(now_local=datetime(2026, 2, 13, 11, 59, tzinfo=ZoneInfo("UTC")), now_monotonic=1.0)
    assert full_manager.noon_calls == 0
    assert loss_cut_only_manager.noon_calls == 0

    service.run_cycle(now_local=datetime(2026, 2, 13, 12, 0, tzinfo=ZoneInfo("UTC")), now_monotonic=2.0)
    assert full_manager.noon_calls == 1
    assert loss_cut_only_manager.noon_calls == 1
    assert full_manager.last_day_start == datetime(2026, 2, 13, 0, 0, tzinfo=ZoneInfo("UTC"))
    assert full_manager.last_noon_time == datetime(2026, 2, 13, 12, 0, tzinfo=ZoneInfo("UTC"))
    assert loss_cut_only_manager.last_day_start == datetime(2026, 2, 13, 0, 0, tzinfo=ZoneInfo("UTC"))
    assert loss_cut_only_manager.last_noon_time == datetime(2026, 2, 13, 12, 0, tzinfo=ZoneInfo("UTC"))

    service.run_cycle(now_local=datetime(2026, 2, 13, 16, 0, tzinfo=ZoneInfo("UTC")), now_monotonic=3.0)
    assert full_manager.noon_calls == 1
    assert loss_cut_only_manager.noon_calls == 1


def test_noon_protection_skips_restart_beyond_two_hour_grace() -> None:
    class StrategyStub:
        def run_entry(self):
            return {"status": "SKIPPED"}

    class ManagerStub:
        def __init__(self) -> None:
            self.noon_calls = 0

        def run_once(self):
            return {"total": 0}

        def run_daily_loss_cut(self):
            return {"total": 0, "closed_loss_cut": 0, "errors": 0}

        def run_noon_protection_stop(self, day_start_utc, noon_time_utc):
            self.noon_calls += 1
            return {"total": 0, "updated_sl": 0, "errors": 0}

    manager = ManagerStub()
    cfg = ServiceRuntimeConfig(
        timezone_name="UTC",
        entry_hour=23,
        entry_minute=59,
        entry_misfire_grace_min=120,
        entry_catchup_enabled=True,
        daily_loss_cut_enabled=False,
        daily_loss_cut_hour=11,
        daily_loss_cut_minute=55,
        manager_interval_sec=3600,
        manager_max_catch_up_runs=1,
        loop_sleep_sec=1.0,
        run_manage_on_startup=False,
        noon_protection_enabled=True,
        noon_protection_hour=12,
        noon_protection_minute=0,
    )
    service = StrategyRuntimeService(
        strategy=StrategyStub(),
        manager=manager,
        cfg=cfg,
        now_monotonic=0.0,
        account_runtimes={
            "acc01": {"mode": "full", "strategy": StrategyStub(), "manager": manager, "balance_sampler": None},
        },
        max_account_workers=1,
    )

    service._run_noon_protection_if_due(
        datetime(2026, 2, 13, 14, 1, tzinfo=ZoneInfo("UTC"))
    )
    assert manager.noon_calls == 0

    service._run_noon_protection_if_due(
        datetime(2026, 2, 13, 14, 30, tzinfo=ZoneInfo("UTC"))
    )
    assert manager.noon_calls == 0


def test_noon_protection_retries_only_failed_accounts_and_symbols() -> None:
    class StrategyStub:
        def run_entry(self):
            return {"status": "SKIPPED"}

    class ManagerStub:
        def __init__(self, fail_first: bool = False) -> None:
            self.fail_first = fail_first
            self.noon_calls = []

        def run_once(self):
            return {"total": 0}

        def run_noon_protection_stop(self, day_start_utc, noon_time_utc, symbols=None):
            self.noon_calls.append(symbols)
            if self.fail_first and len(self.noon_calls) == 1:
                return {
                    "total": 1,
                    "updated_sl": 0,
                    "errors": 1,
                    "failed_symbols": ["AKEUSDT"],
                }
            return {
                "total": 1,
                "updated_sl": 1,
                "errors": 0,
                "failed_symbols": [],
            }

    healthy = ManagerStub()
    flaky = ManagerStub(fail_first=True)
    cfg = ServiceRuntimeConfig(
        timezone_name="UTC",
        entry_hour=23,
        entry_minute=59,
        entry_misfire_grace_min=120,
        entry_catchup_enabled=True,
        daily_loss_cut_enabled=False,
        daily_loss_cut_hour=11,
        daily_loss_cut_minute=55,
        manager_interval_sec=3600,
        manager_max_catch_up_runs=1,
        loop_sleep_sec=1.0,
        run_manage_on_startup=False,
        noon_protection_enabled=True,
        noon_protection_hour=12,
        noon_protection_minute=0,
        noon_protection_retry_interval_sec=60.0,
        orphan_exit_order_cleanup_enabled=False,
    )
    service = StrategyRuntimeService(
        strategy=StrategyStub(),
        manager=healthy,
        cfg=cfg,
        now_monotonic=0.0,
        account_runtimes={
            "acc01": {"mode": "full", "strategy": StrategyStub(), "manager": healthy, "balance_sampler": None},
            "acc04": {"mode": "full", "strategy": StrategyStub(), "manager": flaky, "balance_sampler": None},
        },
        max_account_workers=2,
    )

    noon = datetime(2026, 2, 13, 12, 0, tzinfo=ZoneInfo("UTC"))
    service.run_cycle(now_local=noon, now_monotonic=1.0)
    assert len(healthy.noon_calls) == 1
    assert len(flaky.noon_calls) == 1
    assert flaky.noon_calls[0] is None

    service.run_cycle(now_local=noon + timedelta(seconds=30), now_monotonic=2.0)
    assert len(healthy.noon_calls) == 1
    assert len(flaky.noon_calls) == 1

    service.run_cycle(now_local=noon + timedelta(seconds=60), now_monotonic=3.0)
    assert len(healthy.noon_calls) == 1
    assert len(flaky.noon_calls) == 2
    assert flaky.noon_calls[1] == {"AKEUSDT"}

    service.run_cycle(now_local=noon + timedelta(seconds=120), now_monotonic=4.0)
    assert len(healthy.noon_calls) == 1
    assert len(flaky.noon_calls) == 2

def test_morning_protection_runs_once_for_full_and_loss_cut_only_accounts() -> None:
    class StrategyStub:
        def run_entry(self):
            return {"status": "SKIPPED"}

    class ManagerStub:
        def __init__(self) -> None:
            self.morning_calls = 0
            self.last_check_time = None
            self.last_min_hold_hours = None

        def run_once(self):
            return {"total": 0}

        def run_daily_loss_cut(self):
            return {"total": 0, "closed_loss_cut": 0, "errors": 0}

        def run_morning_protection_stop(self, check_time_utc, min_hold_hours):
            self.morning_calls += 1
            self.last_check_time = check_time_utc
            self.last_min_hold_hours = min_hold_hours
            return {"total": 0, "updated_sl": 0, "errors": 0}

    full_manager = ManagerStub()
    loss_cut_only_manager = ManagerStub()
    cfg = ServiceRuntimeConfig(
        timezone_name="UTC",
        entry_hour=23,
        entry_minute=59,
        entry_misfire_grace_min=120,
        entry_catchup_enabled=True,
        daily_loss_cut_enabled=False,
        daily_loss_cut_hour=11,
        daily_loss_cut_minute=55,
        manager_interval_sec=3600,
        manager_max_catch_up_runs=1,
        loop_sleep_sec=1.0,
        run_manage_on_startup=False,
        morning_protection_enabled=True,
        morning_protection_hour=7,
        morning_protection_minute=55,
        morning_protection_min_hold_hours=6.0,
    )
    service = StrategyRuntimeService(
        strategy=StrategyStub(),
        manager=full_manager,
        cfg=cfg,
        now_monotonic=0.0,
        account_runtimes={
            "acc01": {"mode": "full", "strategy": StrategyStub(), "manager": full_manager, "balance_sampler": None},
            "acc55": {
                "mode": "loss_cut_only",
                "strategy": StrategyStub(),
                "manager": loss_cut_only_manager,
                "balance_sampler": None,
            },
        },
        max_account_workers=2,
    )

    service.run_cycle(now_local=datetime(2026, 2, 13, 7, 54, tzinfo=ZoneInfo("UTC")), now_monotonic=1.0)
    assert full_manager.morning_calls == 0
    assert loss_cut_only_manager.morning_calls == 0

    service.run_cycle(now_local=datetime(2026, 2, 13, 7, 55, tzinfo=ZoneInfo("UTC")), now_monotonic=2.0)
    assert full_manager.morning_calls == 1
    assert loss_cut_only_manager.morning_calls == 1
    assert full_manager.last_check_time == datetime(2026, 2, 13, 7, 55, tzinfo=timezone.utc)
    assert full_manager.last_min_hold_hours == 6.0
    assert loss_cut_only_manager.last_check_time == datetime(2026, 2, 13, 7, 55, tzinfo=timezone.utc)
    assert loss_cut_only_manager.last_min_hold_hours == 6.0

    service.run_cycle(now_local=datetime(2026, 2, 13, 8, 10, tzinfo=ZoneInfo("UTC")), now_monotonic=3.0)
    assert full_manager.morning_calls == 1
    assert loss_cut_only_manager.morning_calls == 1


def test_morning_protection_skips_restart_beyond_two_hour_grace() -> None:
    class StrategyStub:
        def run_entry(self):
            return {"status": "SKIPPED"}

    class ManagerStub:
        def __init__(self) -> None:
            self.morning_calls = 0

        def run_once(self):
            return {"total": 0}

        def run_daily_loss_cut(self):
            return {"total": 0, "closed_loss_cut": 0, "errors": 0}

        def run_morning_protection_stop(self, check_time_utc, min_hold_hours):
            self.morning_calls += 1
            return {"total": 0, "updated_sl": 0, "errors": 0}

    manager = ManagerStub()
    cfg = ServiceRuntimeConfig(
        timezone_name="UTC",
        entry_hour=23,
        entry_minute=59,
        entry_misfire_grace_min=120,
        entry_catchup_enabled=True,
        daily_loss_cut_enabled=False,
        daily_loss_cut_hour=11,
        daily_loss_cut_minute=55,
        manager_interval_sec=3600,
        manager_max_catch_up_runs=1,
        loop_sleep_sec=1.0,
        run_manage_on_startup=False,
        morning_protection_enabled=True,
        morning_protection_hour=7,
        morning_protection_minute=55,
        morning_protection_min_hold_hours=6.0,
    )
    service = StrategyRuntimeService(
        strategy=StrategyStub(),
        manager=manager,
        cfg=cfg,
        now_monotonic=0.0,
        account_runtimes={
            "55": {
                "mode": "loss_cut_only",
                "strategy": StrategyStub(),
                "manager": manager,
                "balance_sampler": None,
                "morning_protection_enabled": True,
                "morning_protection_hour": 7,
                "morning_protection_minute": 55,
                "morning_protection_min_hold_hours": 8.0,
            },
        },
        max_account_workers=1,
    )

    service._run_morning_protection_if_due(
        datetime(2026, 2, 13, 10, 0, 1, tzinfo=ZoneInfo("UTC"))
    )
    assert manager.morning_calls == 0

    service._run_morning_protection_if_due(
        datetime(2026, 2, 13, 10, 30, tzinfo=ZoneInfo("UTC"))
    )
    assert manager.morning_calls == 0


def test_morning_protection_runs_only_once_per_local_day() -> None:
    class StrategyStub:
        def run_entry(self):
            return {"status": "SKIPPED"}

    class ManagerStub:
        def __init__(self) -> None:
            self.morning_calls = 0

        def run_once(self):
            return {"total": 0}

        def run_daily_loss_cut(self):
            return {"total": 0, "closed_loss_cut": 0, "errors": 0}

        def run_morning_protection_stop(self, check_time_utc, min_hold_hours):
            self.morning_calls += 1
            return {"total": 0, "updated_sl": 0, "errors": 0}

    manager = ManagerStub()
    cfg = ServiceRuntimeConfig(
        timezone_name="UTC",
        entry_hour=23,
        entry_minute=59,
        entry_misfire_grace_min=120,
        entry_catchup_enabled=True,
        daily_loss_cut_enabled=False,
        daily_loss_cut_hour=11,
        daily_loss_cut_minute=55,
        manager_interval_sec=3600,
        manager_max_catch_up_runs=1,
        loop_sleep_sec=1.0,
        run_manage_on_startup=False,
        morning_protection_enabled=True,
        morning_protection_hour=7,
        morning_protection_minute=55,
        morning_protection_min_hold_hours=6.0,
    )
    service = StrategyRuntimeService(
        strategy=StrategyStub(),
        manager=manager,
        cfg=cfg,
        now_monotonic=0.0,
        account_runtimes={
            "55": {
                "mode": "loss_cut_only",
                "strategy": StrategyStub(),
                "manager": manager,
                "balance_sampler": None,
                "morning_protection_enabled": True,
                "morning_protection_hour": 7,
                "morning_protection_minute": 55,
                "morning_protection_min_hold_hours": 8.0,
            },
        },
        max_account_workers=1,
    )

    service._run_morning_protection_if_due(
        datetime(2026, 2, 13, 7, 55, tzinfo=ZoneInfo("UTC"))
    )
    service._run_morning_protection_if_due(
        datetime(2026, 2, 13, 7, 55, 30, tzinfo=ZoneInfo("UTC"))
    )
    service._run_morning_protection_if_due(
        datetime(2026, 2, 14, 7, 55, tzinfo=ZoneInfo("UTC"))
    )

    assert manager.morning_calls == 2


def test_hourly_exchange_take_profit_runs_for_loss_cut_only_account_at_configured_minute() -> None:
    class StrategyStub:
        def run_entry(self):
            return {"status": "SKIPPED"}

    class ManagerStub:
        def __init__(self) -> None:
            self.hourly_take_profit_calls = 0
            self.last_now_local = None
            self.last_drop_pct = None

        def run_once(self):
            return {"total": 0}

        def run_daily_loss_cut(self):
            return {"total": 0, "closed_loss_cut": 0, "errors": 0}

        def run_hourly_exchange_take_profit(self, now_local, drop_pct):
            self.hourly_take_profit_calls += 1
            self.last_now_local = now_local
            self.last_drop_pct = drop_pct
            return {"closed_take_profit": 0, "errors": 0}

    manager = ManagerStub()
    cfg = ServiceRuntimeConfig(
        timezone_name="UTC",
        entry_hour=23,
        entry_minute=59,
        entry_misfire_grace_min=120,
        entry_catchup_enabled=True,
        daily_loss_cut_enabled=False,
        daily_loss_cut_hour=11,
        daily_loss_cut_minute=55,
        manager_interval_sec=3600,
        manager_max_catch_up_runs=1,
        loop_sleep_sec=1.0,
        run_manage_on_startup=False,
    )
    service = StrategyRuntimeService(
        strategy=StrategyStub(),
        manager=manager,
        cfg=cfg,
        now_monotonic=0.0,
        account_runtimes={
            "55": {
                "mode": "loss_cut_only",
                "strategy": StrategyStub(),
                "manager": manager,
                "balance_sampler": None,
                "hourly_exchange_take_profit_enabled": True,
                "hourly_exchange_take_profit_minute": 0,
                "hourly_exchange_take_profit_drop_pct": 20.0,
            },
        },
        max_account_workers=1,
    )

    service._run_hourly_exchange_take_profit_if_due(
        datetime(2026, 2, 13, 10, 0, tzinfo=ZoneInfo("UTC"))
    )

    assert manager.hourly_take_profit_calls == 1
    assert manager.last_now_local == datetime(2026, 2, 13, 10, 0, tzinfo=ZoneInfo("UTC"))
    assert manager.last_drop_pct == 20.0


def test_hourly_exchange_take_profit_runs_only_once_per_local_hour() -> None:
    class StrategyStub:
        def run_entry(self):
            return {"status": "SKIPPED"}

    class ManagerStub:
        def __init__(self) -> None:
            self.hourly_take_profit_calls = 0

        def run_once(self):
            return {"total": 0}

        def run_daily_loss_cut(self):
            return {"total": 0, "closed_loss_cut": 0, "errors": 0}

        def run_hourly_exchange_take_profit(self, now_local, drop_pct):
            self.hourly_take_profit_calls += 1
            return {"closed_take_profit": 0, "errors": 0}

    manager = ManagerStub()
    cfg = ServiceRuntimeConfig(
        timezone_name="UTC",
        entry_hour=23,
        entry_minute=59,
        entry_misfire_grace_min=120,
        entry_catchup_enabled=True,
        daily_loss_cut_enabled=False,
        daily_loss_cut_hour=11,
        daily_loss_cut_minute=55,
        manager_interval_sec=3600,
        manager_max_catch_up_runs=1,
        loop_sleep_sec=1.0,
        run_manage_on_startup=False,
    )
    service = StrategyRuntimeService(
        strategy=StrategyStub(),
        manager=manager,
        cfg=cfg,
        now_monotonic=0.0,
        account_runtimes={
            "55": {
                "mode": "loss_cut_only",
                "strategy": StrategyStub(),
                "manager": manager,
                "balance_sampler": None,
                "hourly_exchange_take_profit_enabled": True,
                "hourly_exchange_take_profit_minute": 0,
                "hourly_exchange_take_profit_drop_pct": 20.0,
            },
        },
        max_account_workers=1,
    )

    service._run_hourly_exchange_take_profit_if_due(
        datetime(2026, 2, 13, 10, 0, tzinfo=ZoneInfo("UTC"))
    )
    service._run_hourly_exchange_take_profit_if_due(
        datetime(2026, 2, 13, 10, 0, 30, tzinfo=ZoneInfo("UTC"))
    )
    service._run_hourly_exchange_take_profit_if_due(
        datetime(2026, 2, 13, 11, 0, tzinfo=ZoneInfo("UTC"))
    )

    assert manager.hourly_take_profit_calls == 2


def test_entry_wait_history_preserves_changes_errors_and_other_accounts(tmp_path) -> None:
    from core.state_store import StateStore

    store = StateStore(str(tmp_path / "state.db"), "schema.sql")
    store.init_schema()
    service, strategy, _, _ = RuntimeServiceTest()._create_service()
    strategy.store = store
    waiting = {"status": "WAITING", "run_id": "r1", "opened": 1}
    for i, payload in enumerate([
        waiting, dict(reversed(list(waiting.items()))), dict(waiting, opened=2), waiting,
        dict(waiting, failed=1), dict(waiting, failed=1),
        dict(waiting, scale_in_added=1), dict(waiting, scale_in_added=1),
        dict(waiting, run_id="r2"), dict(waiting, run_id="r2"),
    ]):
        timestamp = f"2026-12-12T13:00:0{i}+00:00"
        service._record_task_execution(
            "default" if i != 9 else "other", "entry", payload,
            started_at_utc=timestamp, completed_at_utc=timestamp, task_cycle="2026-12-12",
        )
    history = store.list_task_executions(account_id="default", task_name="entry")
    assert [row["observation_count"] for row in history] == [1] * 7 + [2]
    assert history[-1]["started_at_utc"] == "2026-12-12T13:00:00+00:00"
    assert history[-1]["completed_at_utc"] == "2026-12-12T13:00:01+00:00"
    assert history[-1]["last_heartbeat_utc"] == history[-1]["completed_at_utc"]
    assert store.get_latest_task_executions("other")["entry"]["observation_count"] == 1


def test_runtime_service_records_task_executions(tmp_path) -> None:
    from core.state_store import StateStore

    db_file = str(tmp_path / "test_exec.db")
    store = StateStore(db_file, schema_path="schema.sql")
    store.init_schema()

    class StrategyStub:
        def __init__(self, store):
            self.store = store

        def run_entry(self, **kwargs):
            return {"status": "SUCCESS", "opened": 2, "failed": 0, "skipped": 1}

    class ManagerStub:
        def __init__(self, store):
            self.store = store

        def run_once(self):
            return {"total": 5, "closed_tp": 1, "closed_sl": 0, "closed_timeout": 0, "updated_sl": 0, "errors": 0}

        def run_daily_loss_cut(self):
            return {"total": 5, "closed_loss_cut": 0, "errors": 0}

        def run_noon_protection_stop(self, **kwargs):
            return {"total": 5, "updated_sl": 1, "skipped": 4, "errors": 0}

    cfg = ServiceRuntimeConfig(
        timezone_name="UTC",
        entry_hour=7,
        entry_minute=40,
        entry_misfire_grace_min=120,
        entry_catchup_enabled=True,
        daily_loss_cut_enabled=True,
        daily_loss_cut_hour=11,
        daily_loss_cut_minute=55,
        manager_interval_sec=60,
        manager_max_catch_up_runs=1,
        loop_sleep_sec=1.0,
        run_manage_on_startup=False,
    )

    strat = StrategyStub(store)
    mgr = ManagerStub(store)
    service = StrategyRuntimeService(
        strategy=strat,
        manager=mgr,
        cfg=cfg,
        now_monotonic=0.0,
        account_runtimes={
            "acc01": {
                "mode": "full",
                "strategy": strat,
                "manager": mgr,
                "balance_sampler": None,
                "daily_loss_cut_enabled": True,
                "noon_protection_enabled": True,
            },
        },
        max_account_workers=1,
    )

    # 1. Manage tick
    summary = service.run_manage_tick(now_local=datetime(2026, 2, 13, 10, 0, tzinfo=ZoneInfo("UTC")))
    for aid, res in summary.items():
        service._record_task_execution(account_id=aid, task_name="manage", payload=res)

    # 2. Daily loss cut
    service._run_daily_loss_cut_if_due(now_local=datetime(2026, 2, 13, 11, 55, tzinfo=ZoneInfo("UTC")))

    # 3. Noon protection
    service._run_noon_protection_if_due(now_local=datetime(2026, 2, 13, 12, 0, tzinfo=ZoneInfo("UTC")))

    # Verify task executions recorded in DB
    latest = store.get_latest_task_executions(account_id="acc01")
    assert "manage" in latest
    assert latest["manage"]["status"] == "SUCCESS"
    assert "tp=1" in latest["manage"]["summary"]

    assert "daily_loss_cut" in latest
    assert latest["daily_loss_cut"]["status"] == "SUCCESS"
    assert "total=5" in latest["daily_loss_cut"]["summary"]

    assert "noon_protection" in latest
    assert latest["noon_protection"]["status"] == "SUCCESS"
    assert "updated=1" in latest["noon_protection"]["summary"]


def test_slow_manage_does_not_block_following_scheduler_cycle() -> None:
    entered, release, cycle_done = Event(), Event(), Event()
    service, _, _, _ = RuntimeServiceTest()._create_service(account_task_timeout_sec=1.0)
    service._run_manage_for_account = MagicMock(side_effect=lambda *args: (entered.set(), release.wait(3), {"total": 1})[-1])
    service._next_manage_monotonic = 0
    worker = Thread(target=lambda: (service.run_cycle(now_local=datetime(2026, 2, 13, 1, 0, tzinfo=ZoneInfo("UTC")), now_monotonic=0), cycle_done.set()))
    worker.start()
    try:
        assert entered.wait(1)
        assert cycle_done.wait(0.3), "Slow position management blocked scheduler cycle"
        assert len(service._manage_futures_by_account) > 0
    finally:
        release.set()
        worker.join(3)
        for executor in (service._entry_executor, service._manage_executor, service._scheduled_executor, service._cashflow_executor):
            executor.shutdown(wait=True, cancel_futures=True)


def test_slow_morning_protection_does_not_block_and_is_not_duplicated() -> None:
    entered, release, returned = Event(), Event(), Event()
    service, _, _, _ = RuntimeServiceTest()._create_service(account_task_timeout_sec=1.0)
    service.account_runtimes = {"acc01": {"mode": "full", "morning_protection_enabled": True, "morning_protection_hour": 7, "morning_protection_minute": 55, "coordinator": MagicMock()}}
    coordinator = service.account_runtimes["acc01"]["coordinator"]
    coordinator.step.side_effect = lambda **kwargs: (entered.set(), release.wait(3), {"errors": 0})[-1]
    now = datetime(2026, 2, 13, 7, 55, tzinfo=ZoneInfo("UTC"))
    worker = Thread(target=lambda: (service._run_morning_protection_if_due(now), returned.set()))
    worker.start()
    try:
        assert entered.wait(1)
        assert returned.wait(0.3), "Slow morning protection blocked scheduler"
        service._run_morning_protection_if_due(now)
        assert coordinator.step.call_count == 1
        release.set()
        service._scheduled_futures_by_task_account[("morning-protection", "acc01")].result(timeout=1)
        service._run_morning_protection_if_due(now)
        service._run_morning_protection_if_due(now)
        assert coordinator.step.call_count == 1
        assert service._last_morning_protection_local_date_by_account["acc01"] == now.date()
    finally:
        release.set()
        worker.join(3)
        for executor in (service._entry_executor, service._manage_executor, service._scheduled_executor, service._cashflow_executor):
            executor.shutdown(wait=True, cancel_futures=True)


def test_slow_hourly_task_collects_old_hour_before_starting_new_hour() -> None:
    entered, release = Event(), Event()
    service, _, _, _ = RuntimeServiceTest()._create_service(account_task_timeout_sec=1.0)
    coordinator = MagicMock()
    calls = []

    def run(**kwargs):
        calls.append(kwargs["now_local"])
        if len(calls) == 1:
            entered.set()
            release.wait(3)
        return {"errors": 0}

    coordinator.step.side_effect = run
    service.account_runtimes = {"acc01": {"mode": "full", "hourly_exchange_take_profit_enabled": True, "hourly_exchange_take_profit_minute": 0, "coordinator": coordinator}}
    first = datetime(2026, 2, 13, 10, 0, tzinfo=ZoneInfo("UTC"))
    second = first + timedelta(hours=1)
    try:
        service._run_hourly_exchange_take_profit_if_due(first)
        assert entered.wait(1)
        service._run_hourly_exchange_take_profit_if_due(second)
        assert len(calls) == 1
        release.set()
        service._scheduled_futures_by_task_account[("hourly-take-profit", "acc01")].result(timeout=1)
        service._run_hourly_exchange_take_profit_if_due(second)
        assert calls == [first, second]
        assert service._last_hourly_exchange_take_profit_hour_by_account["acc01"] == second.strftime("%Y-%m-%dT%H")
    finally:
        release.set()
        for executor in (service._entry_executor, service._manage_executor, service._scheduled_executor, service._cashflow_executor):
            executor.shutdown(wait=True, cancel_futures=True)


def test_failed_morning_protection_is_retried() -> None:
    service, _, _, _ = RuntimeServiceTest()._create_service(account_task_timeout_sec=1.0)
    coordinator = MagicMock()
    coordinator.step.side_effect = [{"errors": 1}, {"errors": 0}]
    service.account_runtimes = {"acc01": {"mode": "full", "morning_protection_enabled": True, "morning_protection_hour": 7, "morning_protection_minute": 55, "coordinator": coordinator}}
    now = datetime(2026, 2, 13, 7, 55, tzinfo=ZoneInfo("UTC"))
    try:
        service._run_morning_protection_if_due(now)
        assert "acc01" not in service._last_morning_protection_local_date_by_account
        service._run_morning_protection_if_due(now)
        assert coordinator.step.call_count == 2
        assert service._last_morning_protection_local_date_by_account["acc01"] == now.date()
    finally:
        for executor in (service._entry_executor, service._manage_executor, service._scheduled_executor, service._cashflow_executor):
            executor.shutdown(wait=True, cancel_futures=True)


def test_slow_orphan_cleanup_does_not_block_or_repeat_completed_accounts() -> None:
    entered, release, returned = Event(), Event(), Event()
    service, _, _, _ = RuntimeServiceTest()._create_service(account_task_timeout_sec=1.0)
    fast, slow = MagicMock(), MagicMock()
    fast.step.return_value = {"failed": 0}
    slow.step.side_effect = lambda **kwargs: (entered.set(), release.wait(3), {"failed": 0})[-1]
    service.account_runtimes = {"fast": {"mode": "full", "coordinator": fast}, "slow": {"mode": "full", "coordinator": slow}}
    now = datetime(2026, 2, 13, 3, 30, tzinfo=ZoneInfo("UTC"))
    worker = Thread(target=lambda: (service._run_orphan_exit_order_cleanup_if_due(now), returned.set()))
    worker.start()
    try:
        assert entered.wait(1)
        assert returned.wait(0.3), "Slow orphan cleanup blocked scheduler"
        service._run_orphan_exit_order_cleanup_if_due(now)
        assert fast.step.call_count == 1
        assert slow.step.call_count == 1
        release.set()
        service._scheduled_futures_by_task_account[("orphan-cleanup", "slow")].result(timeout=1)
        service._run_orphan_exit_order_cleanup_if_due(now)
        assert service._last_orphan_exit_order_cleanup_local_date == now.date()
        assert fast.step.call_count == 1
    finally:
        release.set()
        worker.join(3)
        for executor in (service._entry_executor, service._manage_executor, service._scheduled_executor, service._cashflow_executor):
            executor.shutdown(wait=True, cancel_futures=True)


def test_slow_readonly_snapshot_does_not_block_or_skip_next_due_run() -> None:
    entered, release, returned = Event(), Event(), Event()
    service, _, _, _ = RuntimeServiceTest()._create_service(account_task_timeout_sec=1.0, readonly_wallet_snapshot_interval_sec=60)
    sampler = MagicMock()
    sampler.run_once.side_effect = lambda: (entered.set(), release.wait(3), {"ok": True})[-1]
    service.account_runtimes = {"readonly03": {"mode": "readonly", "balance_sampler": sampler}}
    worker = Thread(target=lambda: (service._run_balance_snapshot_for_readonly_accounts(0), returned.set()))
    worker.start()
    try:
        assert entered.wait(1)
        assert returned.wait(0.3), "Slow readonly snapshot blocked scheduler"
        service._run_balance_snapshot_for_readonly_accounts(60)
        assert sampler.run_once.call_count == 1
        release.set()
        service._readonly_snapshot_futures_by_account["readonly03"].result(timeout=1)
        service._run_balance_snapshot_for_readonly_accounts(61)
        service._readonly_snapshot_futures_by_account["readonly03"].result(timeout=1)
        assert sampler.run_once.call_count == 2
    finally:
        release.set()
        worker.join(3)
        for name in ("_entry_executor", "_manage_executor", "_scheduled_executor", "_cashflow_executor", "_readonly_snapshot_executor"):
            executor = getattr(service, name, None)
            if executor is not None:
                executor.shutdown(wait=True, cancel_futures=True)


def test_slow_daily_loss_cut_does_not_block_or_repeat_successful_account() -> None:
    entered, release, returned = Event(), Event(), Event()
    service, _, _, _ = RuntimeServiceTest()._create_service(account_task_timeout_sec=1.0, daily_loss_cut_enabled=True)
    service._record_task_execution = MagicMock()
    fast, slow = MagicMock(), MagicMock()
    fast.step.return_value = {"errors": 0}
    slow.step.side_effect = lambda **kwargs: (entered.set(), release.wait(3), {"errors": 0})[-1]
    service.account_runtimes = {"fast": {"mode": "full", "coordinator": fast}, "slow": {"mode": "full", "coordinator": slow}}
    now = datetime(2026, 2, 13, 11, 55, tzinfo=ZoneInfo("UTC"))
    worker = Thread(target=lambda: (service._run_daily_loss_cut_if_due(now), returned.set()))
    worker.start()
    try:
        assert entered.wait(1)
        assert returned.wait(0.3), "Slow daily loss cut blocked scheduler"
        assert len(service._record_task_execution.call_args_list) == 1
        service._run_daily_loss_cut_if_due(now)
        assert fast.step.call_count == 1
        assert slow.step.call_count == 1
        assert len(service._record_task_execution.call_args_list) == 1
        release.set()
        service._scheduled_futures_by_task_account[("daily-loss-cut", "slow")].result(timeout=1)
        service._run_daily_loss_cut_if_due(now)
        assert service._last_loss_cut_local_date == now.date()
        assert fast.step.call_count == 1
        assert len(service._record_task_execution.call_args_list) == 2
    finally:
        release.set()
        worker.join(3)
        for name in ("_entry_executor", "_manage_executor", "_scheduled_executor", "_cashflow_executor", "_readonly_snapshot_executor"):
            getattr(service, name).shutdown(wait=True, cancel_futures=True)


def test_slow_noon_protection_is_collected_and_retried_for_failed_symbols() -> None:
    entered, release = Event(), Event()
    service, _, _, _ = RuntimeServiceTest()._create_service(account_task_timeout_sec=1.0, noon_protection_enabled=True)
    coordinator = MagicMock()
    calls = []

    def run(**kwargs):
        calls.append(kwargs)
        if len(calls) == 1:
            entered.set()
            release.wait(3)
            return {"errors": 1, "failed_symbols": ["BTCUSDT"]}
        return {"errors": 0}

    coordinator.step.side_effect = run
    service.account_runtimes = {"acc01": {"mode": "full", "coordinator": coordinator, "noon_protection_enabled": True}}
    now = datetime(2026, 2, 13, 12, 0, tzinfo=ZoneInfo("UTC"))
    try:
        service._run_noon_protection_if_due(now)
        assert entered.wait(1)
        service._run_noon_protection_if_due(now + timedelta(seconds=60))
        assert len(calls) == 1
        release.set()
        service._scheduled_futures_by_task_account[("noon-protection", "acc01")].result(timeout=1)
        service._run_noon_protection_if_due(now + timedelta(seconds=120))
        assert len(calls) == 1
        service._run_noon_protection_if_due(now + timedelta(seconds=180))
        assert len(calls) == 2
        assert calls[1]["symbols"] == {"BTCUSDT"}
        assert not service._noon_protection_pending_symbols_by_account
    finally:
        release.set()
        for name in ("_entry_executor", "_manage_executor", "_scheduled_executor", "_cashflow_executor", "_readonly_snapshot_executor"):
            getattr(service, name).shutdown(wait=True, cancel_futures=True)


def test_slow_orphan_cleanup_cannot_block_daily_loss_cut_worker() -> None:
    entered, release, risk_started = Event(), Event(), Event()
    service, _, _, _ = RuntimeServiceTest()._create_service(account_task_timeout_sec=1.0, daily_loss_cut_enabled=True)
    coordinator = MagicMock()
    def step(action, **kwargs):
        if action == "orphan_cleanup":
            entered.set()
            release.wait(3)
        elif action == "loss_cut":
            risk_started.set()
        return {"failed": 0, "errors": 0}
    coordinator.step.side_effect = step
    service.account_runtimes = {"cleanup": {"mode": "full", "daily_loss_cut_enabled": False, "coordinator": coordinator}, "risk": {"mode": "loss_cut_only", "coordinator": coordinator}}
    try:
        service._run_orphan_exit_order_cleanup_if_due(datetime(2026, 2, 13, 3, 30, tzinfo=ZoneInfo("UTC")))
        assert entered.wait(1)
        service._run_daily_loss_cut_if_due(datetime(2026, 2, 13, 11, 55, tzinfo=ZoneInfo("UTC")))
        assert risk_started.wait(0.3), "Orphan cleanup occupied the only risk worker"
    finally:
        release.set()
        for name in ("_entry_executor", "_manage_executor", "_scheduled_executor", "_cashflow_executor", "_readonly_snapshot_executor", "_orphan_cleanup_executor"):
            executor = getattr(service, name, None)
            if executor is not None:
                executor.shutdown(wait=True, cancel_futures=True)


def test_daily_loss_cut_window_end_cancels_queued_work_and_records_running_result() -> None:
    entered, release = Event(), Event()
    service, _, _, _ = RuntimeServiceTest()._create_service(account_task_timeout_sec=1.0, daily_loss_cut_enabled=True)
    first, queued = MagicMock(), MagicMock()
    first.step.side_effect = lambda **kwargs: (entered.set(), release.wait(3), {"errors": 0, "closed": 1})[-1]
    queued.step.return_value = {"errors": 0}
    service.account_runtimes = {"first": {"mode": "full", "coordinator": first}, "queued": {"mode": "full", "coordinator": queued}}
    service._record_task_execution = MagicMock()
    now = datetime(2026, 2, 13, 11, 55, tzinfo=ZoneInfo("UTC"))
    end = now + timedelta(minutes=30)
    try:
        service._run_daily_loss_cut_if_due(now)
        assert entered.wait(1)
        service._run_daily_loss_cut_if_due(end)
        release.set()
        service._scheduled_futures_by_task_account[("daily-loss-cut", "first")].result(timeout=1)
        service._run_daily_loss_cut_if_due(end + timedelta(seconds=1))
        assert queued.step.call_count == 0
        assert ("daily-loss-cut", "first") not in service._scheduled_futures_by_task_account
        assert any(call.kwargs.get("payload", {}).get("closed") == 1 for call in service._record_task_execution.call_args_list)
    finally:
        release.set()
        for name in ("_entry_executor", "_manage_executor", "_scheduled_executor", "_cashflow_executor", "_readonly_snapshot_executor", "_orphan_cleanup_executor"):
            getattr(service, name).shutdown(wait=True, cancel_futures=True)
