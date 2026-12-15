import configparser
from contextlib import asynccontextmanager
import glob
import gzip
import hashlib
import json
import logging
import os
import shutil
import sys
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from logging.handlers import TimedRotatingFileHandler
from pathlib import Path
from typing import Any, Callable, Literal, Optional, Tuple

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, Response
from fastapi.staticfiles import StaticFiles

from core.runtime_components import build_proxies, create_components, resolve_path
from core.runtime_service import StrategyRuntimeService
from core.state_store import StateStore
from core.wallet_snapshot_rollup import ensure_wallet_snapshot_rollups_backfilled
from dashboard_server import (
    DashboardDataProvider,
    _strip_curve_payload,
    render_account_dashboard_html,
    render_accounts_comparison_html,
    render_accounts_overview_html,
)
from infra.binance_futures_client import BinanceFuturesClient
from infra.binance_rate_limit import get_shared_rate_limit_coordinator
from infra.trade_stats_fetcher import TradeStatsFetcher

try:
    import fcntl
except ImportError:  # pragma: no cover
    fcntl = None


@dataclass(frozen=True)
class DashboardRuntimeContext:
    config_path: str
    db_path: str
    log_file: str
    timezone_name: str
    entry_hour: int
    entry_minute: int
    portfolio_loss_cut_enabled: bool
    portfolio_loss_cut_pct: float
    portfolio_loss_cut_hour: int
    portfolio_loss_cut_minute: int
    refresh_sec: int
    summary_refresh_sec: int
    trade_stats_refresh_sec: int
    echarts_src: str
    provider: DashboardDataProvider


class TradeStatsBackgroundRefresher:
    """Refresh readonly trade statistics outside the dashboard request path."""

    def __init__(
        self,
        fetchers: dict,
        *,
        refresh_interval_sec: int = 300,
        lookback_days: int = 30,
    ):
        self.fetchers = {
            str(account_id).strip(): fetcher
            for account_id, fetcher in (fetchers or {}).items()
            if str(account_id).strip() and fetcher is not None
        }
        self.refresh_interval_sec = min(1800, max(900, int(refresh_interval_sec)))
        self.lookback_days = max(1, int(lookback_days))
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None

    def start(self) -> None:
        if not self.fetchers or (self._thread is not None and self._thread.is_alive()):
            return
        self._stop_event.clear()
        self._thread = threading.Thread(
            target=self._run,
            name="bubble-buster-trade-stats-cache",
            daemon=True,
        )
        self._thread.start()

    def stop(self, timeout_sec: float = 10.0) -> None:
        self._stop_event.set()
        thread = self._thread
        if thread is not None and thread.is_alive() and thread is not threading.current_thread():
            thread.join(timeout=max(0.0, float(timeout_sec)))
        self._thread = None

    def _run(self) -> None:
        ordered_accounts = sorted(self.fetchers)
        started_at = time.monotonic()
        spread = self.refresh_interval_sec / max(1, len(ordered_accounts))
        next_refresh_at = {}
        for index, account_id in enumerate(ordered_accounts):
            fetcher = self.fetchers[account_id]
            getter = getattr(fetcher, "get_cached_stats", None)
            has_cached = False
            if callable(getter):
                try:
                    has_cached = getter(account_id=account_id, lookback_days=self.lookback_days) is not None
                except Exception:  # noqa: BLE001
                    has_cached = False
            # Prioritise accounts with no persisted/cached stats yet so initial
            # backfills start right away instead of waiting up to a full cycle.
            next_refresh_at[account_id] = started_at + (index * spread if has_cached else 0.0)
        while not self._stop_event.is_set():
            did_refresh = False
            now = time.monotonic()
            for account_id in sorted(self.fetchers):
                if self._stop_event.is_set():
                    break
                if now < next_refresh_at[account_id]:
                    continue
                fetcher = self.fetchers[account_id]
                try:
                    fetcher.refresh_stats(
                        account_id=account_id,
                        lookback_days=self.lookback_days,
                    )
                except Exception as exc:  # noqa: BLE001
                    logging.getLogger(__name__).warning(
                        "Background trade stats refresh failed for account=%s: %s",
                        account_id,
                        exc,
                    )
                next_refresh_at[account_id] = time.monotonic() + self.refresh_interval_sec
                did_refresh = True

            if did_refresh:
                self._stop_event.wait(0.1)
            else:
                self._stop_event.wait(1.0)


class DashboardSummaryBackgroundRefresher:
    """Keep the complete account overview warm outside the HTTP request path."""

    def __init__(self, provider: DashboardDataProvider, *, refresh_interval_sec: int = 5):
        self.provider = provider
        self.refresh_interval_sec = min(60, max(5, int(refresh_interval_sec)))
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None

    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(
            target=self._run,
            name="bubble-buster-summary-cache",
            daemon=True,
        )
        self._thread.start()

    def stop(self, timeout_sec: float = 10.0) -> None:
        self._stop_event.set()
        thread = self._thread
        if thread is not None and thread.is_alive() and thread is not threading.current_thread():
            thread.join(timeout=max(0.0, float(timeout_sec)))
        self._thread = None

    def _run(self) -> None:
        while not self._stop_event.is_set():
            if self._stop_event.wait(self.refresh_interval_sec):
                break
            try:
                self.provider.refresh_accounts_summary_cache()
            except Exception as exc:  # noqa: BLE001
                logging.getLogger(__name__).warning(
                    "Background account summary refresh failed: %s",
                    exc,
                )


class RuntimeFileLock:
    def __init__(self, lock_file: str, wait_sec: int = 30, poll_sec: float = 0.2):
        self.lock_file = lock_file
        self.wait_sec = max(0, wait_sec)
        self.poll_sec = max(0.05, poll_sec)
        self._fp = None

    def acquire(self) -> None:
        if fcntl is None:
            return

        os.makedirs(os.path.dirname(os.path.abspath(self.lock_file)), exist_ok=True)
        self._fp = open(self.lock_file, "a+", encoding="utf-8")
        start = time.time()
        while True:
            try:
                fcntl.flock(self._fp.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.time() - start >= self.wait_sec:
                    raise RuntimeError(f"Lock busy timeout after {self.wait_sec}s: {self.lock_file}")
                time.sleep(self.poll_sec)

        self._fp.write(f"pid={os.getpid()} time={int(time.time())}\n")
        self._fp.flush()

    def release(self) -> None:
        if not self._fp:
            return
        try:
            if fcntl is not None:
                fcntl.flock(self._fp.fileno(), fcntl.LOCK_UN)
        finally:
            self._fp.close()
            self._fp = None


def _load_config(config_path: str) -> configparser.ConfigParser:
    cfg = configparser.ConfigParser()
    if not cfg.read(config_path):
        raise FileNotFoundError(f"Config not found: {config_path}")
    return cfg


def create_dashboard_context(config_path: str) -> DashboardRuntimeContext:
    cfg = _load_config(config_path)
    runtime_cfg = cfg["runtime"] if cfg.has_section("runtime") else {}
    account_cfg = cfg["accounts"] if cfg.has_section("accounts") else {}

    base_dir = str(Path(config_path).resolve().parent)
    db_path = resolve_path(runtime_cfg.get("db_path", "state.db"), base_dir)
    log_dir = resolve_path(runtime_cfg.get("log_dir", "logs"), base_dir)
    log_file = os.path.join(log_dir, "strategy.log")

    timezone_name = runtime_cfg.get("timezone", "Asia/Shanghai").strip()
    entry_hour = int(runtime_cfg.get("entry_hour", 7))
    entry_minute = int(runtime_cfg.get("entry_minute", 40))
    portfolio_loss_cut_enabled = str(
        runtime_cfg.get("portfolio_loss_cut_enabled", "false")
    ).strip().lower() in {"1", "true", "yes", "on"}
    portfolio_loss_cut_pct = min(
        100.0,
        max(0.001, float(runtime_cfg.get("portfolio_loss_cut_pct", 3.5))),
    )
    portfolio_loss_cut_hour = int(runtime_cfg.get("portfolio_loss_cut_hour", 8)) % 24
    portfolio_loss_cut_minute = int(runtime_cfg.get("portfolio_loss_cut_minute", 0)) % 60
    refresh_sec = max(15, int(runtime_cfg.get("dashboard_refresh_sec", 15)))
    summary_refresh_sec = min(
        60,
        max(5, int(runtime_cfg.get("dashboard_summary_cache_sec", 5))),
    )
    trade_stats_refresh_sec = min(
        1800,
        max(900, int(runtime_cfg.get("dashboard_trade_stats_refresh_sec", 900))),
    )
    curve_points = max(100, int(runtime_cfg.get("dashboard_curve_points", 600)))
    rate_limit_coordinator = get_shared_rate_limit_coordinator(
        runtime_cfg.get("binance_rate_limit_scope", "binance-futures-ip").strip()
        or "binance-futures-ip"
    )
    default_account_id = runtime_cfg.get("default_account_id", "default").strip() or "default"
    enabled_accounts_raw = account_cfg.get("enabled", fallback="") if account_cfg else ""
    enabled_accounts = [x.strip() for x in enabled_accounts_raw.split(",") if x.strip()]
    overview_account_ids = list(enabled_accounts)
    equity_comparison_accounts_raw = (
        account_cfg.get("equity_comparison_accounts", fallback="", raw=True) if account_cfg else ""
    )
    equity_comparison_account_ids = [
        x.strip() for x in equity_comparison_accounts_raw.split(",") if x.strip()
    ]
    account_modes = {
        aid: account_cfg.get(f"mode.{aid}", fallback="full", raw=True).strip().lower() or "full"
        for aid in overview_account_ids
    }
    account_strategy_notes = {
        aid: account_cfg.get(f"strategy_note.{aid}", fallback="", raw=True).strip()
        for aid in overview_account_ids
    }
    global_equity_recovery_enabled = str(
        cfg.get("strategy", "equity_recovery_take_profit_enabled", fallback="false")
    ).strip().lower() in {"1", "true", "yes", "on"}
    global_portfolio_take_profit_enabled = str(
        runtime_cfg.get("portfolio_take_profit_enabled", "false")
    ).strip().lower() in {"1", "true", "yes", "on"}
    account_equity_recovery_enabled = {}
    for aid in overview_account_ids:
        strategy_section_name = f"account.{aid}.strategy"
        if cfg.has_option(strategy_section_name, "equity_recovery_take_profit_enabled"):
            raw = cfg.get(
                strategy_section_name,
                "equity_recovery_take_profit_enabled",
                fallback="false",
            )
            legacy_enabled = str(raw).strip().lower() in {"1", "true", "yes", "on"}
        else:
            legacy_enabled = global_equity_recovery_enabled

        runtime_section_name = f"account.{aid}.runtime"
        if cfg.has_option(runtime_section_name, "portfolio_take_profit_enabled"):
            raw = cfg.get(runtime_section_name, "portfolio_take_profit_enabled", fallback="false")
            daily_enabled = str(raw).strip().lower() in {"1", "true", "yes", "on"}
        else:
            daily_enabled = global_portfolio_take_profit_enabled
        # Keep the existing dashboard field/API stable while representing both
        # the legacy recovery rule and the new fixed daily-baseline rule.
        account_equity_recovery_enabled[aid] = legacy_enabled or daily_enabled

    schema_path = str((Path(__file__).parent / "schema.sql").resolve())
    root_store = StateStore(
        db_path=db_path,
        schema_path=schema_path,
        account_id=default_account_id,
    )
    root_store.init_schema()

    # 为 readonly 账户创建 TradeStatsFetcher
    trade_stats_fetchers = {}
    for aid in overview_account_ids:
        if account_modes.get(aid, "full") != "readonly":
            continue
        # 获取账户特定的 Binance 配置
        binance_section = f"account.{aid}.binance"
        if cfg.has_section(binance_section):
            api_key = cfg.get(binance_section, "api_key", fallback="").strip()
            api_secret = cfg.get(binance_section, "api_secret", fallback="").strip()
        else:
            api_key = ""
            api_secret = ""
        if not api_key or not api_secret:
            continue
        try:
            readonly_client = BinanceFuturesClient(
                api_key=api_key,
                api_secret=api_secret,
                base_url=cfg.get(binance_section, "base_url", fallback="https://fapi.binance.com").strip()
                if cfg.has_section(binance_section)
                else "https://fapi.binance.com",
                timeout_sec=cfg.getint(binance_section, "timeout_sec", fallback=10)
                if cfg.has_section(binance_section)
                else 10,
                retry_count=cfg.getint(binance_section, "retry_count", fallback=3)
                if cfg.has_section(binance_section)
                else 3,
                retry_delay_sec=cfg.getfloat(binance_section, "retry_delay_sec", fallback=1.0)
                if cfg.has_section(binance_section)
                else 1.0,
                recv_window=cfg.getint(binance_section, "recv_window", fallback=5000)
                if cfg.has_section(binance_section)
                else 5000,
                http_pool_maxsize=32,
                proxies=build_proxies(cfg),
                rate_limit_coordinator=rate_limit_coordinator,
            )
            trade_stats_fetchers[aid] = TradeStatsFetcher(
                client=readonly_client,
                store=root_store.scoped(aid),
            )
        except Exception as exc:  # noqa: BLE001
            logging.getLogger(__name__).warning(
                "Failed to create TradeStatsFetcher for readonly account=%s: %s",
                aid,
                exc,
            )

    provider = DashboardDataProvider(
        db_path=db_path,
        log_file=log_file,
        timezone_name=timezone_name,
        entry_hour=entry_hour,
        entry_minute=entry_minute,
        default_curve_points=curve_points,
        account_strategy_notes=account_strategy_notes,
        account_modes=account_modes,
        account_equity_recovery_enabled=account_equity_recovery_enabled,
        overview_account_ids=overview_account_ids,
        equity_comparison_account_ids=equity_comparison_account_ids or None,
        trade_stats_fetchers=trade_stats_fetchers,
    )

    echarts_src = _ensure_local_echarts_asset()

    return DashboardRuntimeContext(
        config_path=str(Path(config_path).resolve()),
        db_path=db_path,
        log_file=log_file,
        timezone_name=timezone_name,
        entry_hour=entry_hour,
        entry_minute=entry_minute,
        portfolio_loss_cut_enabled=portfolio_loss_cut_enabled,
        portfolio_loss_cut_pct=portfolio_loss_cut_pct,
        portfolio_loss_cut_hour=portfolio_loss_cut_hour,
        portfolio_loss_cut_minute=portfolio_loss_cut_minute,
        refresh_sec=refresh_sec,
        summary_refresh_sec=summary_refresh_sec,
        trade_stats_refresh_sec=trade_stats_refresh_sec,
        echarts_src=echarts_src,
        provider=provider,
    )


def _default_config_path() -> str:
    env_path = os.getenv("BUBBLE_BUSTER_CONFIG", "").strip()
    if env_path:
        return str(Path(env_path).resolve())
    return str((Path.cwd() / "config.ini").resolve())


def _ensure_local_echarts_asset() -> str:
    static_root = (Path(__file__).resolve().parent / "app_static").resolve()
    target = static_root / "vendor" / "echarts.min.js"
    if target.exists():
        return "/static/vendor/echarts.min.js"

    candidates = []
    for base in sys.path:
        if not base or not os.path.isdir(base):
            continue
        candidates.extend(
            glob.glob(os.path.join(base, "**", "echarts.min.js"), recursive=True)
        )
    for src in candidates:
        if "site-packages" not in src:
            continue
        try:
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(src, target)
            return "/static/vendor/echarts.min.js"
        except OSError:
            continue
    # Keep local self-hosted path consistent with strict script-src 'self' CSP.
    return "/static/vendor/echarts.min.js"


def _build_service_state(enabled: bool = False) -> dict:
    return {
        "enabled": enabled,
        "running": False,
        "error": None,
        "thread": None,
        "stop_event": None,
        "lock": None,
        "service": None,
    }


def _read_entry_catchup_from_config(config_path: str) -> bool:
    cfg = _load_config(config_path)
    runtime_cfg = cfg["runtime"] if cfg.has_section("runtime") else {}
    return str(runtime_cfg.get("entry_catchup_enabled", "true")).strip().lower() in {"1", "true", "yes", "on"}


def _runtime_entry_catchup_state(app: FastAPI) -> dict:
    config_path = str(getattr(app.state, "config_path", "") or _default_config_path())
    service_state = getattr(app.state, "service_state", {}) or {}
    service = service_state.get("service")
    if service is not None and getattr(service, "cfg", None) is not None:
        return {
            "entry_catchup_enabled": bool(getattr(service.cfg, "entry_catchup_enabled", True)),
            "source": "RUNTIME",
            "mutable": False,
        }
    return {
        "entry_catchup_enabled": _read_entry_catchup_from_config(config_path),
        "source": "CONFIG",
        "mutable": False,
    }


def _ensure_strategy_log_handler(log_file: str) -> None:
    os.makedirs(os.path.dirname(os.path.abspath(log_file)), exist_ok=True)
    root = logging.getLogger()
    if root.level > logging.INFO:
        root.setLevel(logging.INFO)
    abs_target = os.path.abspath(log_file)
    for handler in root.handlers:
        filename = getattr(handler, "baseFilename", None)
        if filename and os.path.abspath(filename) == abs_target:
            return

    formatter = logging.Formatter("%(asctime)s - %(levelname)s - %(name)s - %(message)s")
    file_handler = TimedRotatingFileHandler(
        filename=abs_target,
        when="midnight",
        interval=1,
        backupCount=14,
        encoding="utf-8",
    )
    file_handler.setFormatter(formatter)
    root.addHandler(file_handler)


def _startup_background_service(app: FastAPI, config_path: str) -> None:
    cfg = _load_config(config_path)
    runtime_cfg = cfg["runtime"] if cfg.has_section("runtime") else {}
    run_with_dashboard = runtime_cfg.get("run_service_with_dashboard", "false").strip().lower() in {
        "1",
        "true",
        "yes",
        "on",
    }

    service_state = _build_service_state(enabled=run_with_dashboard)
    app.state.service_state = service_state
    if not run_with_dashboard:
        return

    base_dir = str(Path(config_path).resolve().parent)
    lock_file = resolve_path(runtime_cfg.get("lock_file", "runtime.lock"), base_dir)
    lock_wait_sec = int(runtime_cfg.get("lock_wait_sec", 30))

    try:
        runtime_lock = RuntimeFileLock(lock_file=lock_file, wait_sec=lock_wait_sec)
        runtime_lock.acquire()

        strategy, manager, wallet_sampler, _runtime_cfg, service_cfg, account_runtimes = create_components(
            cfg,
            base_dir=base_dir,
        )
        service = StrategyRuntimeService(
            strategy=strategy,
            manager=manager,
            cfg=service_cfg,
            balance_sampler=wallet_sampler,
            account_runtimes=account_runtimes,
        )
        stop_event = threading.Event()
        thread = threading.Thread(
            target=service.run_forever,
            kwargs={"stop_event": stop_event},
            name="bubble-buster-runtime",
            daemon=True,
        )
        thread.start()

        service_state["running"] = True
        service_state["thread"] = thread
        service_state["stop_event"] = stop_event
        service_state["lock"] = runtime_lock
        service_state["service"] = service
    except Exception as exc:  # noqa: BLE001
        service_state["error"] = str(exc)
        lock_obj = service_state.get("lock")
        if lock_obj:
            lock_obj.release()
            service_state["lock"] = None


def _shutdown_background_service(app: FastAPI) -> None:
    service_state = getattr(app.state, "service_state", None)
    if not isinstance(service_state, dict):
        return

    stop_event = service_state.get("stop_event")
    thread = service_state.get("thread")
    lock_obj = service_state.get("lock")

    try:
        if stop_event:
            stop_event.set()
        if thread and thread.is_alive():
            thread.join(timeout=10)
    finally:
        thread_still_running = bool(thread and thread.is_alive())
        if lock_obj and not thread_still_running:
            lock_obj.release()
        elif thread_still_running:
            service_state["error"] = "runtime thread did not stop within 10s; lock retained"
        service_state["running"] = False
        service_state["service"] = None


def _start_trade_stats_background_refresh(app: FastAPI) -> None:
    ctx: DashboardRuntimeContext = app.state.ctx
    refresher = TradeStatsBackgroundRefresher(
        ctx.provider.trade_stats_fetchers,
        refresh_interval_sec=ctx.trade_stats_refresh_sec,
        lookback_days=30,
    )
    refresher.start()
    app.state.trade_stats_refresher = refresher


def _start_summary_background_refresh(app: FastAPI) -> None:
    ctx: DashboardRuntimeContext = app.state.ctx
    refresher = DashboardSummaryBackgroundRefresher(
        ctx.provider,
        refresh_interval_sec=ctx.summary_refresh_sec,
    )
    refresher.start()
    app.state.summary_refresher = refresher


def _shutdown_summary_background_refresh(app: FastAPI) -> None:
    refresher = getattr(app.state, "summary_refresher", None)
    if refresher is not None:
        refresher.stop()
    app.state.summary_refresher = None


def _shutdown_trade_stats_background_refresh(app: FastAPI) -> None:
    refresher = getattr(app.state, "trade_stats_refresher", None)
    if refresher is not None:
        refresher.stop()
    app.state.trade_stats_refresher = None


@dataclass(frozen=True)
class _EncodedHttpEntry:
    version_token: Tuple[Any, ...]
    cached_at_mono: float
    status_code: int
    media_type: str
    raw_bytes: bytes
    gzip_bytes: Optional[bytes]
    etag: str


class _EncodedResponseCache:
    """In-memory pre-serialized & pre-gzipped HTTP response cache with ETag support."""

    def __init__(self, max_entries: int = 128, gzip_min_bytes: int = 1024):
        self._max_entries = max(16, int(max_entries))
        self._gzip_min_bytes = max(256, int(gzip_min_bytes))
        self._lock = threading.Lock()
        self._entries: dict[Tuple[Any, ...], _EncodedHttpEntry] = {}
        self._key_locks: dict[Tuple[Any, ...], threading.Lock] = {}

    def _get_key_lock(self, key: Tuple[Any, ...]) -> threading.Lock:
        with self._lock:
            lock = self._key_locks.get(key)
            if lock is None:
                if len(self._key_locks) > self._max_entries * 2:
                    self._key_locks.clear()
                lock = threading.Lock()
                self._key_locks[key] = lock
            return lock

    def get_or_build(
        self,
        key: Tuple[Any, ...],
        version_token: Tuple[Any, ...],
        ttl_sec: float,
        builder: Callable[[], Tuple[int, str, bytes]],
    ) -> _EncodedHttpEntry:
        now = time.monotonic()
        with self._lock:
            entry = self._entries.get(key)
            if (
                entry is not None
                and entry.version_token == version_token
                and (ttl_sec <= 0.0 or (now - entry.cached_at_mono) < ttl_sec)
            ):
                return entry

        key_lock = self._get_key_lock(key)
        with key_lock:
            now = time.monotonic()
            with self._lock:
                entry = self._entries.get(key)
                if (
                    entry is not None
                    and entry.version_token == version_token
                    and (ttl_sec <= 0.0 or (now - entry.cached_at_mono) < ttl_sec)
                ):
                    return entry

            status_code, media_type, raw_bytes = builder()
            gzip_bytes = (
                gzip.compress(raw_bytes, compresslevel=5)
                if len(raw_bytes) >= self._gzip_min_bytes
                else None
            )
            etag = f'W/"{hashlib.blake2b(raw_bytes, digest_size=12).hexdigest()}"'
            new_entry = _EncodedHttpEntry(
                version_token=version_token,
                cached_at_mono=time.monotonic(),
                status_code=status_code,
                media_type=media_type,
                raw_bytes=raw_bytes,
                gzip_bytes=gzip_bytes,
                etag=etag,
            )
            if status_code != 200:
                return new_entry
            with self._lock:
                if len(self._entries) >= self._max_entries:
                    # Evict oldest entry
                    oldest_key = min(self._entries, key=lambda k: self._entries[k].cached_at_mono)
                    self._entries.pop(oldest_key, None)
                self._entries[key] = new_entry
            return new_entry

    def clear(self) -> None:
        with self._lock:
            self._entries.clear()


def _encode_json_bytes(payload: Any) -> bytes:
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def _etag_matches(request: Request, etag: str) -> bool:
    raw = request.headers.get("if-none-match")
    if not raw:
        return False
    for candidate in raw.split(","):
        token = candidate.strip()
        if token == "*" or token == etag:
            return True
    return False


def _build_http_response(request: Request, entry: _EncodedHttpEntry) -> Response:
    if entry.status_code == 200 and _etag_matches(request, entry.etag):
        return Response(
            status_code=304,
            headers={"ETag": entry.etag, "Vary": "Accept-Encoding"},
        )
    accept_encoding = (request.headers.get("accept-encoding") or "").lower()
    if entry.gzip_bytes is not None and "gzip" in accept_encoding:
        return Response(
            content=entry.gzip_bytes,
            status_code=entry.status_code,
            media_type=entry.media_type,
            headers={
                "Content-Encoding": "gzip",
                "Vary": "Accept-Encoding",
                "ETag": entry.etag,
            },
        )
    return Response(
        content=entry.raw_bytes,
        status_code=entry.status_code,
        media_type=entry.media_type,
        headers={"ETag": entry.etag},
    )


def _start_rollup_background_backfill(db_path: str) -> None:
    def _worker() -> None:
        try:
            count = ensure_wallet_snapshot_rollups_backfilled(db_path)
            if count > 0:
                logging.getLogger(__name__).info(
                    "Background wallet snapshot rollup backfill completed for %s account(s)",
                    count,
                )
        except Exception as exc:  # noqa: BLE001
            logging.getLogger(__name__).warning(
                "Background wallet snapshot rollup backfill skipped: %s",
                exc,
            )

    threading.Thread(
        target=_worker,
        name="bubble-buster-rollup-backfill",
        daemon=True,
    ).start()


def create_app(config_path: Optional[str] = None) -> FastAPI:
    logger = logging.getLogger(__name__)
    static_root = (Path(__file__).resolve().parent / "app_static").resolve()
    templates_root = (Path(__file__).resolve().parent / "templates").resolve()
    static_root.mkdir(parents=True, exist_ok=True)
    response_cache = _EncodedResponseCache(max_entries=160)
    html_cache = _EncodedResponseCache(max_entries=32)

    @asynccontextmanager
    async def lifespan(app_instance: FastAPI):
        path = config_path or _default_config_path()
        app_instance.state.config_path = path
        app_instance.state.ctx = create_dashboard_context(path)
        _ensure_strategy_log_handler(app_instance.state.ctx.log_file)
        _start_rollup_background_backfill(app_instance.state.ctx.db_path)
        try:
            # Warm the full snapshot once before accepting requests. Later
            # refreshes run in the background and use the incremental log cache.
            app_instance.state.ctx.provider.refresh_accounts_summary_cache()
        except Exception as exc:  # noqa: BLE001
            logging.getLogger(__name__).warning(
                "Initial account summary cache warmup failed: %s",
                exc,
            )
        _start_summary_background_refresh(app_instance)
        _start_trade_stats_background_refresh(app_instance)
        _startup_background_service(app_instance, path)
        try:
            yield
        finally:
            _shutdown_summary_background_refresh(app_instance)
            _shutdown_trade_stats_background_refresh(app_instance)
            _shutdown_background_service(app_instance)
            response_cache.clear()
            html_cache.clear()
            app_instance.state.ctx.provider.close_read_connections()

    app = FastAPI(title="Bubble Buster Dashboard", version="1.1.0", lifespan=lifespan)
    app.add_middleware(GZipMiddleware, minimum_size=1024)
    app.mount("/static", StaticFiles(directory=str(static_root)), name="static")

    csp_header = (
        "default-src 'self'; "
        "script-src 'self'; "
        "style-src 'self' 'unsafe-inline'; "
        "style-src-elem 'self'; "
        "img-src 'self' data:; "
        "font-src 'self'; "
        "connect-src 'self'; "
        "object-src 'none'; "
        "base-uri 'self'; "
        "frame-ancestors 'self'; "
        "form-action 'none'"
    )

    svg_csp_header = "default-src 'none'; sandbox"

    @app.middleware("http")
    async def enforce_read_only_dashboard(request: Request, call_next):
        if request.method.upper() not in {"GET", "HEAD", "OPTIONS"}:
            return JSONResponse(
                status_code=405,
                content={"detail": "Dashboard is read-only"},
                headers={
                    "Allow": "GET, HEAD, OPTIONS",
                    "X-Content-Type-Options": "nosniff",
                    "X-Frame-Options": "SAMEORIGIN",
                    "Referrer-Policy": "same-origin",
                },
            )
        response = await call_next(request)
        response.headers.setdefault("X-Content-Type-Options", "nosniff")
        response.headers.setdefault("X-Frame-Options", "SAMEORIGIN")
        response.headers.setdefault("Referrer-Policy", "same-origin")
        content_type = (response.headers.get("content-type") or "").lower()
        if "text/html" in content_type:
            response.headers.setdefault("Content-Security-Policy", csp_header)
            response.headers["Cache-Control"] = "no-cache"
        elif "image/svg+xml" in content_type or request.url.path.endswith(".svg"):
            response.headers.setdefault("Content-Security-Policy", svg_csp_header)
        if request.url.path.startswith("/api/") or request.url.path == "/healthz":
            response.headers["Cache-Control"] = "no-store"
        elif request.url.path.startswith("/static/") and response.status_code in {200, 304}:
            if request.query_params.get("v"):
                response.headers["Cache-Control"] = "public, max-age=31536000, immutable"
            else:
                response.headers["Cache-Control"] = "public, max-age=604800, stale-while-revalidate=86400"
        return response

    def _require_known_account(ctx: DashboardRuntimeContext, account_id: str) -> None:
        known_accounts = set(ctx.provider.overview_account_ids or [])
        if known_accounts and account_id not in known_accounts:
            raise HTTPException(status_code=404, detail="Account not found")

    def _build_nav_accounts(ctx: DashboardRuntimeContext) -> list[dict[str, str]]:
        return sorted(
            (
                {"id": aid, "mode": ctx.provider.account_modes.get(aid, "full")}
                for aid in ctx.provider.overview_account_ids
                if str(ctx.provider.account_modes.get(aid, "full")).lower() != "loss_cut_only"
            ),
            key=lambda item: (1 if str(item["mode"]).lower() == "readonly" else 0, item["id"]),
        )

    @app.get("/favicon.ico", include_in_schema=False)
    def favicon():
        svg_path = static_root / "favicon.svg"
        if svg_path.exists():
            return FileResponse(
                svg_path,
                media_type="image/svg+xml",
                headers={"Cache-Control": "public, max-age=604800"},
            )
        return Response(status_code=204)

    @app.get("/", response_class=HTMLResponse)
    def overview_page(request: Request):
        ctx: DashboardRuntimeContext = request.app.state.ctx
        nav_accounts = _build_nav_accounts(ctx)
        version_token = (ctx.refresh_sec, ctx.entry_hour, ctx.entry_minute, ctx.portfolio_loss_cut_enabled, ctx.portfolio_loss_cut_pct)
        entry = html_cache.get_or_build(
            ("html", "overview"),
            version_token=version_token,
            ttl_sec=5.0,
            builder=lambda: (
                200,
                "text/html; charset=utf-8",
                render_accounts_overview_html(
                    ctx.refresh_sec,
                    entry_hour=ctx.entry_hour,
                    entry_minute=ctx.entry_minute,
                    portfolio_loss_cut_enabled=ctx.portfolio_loss_cut_enabled,
                    portfolio_loss_cut_pct=ctx.portfolio_loss_cut_pct,
                    portfolio_loss_cut_hour=ctx.portfolio_loss_cut_hour,
                    portfolio_loss_cut_minute=ctx.portfolio_loss_cut_minute,
                    nav_accounts=nav_accounts,
                ).encode("utf-8"),
            ),
        )
        return _build_http_response(request, entry)

    @app.get("/accounts/comparison/", response_class=HTMLResponse)
    def accounts_comparison_page(request: Request):
        comparison_page = templates_root / "account-comparison.html"
        if not comparison_page.exists():
            raise HTTPException(status_code=404, detail="accounts comparison page not found")
        ctx: DashboardRuntimeContext = request.app.state.ctx
        nav_accounts = _build_nav_accounts(ctx)
        entry = html_cache.get_or_build(
            ("html", "comparison"),
            version_token=(len(nav_accounts),),
            ttl_sec=5.0,
            builder=lambda: (
                200,
                "text/html; charset=utf-8",
                render_accounts_comparison_html(
                    static_dir=static_root,
                    nav_accounts=nav_accounts,
                    templates_dir=templates_root,
                ).encode("utf-8"),
            ),
        )
        return _build_http_response(request, entry)

    @app.get("/account/{account_id}/", response_class=HTMLResponse)
    def account_detail_page(
        request: Request,
        account_id: str,
    ):
        ctx: DashboardRuntimeContext = request.app.state.ctx
        _require_known_account(ctx, account_id)
        nav_accounts = _build_nav_accounts(ctx)
        entry = html_cache.get_or_build(
            ("html", "account", account_id),
            version_token=(ctx.refresh_sec, ctx.echarts_src, ctx.provider.account_modes.get(account_id, "full")),
            ttl_sec=5.0,
            builder=lambda: (
                200,
                "text/html; charset=utf-8",
                render_account_dashboard_html(
                    ctx.refresh_sec,
                    account_id=account_id,
                    echarts_src=ctx.echarts_src,
                    account_mode=ctx.provider.account_modes.get(account_id, "full"),
                    strategy_note=ctx.provider.account_strategy_notes.get(account_id, ""),
                    portfolio_loss_cut_enabled=ctx.portfolio_loss_cut_enabled,
                    portfolio_loss_cut_pct=ctx.portfolio_loss_cut_pct,
                    portfolio_loss_cut_hour=ctx.portfolio_loss_cut_hour,
                    portfolio_loss_cut_minute=ctx.portfolio_loss_cut_minute,
                    nav_accounts=nav_accounts,
                ).encode("utf-8"),
            ),
        )
        return _build_http_response(request, entry)

    def _json_or_db_error(payload: dict) -> JSONResponse:
        if payload.get("db_error"):
            return JSONResponse(status_code=503, content=payload)
        return JSONResponse(payload)

    def _service_info_tuple(request: Request) -> Tuple[bool, bool, Any]:
        service_state = getattr(request.app.state, "service_state", {}) or {}
        thread = service_state.get("thread")
        return (
            bool(service_state.get("enabled", False)),
            bool(service_state.get("running", False)) and bool(thread and thread.is_alive()),
            service_state.get("error"),
        )

    def _service_info_dict(info: Tuple[bool, bool, Any]) -> dict:
        return {"enabled": info[0], "running": info[1], "error": info[2]}

    def _encoded_json_builder(payload_fn: Callable[[], dict]) -> Callable[[], Tuple[int, str, bytes]]:
        def _build() -> Tuple[int, str, bytes]:
            payload = payload_fn()
            status = 503 if isinstance(payload, dict) and payload.get("db_error") else 200
            return status, "application/json", _encode_json_bytes(payload)

        return _build

    @app.get("/api/accounts/summary/fast")
    def accounts_summary_fast(request: Request):
        ctx: DashboardRuntimeContext = request.app.state.ctx
        try:
            if "cached_accounts_summary_fast" in ctx.provider.__dict__:
                return _json_or_db_error(ctx.provider.cached_accounts_summary_fast())
            rev = ctx.provider._accounts_summary_revision
            if rev > 0:
                entry = response_cache.get_or_build(
                    ("summary_fast",),
                    version_token=(rev,),
                    ttl_sec=0.0,
                    builder=_encoded_json_builder(ctx.provider.cached_accounts_summary_fast),
                )
                return _build_http_response(request, entry)
            return _json_or_db_error(ctx.provider.cached_accounts_summary_fast())
        except Exception as exc:  # noqa: BLE001
            logger.exception("fast accounts summary failed")
            raise HTTPException(status_code=500, detail="fast accounts summary failed") from exc

    @app.get("/api/accounts/summary/details")
    def accounts_summary_details(request: Request):
        ctx: DashboardRuntimeContext = request.app.state.ctx
        try:
            if "cached_accounts_summary_details" in ctx.provider.__dict__:
                return _json_or_db_error(ctx.provider.cached_accounts_summary_details())
            rev = ctx.provider._accounts_summary_revision
            if rev > 0:
                entry = response_cache.get_or_build(
                    ("summary_details",),
                    version_token=(rev,),
                    ttl_sec=0.0,
                    builder=_encoded_json_builder(ctx.provider.cached_accounts_summary_details),
                )
                return _build_http_response(request, entry)
            return _json_or_db_error(ctx.provider.cached_accounts_summary_details())
        except Exception as exc:  # noqa: BLE001
            logger.exception("account summary details failed")
            raise HTTPException(status_code=500, detail="account summary details failed") from exc

    @app.get("/api/accounts/summary")
    def accounts_summary(request: Request):
        ctx: DashboardRuntimeContext = request.app.state.ctx
        try:
            if "cached_accounts_summary" in ctx.provider.__dict__:
                return _json_or_db_error(ctx.provider.cached_accounts_summary())
            rev = ctx.provider._accounts_summary_revision
            if rev > 0:
                entry = response_cache.get_or_build(
                    ("summary_full",),
                    version_token=(rev,),
                    ttl_sec=0.0,
                    builder=_encoded_json_builder(ctx.provider.cached_accounts_summary),
                )
                return _build_http_response(request, entry)
            return _json_or_db_error(ctx.provider.cached_accounts_summary())
        except Exception as exc:  # noqa: BLE001
            logger.exception("accounts summary failed")
            raise HTTPException(status_code=500, detail="accounts summary failed") from exc

    @app.get("/api/accounts/equity-comparison")
    def accounts_equity_comparison(
        request: Request,
        window_hours: Optional[float] = Query(default=168.0, gt=0.0, le=8784.0),
        curve_points: int = Query(default=600, ge=100, le=5000),
        all_time: bool = Query(default=False),
        include_events: bool = Query(default=True),
    ):
        ctx: DashboardRuntimeContext = request.app.state.ctx
        try:
            effective_window = None if all_time else window_hours
            # Event-bearing responses retain the existing short TTL. Logging
            # the HTTP request itself must not invalidate the next request.
            db_ver = (
                ctx.provider.db_version_token() if include_events
                else ctx.provider.comparison_version_token(False)
            )
            entry = response_cache.get_or_build(
                ("equity_comparison", effective_window, curve_points, include_events),
                version_token=(db_ver,),
                ttl_sec=15.0,
                builder=_encoded_json_builder(
                    lambda: ctx.provider.accounts_equity_comparison(
                        window_hours=effective_window,
                        curve_points=curve_points,
                        include_events=include_events,
                    )
                ),
            )
            return _build_http_response(request, entry)
        except Exception as exc:  # noqa: BLE001
            logger.exception("accounts equity comparison failed")
            raise HTTPException(status_code=500, detail="accounts equity comparison failed") from exc

    @app.get("/api/account/{account_id}/snapshot")
    def account_snapshot(
        request: Request,
        account_id: str,
        log_lines: int = Query(default=80, ge=0, le=300),
        window_hours: Optional[float] = Query(default=24.0, gt=0.0, le=8784.0),
        curve_points: Optional[int] = Query(default=None, ge=100, le=5000),
    ):
        ctx: DashboardRuntimeContext = request.app.state.ctx
        _require_known_account(ctx, account_id)
        try:
            svc_info = _service_info_tuple(request)
            db_ver = ctx.provider.db_version_token()

            def _build() -> dict:
                payload = ctx.provider.snapshot(
                    log_lines=log_lines,
                    window_hours=window_hours,
                    curve_points=curve_points,
                    account_id=account_id,
                )
                payload["account_id"] = account_id
                payload["service"] = _service_info_dict(svc_info)
                return payload

            entry = response_cache.get_or_build(
                ("account_snapshot", account_id, log_lines, window_hours, curve_points),
                version_token=(db_ver, svc_info),
                ttl_sec=3.0,
                builder=_encoded_json_builder(_build),
            )
            return _build_http_response(request, entry)
        except Exception as exc:  # noqa: BLE001
            logger.exception("account snapshot failed for %s", account_id)
            raise HTTPException(status_code=500, detail="account snapshot failed") from exc

    @app.get("/api/account/{account_id}/core")
    def account_core(
        request: Request,
        account_id: str,
        window_hours: Optional[float] = Query(default=24.0, gt=0.0, le=8784.0),
        curve_points: Optional[int] = Query(default=None, ge=100, le=5000),
    ):
        ctx: DashboardRuntimeContext = request.app.state.ctx
        _require_known_account(ctx, account_id)
        try:
            svc_info = _service_info_tuple(request)
            db_ver = ctx.provider.db_version_token()

            def _build() -> dict:
                payload = ctx.provider.snapshot(
                    log_lines=0,
                    window_hours=window_hours,
                    curve_points=curve_points,
                    account_id=account_id,
                    include_details=False,
                    include_log=False,
                    include_curves=False,
                    include_balance_curve=False,
                    include_trade_stats=True,
                )
                payload = _strip_curve_payload(payload)
                payload["account_id"] = account_id
                payload["service"] = _service_info_dict(svc_info)
                return payload

            entry = response_cache.get_or_build(
                ("account_core", account_id, window_hours, curve_points),
                version_token=(db_ver, svc_info),
                ttl_sec=5.0,
                builder=_encoded_json_builder(_build),
            )
            return _build_http_response(request, entry)
        except Exception as exc:  # noqa: BLE001
            logger.exception("account core failed for %s", account_id)
            raise HTTPException(status_code=500, detail="account core failed") from exc

    def _build_account_curve_payload(
        ctx: DashboardRuntimeContext,
        account_id: str,
        *,
        window_hours: Optional[float],
        curve_points: Optional[int],
        curve_type: Optional[Literal["strategy", "balance", "both"]],
    ) -> dict:
        include_strategy_curve = curve_type in (None, "strategy", "both")
        include_balance_curve = curve_type in (None, "balance", "both")
        payload = ctx.provider.snapshot(
            log_lines=0,
            window_hours=window_hours,
            curve_points=curve_points,
            account_id=account_id,
            include_details=False,
            include_log=False,
            include_curves=True,
            include_strategy_curve=include_strategy_curve,
            include_balance_curve=include_balance_curve,
            include_trade_stats=False,
        )
        if (
            ctx.provider.account_modes.get(account_id, "full") == "readonly"
            and curve_type in (None, "balance", "both")
        ):
            balance_curve = payload.get("balance_curve") or []
            if balance_curve:
                try:
                    latest_at = datetime.fromisoformat(
                        str(balance_curve[-1].get("t") or "")
                    )
                    if latest_at.tzinfo is None:
                        latest_at = latest_at.replace(tzinfo=timezone.utc)
                    latest_local = latest_at.astimezone(ctx.provider.local_tz)
                    cycle_start_local = latest_local.replace(
                        hour=ctx.portfolio_loss_cut_hour,
                        minute=ctx.portfolio_loss_cut_minute,
                        second=0,
                        microsecond=0,
                    )
                    if latest_local < cycle_start_local:
                        cycle_start_local -= timedelta(days=1)
                    payload["balance_curve_cycle_baseline"] = (
                        ctx.provider.get_wallet_snapshot_at_or_after(
                            account_id,
                            cycle_start_local.astimezone(timezone.utc).isoformat(),
                        )
                    )
                except ValueError:
                    payload["balance_curve_cycle_baseline"] = None
        payload["account_id"] = account_id
        payload["curve_type"] = curve_type or "both"
        return payload

    @app.get("/api/accounts/curves")
    def accounts_curves_batch(
        request: Request,
        window_hours: Optional[float] = Query(default=24.0, gt=0.0, le=8784.0),
        curve_points: Optional[int] = Query(default=160, ge=100, le=5000),
        accounts: Optional[str] = Query(default=None),
    ):
        ctx: DashboardRuntimeContext = request.app.state.ctx
        try:
            configured = [
                aid
                for aid in (ctx.provider.overview_account_ids or [])
                if str(ctx.provider.account_modes.get(aid, "full")).lower() != "loss_cut_only"
            ]
            if accounts:
                requested = [x.strip() for x in accounts.split(",") if x.strip()]
                known = set(ctx.provider.overview_account_ids or [])
                target_ids = [aid for aid in requested if not known or aid in known]
            else:
                target_ids = configured
            db_ver = ctx.provider.db_version_token()

            def _build() -> Tuple[int, str, bytes]:
                curves = {
                    aid: _build_account_curve_payload(
                        ctx,
                        aid,
                        window_hours=window_hours,
                        curve_points=curve_points,
                        curve_type="balance",
                    )
                    for aid in target_ids
                }
                if any(isinstance(item, dict) and item.get("db_error") for item in curves.values()):
                    return 503, "application/json", _encode_json_bytes({"curves": curves, "db_error": "database error"})
                return 200, "application/json", _encode_json_bytes({"curves": curves})

            entry = response_cache.get_or_build(
                ("accounts_curves", tuple(target_ids), window_hours, curve_points),
                version_token=(db_ver,),
                ttl_sec=15.0,
                builder=_build,
            )
            return _build_http_response(request, entry)
        except Exception as exc:  # noqa: BLE001
            logger.exception("accounts curves batch failed")
            raise HTTPException(status_code=500, detail="accounts curves batch failed") from exc

    @app.get("/api/account/{account_id}/curve")
    def account_curve(
        request: Request,
        account_id: str,
        window_hours: Optional[float] = Query(default=24.0, gt=0.0, le=8784.0),
        curve_points: Optional[int] = Query(default=None, ge=100, le=5000),
        curve_type: Optional[Literal["strategy", "balance", "both"]] = Query(default=None),
    ):
        ctx: DashboardRuntimeContext = request.app.state.ctx
        _require_known_account(ctx, account_id)
        try:
            db_ver = ctx.provider.db_version_token()
            entry = response_cache.get_or_build(
                ("account_curve", account_id, window_hours, curve_points, curve_type),
                version_token=(db_ver,),
                ttl_sec=15.0,
                builder=_encoded_json_builder(
                    lambda: _build_account_curve_payload(
                        ctx,
                        account_id,
                        window_hours=window_hours,
                        curve_points=curve_points,
                        curve_type=curve_type,
                    )
                ),
            )
            return _build_http_response(request, entry)
        except Exception as exc:  # noqa: BLE001
            logger.exception("account curve failed for %s", account_id)
            raise HTTPException(status_code=500, detail="account curve failed") from exc

    @app.get("/api/account/{account_id}/details")
    def account_details(
        request: Request,
        account_id: str,
        log_lines: int = Query(default=80, ge=0, le=300),
    ):
        ctx: DashboardRuntimeContext = request.app.state.ctx
        _require_known_account(ctx, account_id)
        try:
            db_ver = ctx.provider.db_version_token()

            def _build() -> dict:
                payload = ctx.provider.snapshot(
                    log_lines=log_lines,
                    window_hours=None,
                    curve_points=100,
                    account_id=account_id,
                    include_details=True,
                    include_log=True,
                    include_curves=False,
                )
                payload["account_id"] = account_id
                return payload

            entry = response_cache.get_or_build(
                ("account_details", account_id, log_lines),
                version_token=(db_ver,),
                ttl_sec=3.0,
                builder=_encoded_json_builder(_build),
            )
            return _build_http_response(request, entry)
        except Exception as exc:  # noqa: BLE001
            logger.exception("account details failed for %s", account_id)
            raise HTTPException(status_code=500, detail="account details failed") from exc

    @app.get("/api/runtime/settings")
    def runtime_settings(request: Request):
        try:
            return _runtime_entry_catchup_state(request.app)
        except Exception as exc:  # noqa: BLE001
            logger.exception("runtime settings read failed")
            raise HTTPException(status_code=500, detail="runtime settings read failed") from exc

    @app.get("/healthz")
    def healthz(request: Request):
        service_state = getattr(request.app.state, "service_state", {}) or {}
        thread = service_state.get("thread")
        service = service_state.get("service")
        running = bool(service_state.get("running", False)) and bool(thread and thread.is_alive())
        last_cycle_completed_at = getattr(service, "last_cycle_completed_at_utc", None) if service else None
        last_cycle_duration = getattr(service, "last_cycle_duration_sec", None) if service else None
        return {
            "ok": True,
            "service_enabled": bool(service_state.get("enabled", False)),
            "service_running": running,
            "service_error": service_state.get("error"),
            "last_cycle_completed_at_utc": last_cycle_completed_at,
            "last_cycle_duration_sec": last_cycle_duration,
        }

    return app


app = create_app()
