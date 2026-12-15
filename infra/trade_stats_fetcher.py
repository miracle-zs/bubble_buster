"""只读账户交易统计获取模块。

为 readonly 模式账户从 Binance API 获取交易统计数据。
"""
import logging
import threading
from contextlib import nullcontext
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

from infra.binance_futures_client import BinanceFuturesClient
from infra.protocols import TradeStatsStoreProtocol

LOGGER = logging.getLogger(__name__)

_USER_TRADES_MAX_WINDOW_MS = 7 * 24 * 60 * 60 * 1000 - 1
_USER_TRADES_TIME_PADDING_MS = 1000
_INCOME_BACKFILL_MAX_PAGES = 500
_INCOME_BACKFILL_FLUSH_PAGES = 10


def _income_page_fingerprint(rows: List[Dict[str, Any]]) -> Optional[tuple]:
    if not rows:
        return None
    first = rows[0]
    last = rows[-1]
    return (
        len(rows),
        first.get("tranId"),
        first.get("tradeId"),
        first.get("time"),
        first.get("incomeType"),
        first.get("symbol"),
        last.get("tranId"),
        last.get("tradeId"),
        last.get("time"),
        last.get("incomeType"),
        last.get("symbol"),
    )


def _max_income_time_ms(rows: List[Dict[str, Any]], fallback: int) -> int:
    max_ms = 0
    for row in rows:
        try:
            event_ms = int(row.get("time") or 0)
        except (TypeError, ValueError):
            continue
        if event_ms > max_ms:
            max_ms = event_ms
    return max_ms if max_ms > 0 else fallback


def _merge_realized_symbol_windows(
    symbol_windows: Dict[str, tuple[int, int]],
    inserted_rows: List[Dict[str, Any]],
    *,
    min_start_ms: int,
    max_end_ms: int,
) -> List[Dict[str, Any]]:
    new_realized = [
        row
        for row in inserted_rows
        if str(row.get("incomeType") or "").strip().upper() == "REALIZED_PNL"
        and str(row.get("symbol") or "").strip()
    ]
    for row in new_realized:
        symbol = str(row.get("symbol") or "").strip().upper()
        try:
            event_ms = int(row.get("time") or 0)
        except (TypeError, ValueError):
            continue
        if event_ms <= 0:
            continue
        window = (
            max(min_start_ms, event_ms - _USER_TRADES_TIME_PADDING_MS),
            min(max_end_ms, event_ms + _USER_TRADES_TIME_PADDING_MS),
        )
        previous = symbol_windows.get(symbol)
        symbol_windows[symbol] = (
            min(previous[0], window[0]),
            max(previous[1], window[1]),
        ) if previous is not None else window
    return new_realized


@dataclass(frozen=True)
class TradeStats:
    """交易统计数据，total_trades 按已完成平仓订单计数。"""
    total_realized_pnl: float
    total_trades: int
    win_count: int
    loss_count: int
    win_rate_pct: float
    gross_profit: float
    gross_loss: float
    profit_factor: Optional[float]
    avg_win: float
    avg_loss: float
    last_updated_utc: str
    # Keep exchange gross realized PnL separate from the net figure shown on
    # the readonly dashboard card.
    net_realized_pnl: float = 0.0
    commission_usdt: float = 0.0
    funding_fee_usdt: float = 0.0


class TradeStatsFetcher:
    """从 Binance API 获取交易统计。"""

    def __init__(
        self,
        client: BinanceFuturesClient,
        store: TradeStatsStoreProtocol,
        overlap_minutes: int = 20,
    ):
        if store is None:
            raise ValueError("store is required for TradeStatsFetcher")
        self.client = client
        self.store = store
        self.overlap_minutes = min(30, max(10, int(overlap_minutes)))
        self._cache: Dict[str, Optional[TradeStats]] = {}
        self._cache_lock = threading.RLock()
        self._inflight: Dict[str, threading.Event] = {}

    @staticmethod
    def _cache_key(account_id: str, lookback_days: int) -> str:
        return f"{account_id}:{lookback_days}"

    def get_cached_stats(
        self,
        *,
        account_id: str,
        lookback_days: int = 30,
    ) -> Optional[TradeStats]:
        """Return the latest cached value without making a network request."""
        cache_key = self._cache_key(account_id, lookback_days)
        with self._cache_lock:
            if cache_key in self._cache:
                return self._cache[cache_key]
        state = self.store.get_cursor_state("readonly_trade_stats_cursor_v2") or {}
        if not state.get("bootstrapped"):
            return None
        updated_at = str(state.get("updated_at_utc") or "").strip() or None
        stats = self._calculate_stats_from_store(
            lookback_days=lookback_days,
            last_updated_utc=updated_at,
        )
        with self._cache_lock:
            self._cache.setdefault(cache_key, stats)
            return self._cache[cache_key]

    def refresh_stats(
        self,
        *,
        account_id: str,
        lookback_days: int = 30,
    ) -> Optional[TradeStats]:
        """Refresh a cache entry, sharing one in-flight API call per key."""
        cache_key = self._cache_key(account_id, lookback_days)
        with self._cache_lock:
            refresh_event = self._inflight.get(cache_key)
            previous_stats = self._cache.get(cache_key)
            if refresh_event is None:
                refresh_event = threading.Event()
                self._inflight[cache_key] = refresh_event
                is_owner = True
            else:
                is_owner = False

        if not is_owner:
            refresh_event.wait()
            with self._cache_lock:
                return self._cache.get(cache_key)

        stats: Optional[TradeStats] = None
        try:
            self._sync_incremental(lookback_days=lookback_days)
            stats = self._calculate_stats_from_store(lookback_days=lookback_days)
            return stats
        except Exception as exc:  # noqa: BLE001
            LOGGER.warning("Failed to fetch trade stats for account=%s: %s", account_id, exc)
            # Keep the last good snapshot available to the homepage after a
            # transient Binance error such as -1003.
            stats = previous_stats
            return stats
        finally:
            with self._cache_lock:
                self._cache[cache_key] = stats
                self._inflight.pop(cache_key, None)
                refresh_event.set()

    def _fetch_user_trades(
        self,
        *,
        symbol_windows: Dict[str, tuple[int, int]],
        limit: int = 1000,
    ) -> List[Dict[str, Any]]:
        """Fetch user trades around realized income events in 7-day windows."""
        trades: List[Dict[str, Any]] = []
        seen_keys = set()
        page_limit = max(1, min(1000, int(limit)))

        for symbol, (symbol_start_ms, symbol_end_ms) in sorted(symbol_windows.items()):
            window_start_ms = symbol_start_ms
            while window_start_ms <= symbol_end_ms:
                window_end_ms = min(window_start_ms + _USER_TRADES_MAX_WINDOW_MS, symbol_end_ms)
                page_records = self.client.get_user_trades(
                    symbol=symbol,
                    start_time=window_start_ms,
                    end_time=window_end_ms,
                    limit=page_limit,
                )

                page_count = 0
                while page_records:
                    page_count += 1
                    reached_window_end = False
                    for record in page_records:
                        raw_time = record.get("time")
                        try:
                            trade_time_ms = int(raw_time) if raw_time is not None else None
                        except (TypeError, ValueError):
                            trade_time_ms = None
                        if trade_time_ms is not None and trade_time_ms > window_end_ms:
                            reached_window_end = True
                            break

                        key = (
                            symbol,
                            record.get("id"),
                            record.get("orderId"),
                            record.get("time"),
                            record.get("realizedPnl"),
                        )
                        if key in seen_keys:
                            continue
                        seen_keys.add(key)
                        trades.append(record)

                    if reached_window_end or len(page_records) < page_limit:
                        break
                    if page_count >= 100:
                        LOGGER.warning(
                            "User trade history pagination reached max_pages for symbol=%s window_start=%s; "
                            "stats may be partial",
                            symbol,
                            window_start_ms,
                        )
                        break

                    trade_ids = []
                    for record in page_records:
                        try:
                            trade_ids.append(int(record["id"]))
                        except (KeyError, TypeError, ValueError):
                            continue
                    if not trade_ids:
                        LOGGER.warning(
                            "User trade history page has no usable trade id for symbol=%s window_start=%s; "
                            "stats may be partial",
                            symbol,
                            window_start_ms,
                        )
                        break
                    next_from_id = max(trade_ids) + 1
                    page_records = self.client.get_user_trades(
                        symbol=symbol,
                        from_id=next_from_id,
                        limit=page_limit,
                    )

                window_start_ms = window_end_ms + 1

        return trades

    def _sync_incremental(self, *, lookback_days: int) -> Dict[str, int]:
        now = datetime.now(timezone.utc)
        now_ms = int(now.timestamp() * 1000)
        lookback_ms = max(1, int(lookback_days)) * 24 * 60 * 60 * 1000
        overlap_ms = self.overlap_minutes * 60 * 1000
        min_lookback_ms = max(0, now_ms - lookback_ms)
        state = self.store.get_cursor_state("readonly_trade_stats_cursor_v2") or {}
        bootstrapped = bool(state.get("bootstrapped"))
        try:
            cursor_ms = int(state.get("income_cursor_ms") or 0)
        except (TypeError, ValueError):
            cursor_ms = 0
        draining_full_page = bool(state.get("income_draining_full_page"))

        income_requests = 0
        total_inserted_income = 0
        total_new_realized = 0
        trades_inserted = 0
        last_income_rows = 0
        trade_requests_before = len(getattr(self.client, "trade_calls", []))
        background_scope = getattr(self.client, "background_requests", None)
        scope = background_scope() if callable(background_scope) else nullcontext()

        if bootstrapped:
            if draining_full_page:
                try:
                    start_ms = int(state.get("income_drain_start_ms") or cursor_ms or 0)
                    request_end_ms = int(state.get("income_drain_end_ms") or now_ms)
                    request_page = max(1, int(state.get("income_drain_page") or 1))
                except (TypeError, ValueError):
                    start_ms = max(0, cursor_ms - overlap_ms) if cursor_ms > 0 else min_lookback_ms
                    request_end_ms = now_ms
                    request_page = 1
                    draining_full_page = False
            elif cursor_ms > 0:
                start_ms = max(0, cursor_ms - overlap_ms)
                request_end_ms = now_ms
                request_page = 1
            else:
                start_ms = min_lookback_ms
                request_end_ms = now_ms
                request_page = 1

            prev_drain_fp = state.get("income_drain_fingerprint")
            with scope:
                all_rows = self.client.get_income_history(
                    symbol=None,
                    income_type=None,
                    start_time=start_ms,
                    end_time=request_end_ms,
                    page=request_page,
                    limit=1000,
                )
                income_requests = 1
                cur_fp = _income_page_fingerprint(all_rows)
                if (
                    draining_full_page
                    and request_page > 1
                    and prev_drain_fp is not None
                    and cur_fp is not None
                    and list(cur_fp) == list(prev_drain_fp)
                ):
                    # Binance /fapi/v1/income ignores `page` when startTime/endTime are set.
                    # Advance startTime using the last observed timestamp to drain forward.
                    max_t = _max_income_time_ms(all_rows, start_ms)
                    start_ms = max_t if max_t > start_ms else start_ms + 1
                    request_page = 1
                    all_rows = self.client.get_income_history(
                        symbol=None,
                        income_type=None,
                        start_time=start_ms,
                        end_time=request_end_ms,
                        page=1,
                        limit=1000,
                    )
                    income_requests += 1
                    cur_fp = _income_page_fingerprint(all_rows)

                inserted_rows = self.store.add_binance_income_records(all_rows)
                total_inserted_income = len(inserted_rows)
                symbol_windows: Dict[str, tuple[int, int]] = {}
                new_realized = _merge_realized_symbol_windows(
                    symbol_windows,
                    inserted_rows,
                    min_start_ms=start_ms,
                    max_end_ms=request_end_ms,
                )
                total_new_realized = len(new_realized)
                user_trades = self._fetch_user_trades(symbol_windows=symbol_windows) if symbol_windows else []
                trades_inserted = self.store.add_binance_user_trades(user_trades)

            last_income_rows = len(all_rows)
            complete_interval = (not all_rows) or len(all_rows) < 1000
            next_cursor_ms = request_end_ms if complete_interval else cursor_ms
            self.store.save_cursor_state(
                "readonly_trade_stats_cursor_v2",
                {
                    "bootstrapped": True,
                    "income_cursor_ms": int(next_cursor_ms),
                    "income_draining_full_page": not complete_interval,
                    "income_drain_start_ms": int(start_ms) if not complete_interval else None,
                    "income_drain_end_ms": int(request_end_ms) if not complete_interval else None,
                    "income_drain_page": int(request_page + 1) if not complete_interval else None,
                    "income_drain_fingerprint": list(cur_fp) if (not complete_interval and cur_fp is not None) else None,
                    "last_request_start_ms": int(start_ms),
                    "last_request_end_ms": int(request_end_ms),
                    "last_request_page": int(request_page),
                    "last_income_rows": last_income_rows,
                    "last_new_realized_rows": total_new_realized,
                    "updated_at_utc": now.replace(microsecond=0).isoformat(),
                },
            )
        else:
            try:
                saved_backfill_ms = int(state.get("backfill_cursor_ms") or 0)
            except (TypeError, ValueError):
                saved_backfill_ms = 0
            cur_start_ms = (
                saved_backfill_ms
                if saved_backfill_ms > min_lookback_ms and saved_backfill_ms < now_ms
                else min_lookback_ms
            )
            request_end_ms = now_ms
            cur_page = 1
            page_supported: Optional[bool] = None
            prev_fp: Optional[tuple] = None
            prev_max_ms = cur_start_ms
            symbol_windows = {}
            pages_since_checkpoint = 0

            with scope:
                for page_no in range(1, _INCOME_BACKFILL_MAX_PAGES + 1):
                    rows = self.client.get_income_history(
                        symbol=None,
                        income_type=None,
                        start_time=cur_start_ms,
                        end_time=request_end_ms,
                        page=cur_page,
                        limit=1000,
                    )
                    income_requests += 1
                    if not rows:
                        break
                    cur_fp = _income_page_fingerprint(rows)
                    if cur_page > 1 and prev_fp is not None and cur_fp == prev_fp:
                        # Client ignored `page` and returned the exact same slice.
                        # Switch permanently to startTime-cursor pagination for this backfill.
                        page_supported = False
                        cur_page = 1
                        cur_start_ms = prev_max_ms if prev_max_ms > cur_start_ms else cur_start_ms + 1
                        continue
                    if cur_page > 1 and page_supported is None:
                        page_supported = True

                    inserted_rows = self.store.add_binance_income_records(rows)
                    total_inserted_income += len(inserted_rows)
                    new_realized = _merge_realized_symbol_windows(
                        symbol_windows,
                        inserted_rows,
                        min_start_ms=min_lookback_ms,
                        max_end_ms=request_end_ms,
                    )
                    total_new_realized += len(new_realized)
                    last_income_rows = len(rows)
                    max_t = _max_income_time_ms(rows, cur_start_ms)
                    pages_since_checkpoint += 1

                    if len(rows) < 1000:
                        break

                    if pages_since_checkpoint >= _INCOME_BACKFILL_FLUSH_PAGES:
                        if symbol_windows:
                            chunk_trades = self._fetch_user_trades(symbol_windows=symbol_windows)
                            trades_inserted += self.store.add_binance_user_trades(chunk_trades)
                            symbol_windows.clear()
                        self.store.save_cursor_state(
                            "readonly_trade_stats_cursor_v2",
                            {
                                "bootstrapped": False,
                                "backfill_cursor_ms": int(max_t),
                                "last_request_start_ms": int(cur_start_ms),
                                "last_request_end_ms": int(request_end_ms),
                                "last_income_rows": last_income_rows,
                                "updated_at_utc": datetime.now(timezone.utc).replace(microsecond=0).isoformat(),
                            },
                        )
                        pages_since_checkpoint = 0
                        LOGGER.info(
                            "Readonly trade stats backfill progress account=%s pages=%s income_inserted=%s cursor_ms=%s",
                            self.store.account_id,
                            page_no,
                            total_inserted_income,
                            max_t,
                        )

                    prev_fp = cur_fp
                    prev_max_ms = max_t
                    if page_supported is None or page_supported is True:
                        cur_page += 1
                    else:
                        cur_page = 1
                        cur_start_ms = max_t if max_t > cur_start_ms else cur_start_ms + 1
                else:
                    raise RuntimeError(f"readonly income backfill exceeded {_INCOME_BACKFILL_MAX_PAGES} pages")

                if symbol_windows:
                    user_trades = self._fetch_user_trades(symbol_windows=symbol_windows)
                    trades_inserted += self.store.add_binance_user_trades(user_trades)

            self.store.save_cursor_state(
                "readonly_trade_stats_cursor_v2",
                {
                    "bootstrapped": True,
                    "income_cursor_ms": int(request_end_ms),
                    "income_draining_full_page": False,
                    "income_drain_start_ms": None,
                    "income_drain_end_ms": None,
                    "income_drain_page": None,
                    "income_drain_fingerprint": None,
                    "backfill_cursor_ms": None,
                    "last_request_start_ms": int(cur_start_ms),
                    "last_request_end_ms": int(request_end_ms),
                    "last_request_page": int(cur_page),
                    "last_income_rows": last_income_rows,
                    "last_new_realized_rows": total_new_realized,
                    "updated_at_utc": datetime.now(timezone.utc).replace(microsecond=0).isoformat(),
                },
            )

        trade_requests_after = len(getattr(self.client, "trade_calls", []))
        self.store.prune_binance_trade_ledger(min_lookback_ms)
        return {
            "income_inserted": total_inserted_income,
            "trades_inserted": int(trades_inserted),
            "income_requests": income_requests,
            "trade_requests": max(0, trade_requests_after - trade_requests_before),
        }

    def _calculate_stats_from_store(
        self,
        *,
        lookback_days: int,
        last_updated_utc: Optional[str] = None,
    ) -> TradeStats:
        end_time = datetime.now(timezone.utc)
        start_time_ms = int((end_time - timedelta(days=max(1, lookback_days))).timestamp() * 1000)
        income_rows = self.store.load_binance_income_records(start_time_ms)
        trade_rows = self.store.load_binance_user_trades(start_time_ms)

        realized_rows = [row for row in income_rows if str(row.get("income_type") or "").upper() == "REALIZED_PNL"]
        commission_usdt = sum(
            float(row.get("income") or 0.0)
            for row in income_rows
            if str(row.get("income_type") or "").upper() == "COMMISSION"
        )
        funding_fee_usdt = sum(
            float(row.get("income") or 0.0)
            for row in income_rows
            if str(row.get("income_type") or "").upper() == "FUNDING_FEE"
        )

        order_by_trade = {
            (str(row.get("symbol") or "").upper(), str(row.get("trade_id") or "")): str(row.get("order_id") or "")
            for row in trade_rows
            if row.get("trade_id") is not None and row.get("order_id") is not None
        }
        order_pnl: Dict[tuple[str, str], float] = {}
        for row in realized_rows:
            symbol = str(row.get("symbol") or "").upper()
            trade_id = str(row.get("trade_id") or "")
            order_id = order_by_trade.get((symbol, trade_id))
            key = (symbol, order_id) if order_id else (symbol, f"income:{row.get('unique_key')}")
            order_pnl[key] = order_pnl.get(key, 0.0) + float(row.get("income") or 0.0)

        pnl_values = list(order_pnl.values())
        gross_profit = sum(value for value in pnl_values if value > 0)
        gross_loss = sum(abs(value) for value in pnl_values if value < 0)
        win_count = sum(1 for value in pnl_values if value > 0)
        loss_count = sum(1 for value in pnl_values if value < 0)
        total_trades = len(pnl_values)
        total_realized_pnl = sum(pnl_values)
        profit_factor = gross_profit / gross_loss if gross_loss > 0 else None
        return TradeStats(
            total_realized_pnl=round(total_realized_pnl, 8),
            total_trades=total_trades,
            win_count=win_count,
            loss_count=loss_count,
            win_rate_pct=round((win_count / total_trades * 100.0) if total_trades else 0.0, 4),
            gross_profit=round(gross_profit, 8),
            gross_loss=round(gross_loss, 8),
            profit_factor=round(profit_factor, 4) if profit_factor is not None else None,
            avg_win=round(gross_profit / win_count, 8) if win_count else 0.0,
            avg_loss=round(gross_loss / loss_count, 8) if loss_count else 0.0,
            last_updated_utc=last_updated_utc or end_time.replace(microsecond=0).isoformat(),
            net_realized_pnl=round(total_realized_pnl + commission_usdt + funding_fee_usdt, 8),
            commission_usdt=round(commission_usdt, 8),
            funding_fee_usdt=round(funding_fee_usdt, 8),
        )
