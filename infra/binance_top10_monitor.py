import configparser
import json
import logging
import os
import threading
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from functools import wraps
from typing import Any, Dict, List, Optional
from urllib.parse import urlparse

import requests
from requests.adapters import HTTPAdapter

from infra.binance_rate_limit import (
    BinanceRateLimitCoordinator,
    BinanceRateLimitTriggered,
)

# Configure logging for standalone usage.
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

BINANCE_API_BASE = "https://fapi.binance.com"
SERVERCHAN_API = "https://sctapi.ftqq.com/{SERVERCHAN_SENDKEY}.send"
DEFAULT_CONFIG_PATH = os.path.join(os.path.dirname(__file__), 'config.ini')


def _load_legacy_settings(config_path: str = DEFAULT_CONFIG_PATH) -> Dict[str, Any]:
    """Loads legacy [Settings] from config.ini in a best-effort way.

    This keeps the original script backward-compatible while allowing safe imports
    from other modules even when config.ini does not exist.
    """
    parser = configparser.ConfigParser()
    parser.read(config_path)

    section = parser['Settings'] if parser.has_section('Settings') else {}

    def _get_str(name: str, default: str = "") -> str:
        value = section.get(name, default) if isinstance(section, dict) else section.get(name, fallback=default)
        return value.strip() if isinstance(value, str) else default

    def _get_float(name: str, default: float = 0.0) -> float:
        raw = _get_str(name, str(default))
        try:
            return float(raw)
        except (TypeError, ValueError):
            return default

    http_proxy = _get_str('HTTP_PROXY', "")
    https_proxy = _get_str('HTTPS_PROXY', "")

    return {
        'SERVERCHAN_SENDKEY': _get_str('SERVERCHAN_SENDKEY', ""),
        'VOLUME_THRESHOLD': _get_float('VOLUME_THRESHOLD', 0.0),
        'HTTP_PROXY': http_proxy,
        'HTTPS_PROXY': https_proxy,
        'PROXIES': {
            'http': http_proxy,
            'https': https_proxy,
        } if http_proxy and https_proxy else None,
    }


LEGACY_SETTINGS = _load_legacy_settings()
SERVERCHAN_SENDKEY = LEGACY_SETTINGS['SERVERCHAN_SENDKEY']
VOLUME_THRESHOLD = LEGACY_SETTINGS['VOLUME_THRESHOLD']
PROXIES = LEGACY_SETTINGS['PROXIES']


class MarketDataUnavailableError(RuntimeError):
    """Raised when a required ranking data source is unavailable."""


class ApiWeightLimiter:
    """Thread-safe weight limiter using a rolling 60-second window."""

    def __init__(self, max_weight_per_minute: int, min_request_interval_ms: int = 0):
        self.max_weight_per_minute = max(1, int(max_weight_per_minute))
        self.min_request_interval_sec = max(0.0, float(min_request_interval_ms) / 1000.0)
        self._events: deque = deque()
        self._weight_sum = 0
        self._last_request_ts = 0.0
        self._lock = threading.Lock()

    def _prune(self, now_mono: float) -> None:
        cutoff = now_mono - 60.0
        while self._events and self._events[0][0] <= cutoff:
            _, weight = self._events.popleft()
            self._weight_sum -= int(weight)

    def acquire(self, weight: int = 1) -> None:
        req_weight = max(1, int(weight))
        while True:
            sleep_for = 0.0
            with self._lock:
                now_mono = time.monotonic()
                self._prune(now_mono)

                if self.min_request_interval_sec > 0:
                    interval_wait = (self._last_request_ts + self.min_request_interval_sec) - now_mono
                    if interval_wait > sleep_for:
                        sleep_for = interval_wait

                if self._weight_sum + req_weight > self.max_weight_per_minute and self._events:
                    oldest_ts, _ = self._events[0]
                    quota_wait = (oldest_ts + 60.0) - now_mono
                    if quota_wait > sleep_for:
                        sleep_for = quota_wait

                if sleep_for <= 0:
                    now_mono = time.monotonic()
                    self._prune(now_mono)
                    self._events.append((now_mono, req_weight))
                    self._weight_sum += req_weight
                    self._last_request_ts = now_mono
                    return

            time.sleep(min(max(sleep_for, 0.01), 1.0))


def create_session(proxies: Optional[Dict[str, str]] = None, pool_maxsize: int = 64) -> requests.Session:
    session = requests.Session()
    pool_size = max(10, int(pool_maxsize))
    adapter = HTTPAdapter(pool_connections=pool_size, pool_maxsize=pool_size)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    if proxies:
        session.proxies = proxies
    return session


def _raise_if_rate_limited(
    response: Any,
    rate_limit_coordinator: Optional[BinanceRateLimitCoordinator],
) -> None:
    if rate_limit_coordinator is None:
        return

    code = None
    try:
        payload = response.json()
        if isinstance(payload, dict):
            code = payload.get("code")
    except (TypeError, ValueError):
        payload = None

    try:
        numeric_code = int(code) if code is not None else None
    except (TypeError, ValueError):
        numeric_code = None
    if response.status_code not in {418, 429} and numeric_code not in {-1003, 429}:
        return

    raw_retry_after = response.headers.get("Retry-After")
    try:
        retry_after_sec = float(raw_retry_after)
    except (TypeError, ValueError):
        retry_after_sec = None
    effective_delay = rate_limit_coordinator.trip(
        retry_after_sec=retry_after_sec,
        http_status=response.status_code,
    )
    raise BinanceRateLimitTriggered(response.status_code, effective_delay)


# Create a shared session for standalone script execution.
SESSION = create_session(PROXIES)


def retry(
    retries: int = 3,
    delay: float = 1,
    backoff: float = 2,
    default_return_value=None,
    raise_on_failure: bool = False,
):
    """Retry decorator with exponential backoff for transient HTTP calls."""

    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            _retries, _delay = retries, delay
            endpoint_by_function = {
                "get_exchange_info": "/fapi/v1/exchangeInfo",
                "get_24hr_ticker_data": "/fapi/v1/ticker/24hr",
                "get_klines_data": "/fapi/v1/klines",
            }
            endpoint = endpoint_by_function.get(func.__name__, "/")
            try:
                request_weight = max(1, int(kwargs.get("request_weight") or 1))
            except (TypeError, ValueError):
                request_weight = 1
            while _retries > 1:
                try:
                    return func(*args, **kwargs)
                except BinanceRateLimitTriggered:
                    raise
                except requests.exceptions.RequestException:
                    _retries -= 1
                    logging.warning(
                        "Binance market REST retry endpoint=%s weight=%s retry_in_sec=%s attempt=%s/%s",
                        endpoint,
                        request_weight,
                        _delay,
                        retries - _retries,
                        retries,
                    )
                    time.sleep(_delay)
                    _delay *= backoff

            try:
                return func(*args, **kwargs)
            except BinanceRateLimitTriggered:
                raise
            except requests.exceptions.RequestException as exc:
                logging.error(
                    "Binance market REST failed endpoint=%s weight=%s",
                    endpoint,
                    request_weight,
                )
                if raise_on_failure:
                    raise MarketDataUnavailableError(
                        f"request failed endpoint={endpoint} weight={request_weight}"
                    ) from exc
                if default_return_value is not None:
                    return default_return_value

                if "info" in func.__name__ or "ticker" in func.__name__ or "klines" in func.__name__:
                    return []
                return None

        return wrapper

    return decorator


@retry(default_return_value=[], raise_on_failure=True)
def get_exchange_info(
    session: Optional[requests.Session] = None,
    base_url: str = BINANCE_API_BASE,
    rate_limiter: Optional[ApiWeightLimiter] = None,
    request_weight: int = 1,
    rate_limit_coordinator: Optional[BinanceRateLimitCoordinator] = None,
) -> List[str]:
    """Fetches all USDT perpetual futures symbols."""
    if rate_limiter:
        rate_limiter.acquire(weight=request_weight)
    if rate_limit_coordinator:
        rate_limit_coordinator.acquire(
            path="/fapi/v1/exchangeInfo",
            weight=request_weight,
            background=True,
        )
    endpoint = f"{base_url}/fapi/v1/exchangeInfo"
    response = (session or SESSION).get(endpoint, timeout=10)
    _raise_if_rate_limited(response, rate_limit_coordinator)
    response.raise_for_status()
    data = response.json()
    symbols = [
        item['symbol']
        for item in data['symbols']
        if item['contractType'] == 'PERPETUAL' and item['quoteAsset'] == 'USDT'
    ]
    return symbols


@retry(retries=1, default_return_value=[], raise_on_failure=True)
def get_24hr_ticker_data(
    session: Optional[requests.Session] = None,
    base_url: str = BINANCE_API_BASE,
    rate_limiter: Optional[ApiWeightLimiter] = None,
    request_weight: int = 40,
    rate_limit_coordinator: Optional[BinanceRateLimitCoordinator] = None,
) -> List[Dict[str, Any]]:
    """Fetches 24hr ticker data for all futures symbols."""
    if rate_limiter:
        rate_limiter.acquire(weight=request_weight)
    if rate_limit_coordinator:
        rate_limit_coordinator.acquire(
            path="/fapi/v1/ticker/24hr",
            weight=request_weight,
            background=True,
        )
    endpoint = f"{base_url}/fapi/v1/ticker/24hr"
    response = (session or SESSION).get(endpoint, timeout=10)
    _raise_if_rate_limited(response, rate_limit_coordinator)
    response.raise_for_status()
    return response.json()


@retry(default_return_value=[], raise_on_failure=True)
def get_klines_data(
    symbol: str,
    interval: str,
    startTime: int,
    endTime: Optional[int] = None,
    limit: Optional[int] = None,
    session: Optional[requests.Session] = None,
    base_url: str = BINANCE_API_BASE,
    rate_limiter: Optional[ApiWeightLimiter] = None,
    request_weight: int = 1,
    rate_limit_coordinator: Optional[BinanceRateLimitCoordinator] = None,
) -> List[List[Any]]:
    """Fetches klines data for a given symbol and interval."""
    if rate_limiter:
        rate_limiter.acquire(weight=request_weight)
    if rate_limit_coordinator:
        rate_limit_coordinator.acquire(
            path="/fapi/v1/klines",
            weight=request_weight,
            background=True,
        )
    endpoint = f"{base_url}/fapi/v1/klines"
    params = {
        'symbol': symbol,
        'interval': interval,
        'startTime': startTime,
    }
    if endTime is not None:
        params['endTime'] = endTime
    if limit is not None:
        params['limit'] = int(limit)

    response = (session or SESSION).get(endpoint, params=params, timeout=10)
    _raise_if_rate_limited(response, rate_limit_coordinator)
    response.raise_for_status()
    return response.json()


def get_utc_midnight_timestamp(now_utc: Optional[datetime] = None) -> int:
    """Returns today's UTC midnight timestamp in milliseconds."""
    now_utc = now_utc or datetime.now(timezone.utc)
    midnight_utc = now_utc.replace(hour=0, minute=0, second=0, microsecond=0)
    return int(midnight_utc.timestamp() * 1000)


def get_open_price_at_midnight(
    symbol: str,
    midnight_utc_timestamp: int,
    session: Optional[requests.Session] = None,
    base_url: str = BINANCE_API_BASE,
    rate_limiter: Optional[ApiWeightLimiter] = None,
    rate_limit_coordinator: Optional[BinanceRateLimitCoordinator] = None,
) -> Optional[float]:
    """Fetch the exact UTC-midnight 1h candle open, without forward fallback."""
    end_time = midnight_utc_timestamp + (60 * 60 * 1000) - 1
    klines = get_klines_data(
        symbol,
        '1h',
        midnight_utc_timestamp,
        endTime=end_time,
        limit=1,
        session=session,
        base_url=base_url,
        rate_limiter=rate_limiter,
        rate_limit_coordinator=rate_limit_coordinator,
    )

    for row in klines or []:
        if len(row) < 2:
            continue
        try:
            row_open_time = int(row[0])
        except (TypeError, ValueError):
            continue
        if row_open_time == midnight_utc_timestamp:
            return float(row[1])

    logging.warning("No exact UTC-midnight 1h kline for %s at %s", symbol, midnight_utc_timestamp)
    return None


def calculate_daily_percentage_change(current_price: float, midnight_open_price: Optional[float]) -> float:
    """Calculates daily percentage change from UTC midnight open."""
    if midnight_open_price and midnight_open_price != 0:
        return (current_price / midnight_open_price - 1) * 100
    return 0.0


def build_top_gainers(
    top_n: int = 10,
    volume_threshold: Optional[float] = None,
    session: Optional[requests.Session] = None,
    base_url: str = BINANCE_API_BASE,
    max_workers: int = 24,
    weight_limit_per_minute: int = 1000,
    min_request_interval_ms: int = 20,
    rate_limit_coordinator: Optional[BinanceRateLimitCoordinator] = None,
    state_store: Optional[Any] = None,
) -> List[Dict[str, float]]:
    """Builds top gainers ranked by UTC-midnight-based percentage change."""
    started_at = time.perf_counter()
    threshold = VOLUME_THRESHOLD if volume_threshold is None else volume_threshold
    logging.info(
        "Top10 ranking started: top_n=%s volume_threshold=%.4f workers=%s weight_limit/min=%s min_interval_ms=%s",
        top_n,
        float(threshold),
        max_workers,
        weight_limit_per_minute,
        min_request_interval_ms,
    )
    weight_limiter = ApiWeightLimiter(
        max_weight_per_minute=min(200, max(100, int(weight_limit_per_minute))),
        min_request_interval_ms=max(0, int(min_request_interval_ms)),
    )

    now_utc = datetime.now(timezone.utc)
    day_utc = now_utc.date().isoformat()
    next_midnight_utc = (now_utc + timedelta(days=1)).replace(
        hour=0, minute=0, second=0, microsecond=0
    )

    stage_started = time.perf_counter()
    symbols = state_store.get_market_data_cache("exchange_info") if state_store is not None else None
    if not isinstance(symbols, list) or not symbols:
        symbols = get_exchange_info(
            session=session,
            base_url=base_url,
            rate_limiter=weight_limiter,
            request_weight=1,
            rate_limit_coordinator=rate_limit_coordinator,
        )
        if state_store is not None and symbols:
            state_store.put_market_data_cache(
                "exchange_info",
                symbols,
                (now_utc + timedelta(hours=24)).replace(microsecond=0).isoformat(),
            )
    if not symbols:
        raise MarketDataUnavailableError("exchange info unavailable or empty")
    logging.info(
        "Top10 ranking stage done: exchange_info symbols=%s elapsed=%.2fs",
        len(symbols),
        time.perf_counter() - stage_started,
    )

    stage_started = time.perf_counter()
    ticker_cache_key = f"ticker_24hr:{day_utc}"
    ticker_attempt_key = f"ticker_24hr_attempt:{day_utc}"
    ticker_data = state_store.get_market_data_cache(ticker_cache_key) if state_store is not None else None
    if not isinstance(ticker_data, list) or not ticker_data:
        if state_store is not None:
            # Persist before I/O so concurrent account rankings and process
            # retries cannot issue a second all-market request that day.
            claimed = state_store.claim_market_data_attempt(
                ticker_attempt_key,
                next_midnight_utc.isoformat(),
            )
            if not claimed:
                raise MarketDataUnavailableError(
                    "all-market 24h ticker was already requested once for this UTC day"
                )
        ticker_data = get_24hr_ticker_data(
            session=session,
            base_url=base_url,
            rate_limiter=weight_limiter,
            request_weight=40,
            rate_limit_coordinator=rate_limit_coordinator,
        )
        if state_store is not None and ticker_data:
            state_store.put_market_data_cache(
                ticker_cache_key,
                ticker_data,
                next_midnight_utc.isoformat(),
            )
    if not ticker_data:
        raise MarketDataUnavailableError("24h ticker data unavailable or empty")
    logging.info(
        "Top10 ranking stage done: ticker_24hr rows=%s elapsed=%.2fs",
        len(ticker_data),
        time.perf_counter() - stage_started,
    )

    ticker_map = {item['symbol']: item for item in ticker_data}
    midnight_utc_timestamp = get_utc_midnight_timestamp(now_utc)

    candidates: List[Dict[str, float]] = []
    for symbol in symbols:
        ticker = ticker_map.get(symbol)
        if ticker is None:
            continue

        current_price = float(ticker['lastPrice'])
        quote_volume = float(ticker['quoteVolume'])
        if quote_volume < threshold:
            continue
        candidates.append(
            {
                'symbol': symbol,
                'current_price': current_price,
                'volume': quote_volume,
            }
        )

    if not candidates:
        logging.warning(
            "Top10 ranking aborted: no candidates after volume filter threshold=%.4f",
            float(threshold),
        )
        return []
    logging.info(
        "Top10 ranking candidates ready: total=%s (from symbols=%s, threshold=%.4f)",
        len(candidates),
        len(symbols),
        float(threshold),
    )

    workers = max(1, min(int(max_workers or 1), len(candidates)))
    logging.info(
        "Top10 ranking kline stage started: candidates=%s workers=%s",
        len(candidates),
        workers,
    )

    persisted_opens = state_store.get_daily_open_prices(day_utc) if state_store is not None else {}
    midnight_open_map: Dict[str, Optional[float]] = {
        str(symbol): float(price) for symbol, price in persisted_opens.items()
    }
    missing_candidates = [item for item in candidates if str(item["symbol"]) not in midnight_open_map]
    progress_total = len(missing_candidates)
    progress_step = max(1, progress_total // 10)
    progress_count = 0
    missing_open_count = 0
    kline_error_count = 0
    stage_started = time.perf_counter()
    workers = max(1, min(workers, max(1, progress_total)))
    newly_fetched_opens: Dict[str, float] = {}
    if workers == 1:
        for item in missing_candidates:
            symbol = str(item['symbol'])
            try:
                midnight_open = get_open_price_at_midnight(
                    symbol,
                    midnight_utc_timestamp,
                    session=session,
                    base_url=base_url,
                    rate_limiter=weight_limiter,
                    rate_limit_coordinator=rate_limit_coordinator,
                )
            except Exception as exc:  # noqa: BLE001
                logging.warning("Failed to load midnight open for %s: %s", symbol, exc)
                midnight_open = None
                kline_error_count += 1
            midnight_open_map[symbol] = midnight_open
            if midnight_open is not None:
                newly_fetched_opens[symbol] = midnight_open
            progress_count += 1
            if midnight_open is None:
                missing_open_count += 1
            if progress_count % progress_step == 0 or progress_count == progress_total:
                progress_pct = (progress_count * 100.0) / max(1, progress_total)
                logging.info(
                    "Top10 ranking kline progress: %s/%s (%.1f%%), missing_open=%s",
                    progress_count,
                    progress_total,
                    progress_pct,
                    missing_open_count,
                )
    else:
        with ThreadPoolExecutor(max_workers=workers) as executor:
            future_to_symbol = {
                executor.submit(
                    get_open_price_at_midnight,
                    str(item['symbol']),
                    midnight_utc_timestamp,
                    session,
                    base_url,
                    weight_limiter,
                    rate_limit_coordinator,
                ): str(item['symbol'])
                for item in missing_candidates
            }
            for future in as_completed(future_to_symbol):
                symbol = future_to_symbol[future]
                try:
                    midnight_open = future.result()
                    midnight_open_map[symbol] = midnight_open
                    if midnight_open is not None:
                        newly_fetched_opens[symbol] = midnight_open
                    if midnight_open is None:
                        missing_open_count += 1
                except Exception as exc:  # noqa: BLE001
                    logging.warning("Failed to load midnight open for %s: %s", symbol, exc)
                    midnight_open_map[symbol] = None
                    missing_open_count += 1
                    kline_error_count += 1
                progress_count += 1
                if progress_count % progress_step == 0 or progress_count == progress_total:
                    progress_pct = (progress_count * 100.0) / max(1, progress_total)
                    logging.info(
                        "Top10 ranking kline progress: %s/%s (%.1f%%), missing_open=%s",
                        progress_count,
                        progress_total,
                        progress_pct,
                        missing_open_count,
                    )
    if state_store is not None and newly_fetched_opens:
        batch_writer = getattr(state_store, "put_daily_open_prices", None)
        if len(newly_fetched_opens) > 1 and callable(batch_writer):
            batch_writer(day_utc, newly_fetched_opens, "REST_KLINE")
        else:
            for sym, price in newly_fetched_opens.items():
                state_store.put_daily_open_price(day_utc, sym, price, "REST_KLINE")
    logging.info(
        "Top10 ranking stage done: kline_midnight elapsed=%.2fs missing_open=%s/%s",
        time.perf_counter() - stage_started,
        missing_open_count,
        progress_total,
    )
    if progress_total > 0 and kline_error_count >= progress_total:
        raise MarketDataUnavailableError(
            f"midnight kline data unavailable for all candidates ({kline_error_count}/{progress_total})"
        )

    leaderboard = []
    for item in candidates:
        symbol = str(item['symbol'])
        current_price = float(item['current_price'])
        quote_volume = float(item['volume'])
        midnight_open_price = midnight_open_map.get(symbol)
        if midnight_open_price is None:
            continue

        percentage_change = calculate_daily_percentage_change(current_price, midnight_open_price)
        leaderboard.append(
            {
                'symbol': symbol,
                'change': percentage_change,
                'volume': quote_volume,
                'current_price': current_price,
                'midnight_open_price': midnight_open_price,
            }
        )

    leaderboard.sort(key=lambda x: x['change'], reverse=True)
    top_list = leaderboard[:top_n]
    if top_list:
        preview = ", ".join(
            f"{idx + 1}.{entry['symbol']} {float(entry['change']):.2f}%"
            for idx, entry in enumerate(top_list[:10])
        )
    else:
        preview = "(empty)"
    logging.info(
        "Top10 ranking completed: selected=%s valid=%s total_elapsed=%.2fs top=%s",
        len(top_list),
        len(leaderboard),
        time.perf_counter() - started_at,
        preview,
    )
    return top_list


class DailyOpenPriceStream:
    """Persist each symbol's UTC daily open from the public kline stream."""

    def __init__(
        self,
        *,
        state_store: Any,
        base_url: str = BINANCE_API_BASE,
        session: Optional[requests.Session] = None,
        rate_limit_coordinator: Optional[BinanceRateLimitCoordinator] = None,
    ) -> None:
        self.state_store = state_store
        self.base_url = base_url
        self.session = session
        self.rate_limit_coordinator = rate_limit_coordinator
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._app: Any = None
        self._known_open_lock = threading.Lock()
        self._known_open_day: Optional[str] = None
        self._known_open_symbols: set[str] = set()

    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(
            target=self._run,
            name="binance-daily-open-stream",
            daemon=True,
        )
        self._thread.start()

    def stop(self, timeout_sec: float = 10.0) -> None:
        self._stop_event.set()
        if self._app is not None:
            try:
                self._app.close()
            except Exception:  # noqa: BLE001
                pass
        if self._thread is not None and self._thread.is_alive() and self._thread is not threading.current_thread():
            self._thread.join(timeout=max(0.0, float(timeout_sec)))
        self._thread = None

    def handle_message(self, payload: Dict[str, Any]) -> None:
        event = payload.get("data") if isinstance(payload.get("data"), dict) else payload
        if not isinstance(event, dict) or str(event.get("e") or "") != "kline":
            return
        kline = event.get("k")
        if not isinstance(kline, dict) or str(kline.get("i") or "") != "1d":
            return
        symbol = str(kline.get("s") or event.get("s") or "").strip().upper()
        try:
            open_time_ms = int(kline.get("t") or 0)
            open_price = float(kline.get("o") or 0.0)
        except (TypeError, ValueError):
            return
        if not symbol or open_time_ms <= 0 or open_price <= 0:
            return
        open_time = datetime.fromtimestamp(open_time_ms / 1000.0, tz=timezone.utc)
        if any((open_time.hour, open_time.minute, open_time.second, open_time.microsecond)):
            return
        day_utc = open_time.date().isoformat()
        with self._known_open_lock:
            if self._known_open_day != day_utc:
                persisted = self.state_store.get_daily_open_prices(day_utc)
                self._known_open_day = day_utc
                self._known_open_symbols = {
                    str(persisted_symbol).strip().upper()
                    for persisted_symbol in persisted
                }
            if symbol in self._known_open_symbols:
                return
            self.state_store.put_daily_open_price(
                day_utc,
                symbol,
                open_price,
                "KLINE_WEBSOCKET",
            )
            self._known_open_symbols.add(symbol)

    def _symbols(self) -> List[str]:
        symbols = self.state_store.get_market_data_cache("exchange_info")
        if isinstance(symbols, list) and symbols:
            return [str(symbol).upper() for symbol in symbols if str(symbol).strip()]
        limiter = ApiWeightLimiter(max_weight_per_minute=200)
        symbols = get_exchange_info(
            session=self.session,
            base_url=self.base_url,
            rate_limiter=limiter,
            request_weight=1,
            rate_limit_coordinator=self.rate_limit_coordinator,
        )
        if symbols:
            self.state_store.put_market_data_cache(
                "exchange_info",
                symbols,
                (datetime.now(timezone.utc) + timedelta(hours=24)).replace(microsecond=0).isoformat(),
            )
        return symbols

    def _websocket_url(self) -> str:
        host = (urlparse(self.base_url).hostname or "").lower()
        if "testnet" in host or "demo" in host or "binancefuture" in host:
            return "wss://fstream.binancefuture.com/ws"
        # Klines are market-data streams in Binance's current split namespace;
        # user data uses a separate /private endpoint.
        return "wss://fstream.binance.com/market/stream"

    def _run(self) -> None:
        try:
            import websocket  # type: ignore[import-not-found]
        except ImportError:
            logging.error("websocket-client is required for UTC daily-open streaming")
            return

        while not self._stop_event.is_set():
            try:
                symbols = self._symbols()
                if not symbols:
                    raise MarketDataUnavailableError("exchange info unavailable for daily-open stream")

                def on_open(app: Any) -> None:
                    streams = [f"{symbol.lower()}@kline_1d" for symbol in symbols]
                    # Keep subscribe frames comfortably below websocket message
                    # limits while retaining one connection for the whole market.
                    for offset in range(0, len(streams), 150):
                        app.send(json.dumps({"method": "SUBSCRIBE", "params": streams[offset:offset + 150], "id": offset + 1}))

                def on_message(_app: Any, message: str) -> None:
                    try:
                        decoded = json.loads(message)
                    except (TypeError, ValueError):
                        return
                    if isinstance(decoded, dict):
                        self.handle_message(decoded)

                def on_error(_app: Any, error: Any) -> None:
                    logging.warning("Daily-open websocket error: %s", error)

                self._app = websocket.WebSocketApp(
                    self._websocket_url(),
                    on_open=on_open,
                    on_message=on_message,
                    on_error=on_error,
                )
                self._app.run_forever(ping_interval=180, ping_timeout=30)
            except Exception as exc:  # noqa: BLE001
                logging.warning("Daily-open websocket loop failed: %s", exc)
            finally:
                self._app = None
            self._stop_event.wait(5.0)


def send_server_chan_notification(
    title: str,
    content: str,
    send_key: Optional[str] = None,
    session: Optional[requests.Session] = None,
) -> None:
    """Sends a notification via Server酱."""
    final_send_key = (send_key or SERVERCHAN_SENDKEY or "").strip()
    if not final_send_key or final_send_key == "YOUR_SERVERCHAN_SENDKEY":
        logging.warning("Server酱 SENDKEY is not configured. Skipping notification.")
        return

    url = SERVERCHAN_API.format(SERVERCHAN_SENDKEY=final_send_key)
    data = {
        "title": title,
        "desp": content,
    }

    try:
        response = (session or SESSION).post(url, data=data, timeout=10)
        response.raise_for_status()
        logging.info("Server酱 notification sent. Response: %s", response.json())
    except requests.exceptions.RequestException as e:
        logging.error("Error sending Server酱 notification: %s", e)


def format_top10_markdown(top_10_gainers: List[Dict[str, float]]) -> str:
    now_beijing_time = datetime.now(timezone(timedelta(hours=8))).strftime('%Y-%m-%d %H:%M:%S')
    content = f"### 币安合约市场实时涨幅榜\n\n**更新时间:** {now_beijing_time}\n\n"
    content += "| 排名 | 币种 | 日涨幅 | 24h成交额 |\n"
    content += "|:---:|:---:|:---:|:---:|\n"

    for i, entry in enumerate(top_10_gainers):
        symbol = entry['symbol']
        change = f"{entry['change']:.2f}%"
        volume = f"{int(entry['volume'] / 1_000_000)}M"
        content += f"| {i + 1} | {symbol} | {change} | {volume} |\n"

    return content


def main() -> None:
    logging.info("Script started: Fetching Top 10 Gainers.")
    top_10_gainers = build_top_gainers(top_n=10)
    if not top_10_gainers:
        logging.info("No leaderboard generated.")
        return

    title = "【币安合约市场涨幅榜 Top 10】"
    content = format_top10_markdown(top_10_gainers)

    logging.info("--- Sending Top 10 Gainers Notification ---")
    logging.info(content)
    send_server_chan_notification(title, content)

    logging.info("Script finished.")


if __name__ == "__main__":
    main()
