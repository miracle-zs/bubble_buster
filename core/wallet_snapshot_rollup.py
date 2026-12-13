"""First/min/max/last summaries for dashboard wallet curves."""

import logging
import sqlite3
from datetime import datetime, timezone
from functools import lru_cache
from typing import Iterable, List, Optional, Sequence, Tuple

LOGGER = logging.getLogger(__name__)

HOUR_SECONDS = 3600
FOUR_HOUR_SECONDS = 4 * HOUR_SECONDS
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_SAMPLE_KINDS = ("first", "min", "max", "last")
_SAMPLE_FIELDS = ("snapshot_id", "captured_at_utc", "balance_usdt", "epoch_us")
_ROLLUP_SAMPLE_SELECT = ", ".join(
    f"{kind}_{field}" for kind in _SAMPLE_KINDS for field in _SAMPLE_FIELDS
)
_ROLLUP_CONFIGS = {
    HOUR_SECONDS: (
        "wallet_snapshot_hourly_rollups",
        "hour_start_epoch",
        "wallet_snapshot_hourly_rollup_state",
    ),
    FOUR_HOUR_SECONDS: (
        "wallet_snapshot_four_hour_rollups",
        "bucket_start_epoch",
        "wallet_snapshot_four_hour_rollup_state",
    ),
}


def _epoch_microseconds(captured_at_utc: str) -> int:
    captured_at = datetime.fromisoformat(str(captured_at_utc))
    if captured_at.tzinfo is None:
        captured_at = captured_at.replace(tzinfo=timezone.utc)
    delta = captured_at.astimezone(timezone.utc) - _EPOCH
    return (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds


def _rollup_config(bucket_seconds: int) -> Tuple[str, str, str]:
    try:
        return _ROLLUP_CONFIGS[bucket_seconds]
    except KeyError as exc:
        raise ValueError(f"unsupported wallet snapshot rollup interval: {bucket_seconds}") from exc


def _rollup_columns(bucket_column: str) -> Tuple[str, ...]:
    return (
        "account_id",
        bucket_column,
        *(f"{kind}_{field}" for kind in _SAMPLE_KINDS for field in _SAMPLE_FIELDS),
    )


@lru_cache(maxsize=2)
def _rollup_sql(bucket_seconds: int) -> Tuple[str, str, str, str, str]:
    table_name, bucket_column, state_table = _rollup_config(bucket_seconds)
    columns = _rollup_columns(bucket_column)
    update_columns = ", ".join(
        f"{column} = excluded.{column}" for column in columns[2:]
    )
    upsert_sql = (
        f"INSERT INTO {table_name} ({', '.join(columns)}) "
        f"VALUES ({', '.join('?' for _ in columns)}) "
        f"ON CONFLICT(account_id, {bucket_column}) DO UPDATE SET "
        f"{update_columns}"
    )
    t = table_name
    first_cond = (
        f"(excluded.first_epoch_us < {t}.first_epoch_us "
        f"OR (excluded.first_epoch_us = {t}.first_epoch_us AND excluded.first_snapshot_id < {t}.first_snapshot_id))"
    )
    last_cond = (
        f"(excluded.last_epoch_us > {t}.last_epoch_us "
        f"OR (excluded.last_epoch_us = {t}.last_epoch_us AND excluded.last_snapshot_id > {t}.last_snapshot_id))"
    )
    min_cond = (
        f"(excluded.min_balance_usdt < {t}.min_balance_usdt "
        f"OR (excluded.min_balance_usdt = {t}.min_balance_usdt AND "
        f"(excluded.min_epoch_us < {t}.min_epoch_us "
        f"OR (excluded.min_epoch_us = {t}.min_epoch_us AND excluded.min_snapshot_id < {t}.min_snapshot_id))))"
    )
    max_cond = (
        f"(excluded.max_balance_usdt > {t}.max_balance_usdt "
        f"OR (excluded.max_balance_usdt = {t}.max_balance_usdt AND "
        f"(excluded.max_epoch_us < {t}.max_epoch_us "
        f"OR (excluded.max_epoch_us = {t}.max_epoch_us AND excluded.max_snapshot_id < {t}.max_snapshot_id))))"
    )
    merge_parts = []
    for kind, cond in (("first", first_cond), ("min", min_cond), ("max", max_cond), ("last", last_cond)):
        for field in _SAMPLE_FIELDS:
            col = f"{kind}_{field}"
            merge_parts.append(f"{col} = CASE WHEN {cond} THEN excluded.{col} ELSE {t}.{col} END")
    merge_upsert_sql = (
        f"INSERT INTO {table_name} ({', '.join(columns)}) "
        f"VALUES ({', '.join('?' for _ in columns)}) "
        f"ON CONFLICT(account_id, {bucket_column}) DO UPDATE SET "
        f"{', '.join(merge_parts)}"
    )
    return table_name, bucket_column, state_table, upsert_sql, merge_upsert_sql


def _sample_set(
    snapshot_id: int,
    captured_at_utc: str,
    balance_usdt: float,
    bucket_seconds: int,
    epoch_us: Optional[int] = None,
) -> Tuple[int, Tuple[Tuple[int, str, float, int], ...]]:
    resolved_epoch_us = _epoch_microseconds(captured_at_utc) if epoch_us is None else epoch_us
    bucket_width_us = bucket_seconds * 1_000_000
    bucket_start_epoch = (resolved_epoch_us // bucket_width_us) * bucket_seconds
    sample = (int(snapshot_id), str(captured_at_utc), float(balance_usdt), resolved_epoch_us)
    return bucket_start_epoch, (sample, sample, sample, sample)


def _rollup_params(
    account_id: str,
    bucket_start_epoch: int,
    samples: Sequence[Tuple[int, str, float, int]],
) -> Tuple[object, ...]:
    return account_id, bucket_start_epoch, *(value for sample in samples for value in sample)


def merge_rollup_sample(
    current: Optional[Sequence[Tuple[int, str, float, int]]],
    candidate: Tuple[int, str, float, int],
) -> Tuple[Tuple[int, str, float, int], ...]:
    """Merge a row into a bucket's first/min/max/last sample set."""
    if current is None:
        return (candidate, candidate, candidate, candidate)

    first, minimum, maximum, last = current
    candidate_key = (candidate[3], candidate[0])
    if candidate_key < (first[3], first[0]):
        first = candidate
    if candidate_key > (last[3], last[0]):
        last = candidate
    if candidate[2] < minimum[2] or (
        candidate[2] == minimum[2] and candidate_key < (minimum[3], minimum[0])
    ):
        minimum = candidate
    if candidate[2] > maximum[2] or (
        candidate[2] == maximum[2] and candidate_key < (maximum[3], maximum[0])
    ):
        maximum = candidate
    return first, minimum, maximum, last


def _upsert_one_rollup(
    conn: sqlite3.Connection,
    account_id: str,
    snapshot_id: int,
    captured_at_utc: str,
    balance_usdt: float,
    bucket_seconds: int,
    epoch_us: Optional[int] = None,
) -> None:
    _table_name, _bucket_column, state_table, _upsert_sql, merge_upsert_sql = _rollup_sql(bucket_seconds)
    bucket_start_epoch, incoming = _sample_set(
        snapshot_id, captured_at_utc, balance_usdt, bucket_seconds, epoch_us=epoch_us
    )
    try:
        conn.execute(
            merge_upsert_sql, _rollup_params(account_id, bucket_start_epoch, incoming)
        )
    except sqlite3.Error:
        # A derived table is optional; invalidate only its marker so queries
        # continue with a different complete rollup or the source snapshots.
        try:
            conn.execute(
                f"DELETE FROM {state_table} WHERE account_id = ?", (account_id,)
            )
        except sqlite3.Error:
            pass
        raise


def upsert_wallet_snapshot_rollups(
    conn: sqlite3.Connection,
    account_id: str,
    snapshot_id: int,
    captured_at_utc: str,
    balance_usdt: float,
) -> None:
    """Update hourly and four-hour summaries beside their source snapshot."""
    account_id = (account_id or "").strip()
    if not account_id:
        return

    epoch_us = _epoch_microseconds(captured_at_utc)
    for bucket_seconds in (HOUR_SECONDS, FOUR_HOUR_SECONDS):
        try:
            _upsert_one_rollup(
                conn,
                account_id,
                snapshot_id,
                captured_at_utc,
                balance_usdt,
                bucket_seconds,
                epoch_us=epoch_us,
            )
        except sqlite3.Error as exc:
            LOGGER.warning(
                "%s-second wallet rollup update failed for %s; source snapshots remain usable: %s",
                bucket_seconds,
                account_id,
                exc,
            )


def insert_rollup_aggregates(
    conn: sqlite3.Connection,
    aggregates: Iterable[
        Tuple[str, int, Sequence[Tuple[int, str, float, int]]]
    ],
    bucket_seconds: int,
) -> int:
    """Persist pre-aggregated buckets during a backfill transaction."""
    table_name, _bucket_column, _state_table, upsert_sql, _merge_sql = _rollup_sql(bucket_seconds)
    params = (
        _rollup_params(account_id, bucket_start_epoch, samples)
        for account_id, bucket_start_epoch, samples in aggregates
    )
    conn.executemany(upsert_sql, params)
    return conn.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()[0]


def ensure_wallet_snapshot_rollups_backfilled(db_path: str) -> int:
    """Backfill hourly and four-hour rollups for any account not yet marked complete.

    Returns the number of accounts backfilled (0 when already complete).
    """
    conn = sqlite3.connect(str(db_path), timeout=30.0)
    conn.execute("PRAGMA busy_timeout = 30000")
    conn.execute("PRAGMA synchronous = NORMAL")
    conn.execute("PRAGMA temp_store = MEMORY")
    conn.execute("PRAGMA cache_size = -32768")
    conn.execute("PRAGMA mmap_size = 268435456")
    try:
        required_tables = {
            "wallet_snapshots",
            "wallet_snapshot_hourly_rollups",
            "wallet_snapshot_hourly_rollup_state",
            "wallet_snapshot_four_hour_rollups",
            "wallet_snapshot_four_hour_rollup_state",
        }
        existing_tables = {
            str(row[0])
            for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")
        }
        if not required_tables.issubset(existing_tables):
            return 0

        all_accounts = [
            str(row[0])
            for row in conn.execute(
                "SELECT DISTINCT account_id FROM wallet_snapshots WHERE error IS NULL ORDER BY account_id"
            )
            if str(row[0] or "").strip()
        ]
        if not all_accounts:
            return 0

        hourly_done = {
            str(row[0])
            for row in conn.execute("SELECT account_id FROM wallet_snapshot_hourly_rollup_state")
        }
        four_hour_done = {
            str(row[0])
            for row in conn.execute("SELECT account_id FROM wallet_snapshot_four_hour_rollup_state")
        }
        missing_accounts = [
            aid for aid in all_accounts if aid not in hourly_done or aid not in four_hour_done
        ]
        if not missing_accounts:
            return 0

        hour_width_us = HOUR_SECONDS * 1_000_000
        four_hour_width_us = FOUR_HOUR_SECONDS * 1_000_000
        for account_id in missing_accounts:
            hourly: dict = {}
            four_hour: dict = {}
            scanned_id = 0
            for snapshot_id, captured_at_utc, balance_usdt in conn.execute(
                """
                SELECT id, captured_at_utc, balance_usdt
                FROM wallet_snapshots
                WHERE account_id = ? AND error IS NULL
                ORDER BY captured_at_utc ASC, id ASC
                """,
                (account_id,),
            ):
                sid = int(snapshot_id)
                scanned_id = max(scanned_id, sid)
                ts = str(captured_at_utc)
                bal = float(balance_usdt)
                epoch_us = _epoch_microseconds(ts)
                candidate = (sid, ts, bal, epoch_us)

                h_bucket = (epoch_us // hour_width_us) * HOUR_SECONDS
                hourly[h_bucket] = merge_rollup_sample(hourly.get(h_bucket), candidate)

                fh_bucket = (epoch_us // four_hour_width_us) * FOUR_HOUR_SECONDS
                four_hour[fh_bucket] = merge_rollup_sample(four_hour.get(fh_bucket), candidate)

            conn.execute("BEGIN IMMEDIATE")
            try:
                conn.execute(
                    "DELETE FROM wallet_snapshot_hourly_rollups WHERE account_id = ?",
                    (account_id,),
                )
                conn.execute(
                    "DELETE FROM wallet_snapshot_four_hour_rollups WHERE account_id = ?",
                    (account_id,),
                )
                if hourly:
                    insert_rollup_aggregates(
                        conn,
                        ((account_id, b, s) for b, s in hourly.items()),
                        HOUR_SECONDS,
                    )
                if four_hour:
                    insert_rollup_aggregates(
                        conn,
                        ((account_id, b, s) for b, s in four_hour.items()),
                        FOUR_HOUR_SECONDS,
                    )
                # Writers can append while the historical scan runs. Replay by
                # insertion ID so late arrivals in older buckets are included.
                for sid, ts, bal in conn.execute(
                    """
                    SELECT id, captured_at_utc, balance_usdt FROM wallet_snapshots
                    WHERE account_id = ? AND id > ? AND error IS NULL
                    ORDER BY id
                    """,
                    (account_id, scanned_id),
                ):
                    for width in (HOUR_SECONDS, FOUR_HOUR_SECONDS):
                        _upsert_one_rollup(conn, account_id, sid, ts, bal, width)
                completed_at_utc = datetime.now(timezone.utc).replace(microsecond=0).isoformat()
                for state_table in (
                    "wallet_snapshot_hourly_rollup_state",
                    "wallet_snapshot_four_hour_rollup_state",
                ):
                    conn.execute(
                        f"INSERT OR REPLACE INTO {state_table} (account_id, completed_at_utc) VALUES (?, ?)",
                        (account_id, completed_at_utc),
                    )
                conn.commit()
            except Exception:
                conn.rollback()
                raise
        return len(missing_accounts)
    finally:
        conn.close()


def load_rollup_wallet_snapshot_candidates(
    conn: sqlite3.Connection,
    account_id: str,
    window_start_utc: Optional[str],
    bucket_seconds: int,
) -> Optional[List[Tuple[int, str, float]]]:
    """Load interval samples if backfill is complete; otherwise return None.

    Read source rows only from a partial leading bucket. The newest bucket may
    be incomplete in clock time, but its rollup contains every row through the
    query's latest snapshot.
    """
    table_name, bucket_column, state_table, _upsert_sql, _merge_sql = _rollup_sql(bucket_seconds)
    cursor = conn.cursor()
    cursor.row_factory = None
    complete = cursor.execute(
        f"SELECT 1 FROM {state_table} WHERE account_id = ?", (account_id,)
    ).fetchone()
    if complete is None:
        return None

    candidates: List[Tuple[int, str, float, int]] = []
    if window_start_utc:
        bucket_width_us = bucket_seconds * 1_000_000
        start_epoch_us = _epoch_microseconds(window_start_utc)
        first_bucket_start_epoch: Optional[int] = (
            (start_epoch_us + bucket_width_us - 1) // bucket_width_us
        ) * bucket_seconds

        if start_epoch_us % bucket_width_us:
            edge_end_utc = datetime.fromtimestamp(
                first_bucket_start_epoch, timezone.utc
            ).isoformat()
            edge_rows = cursor.execute(
                """
                SELECT id, captured_at_utc, balance_usdt
                FROM wallet_snapshots
                WHERE account_id = ? AND error IS NULL
                  AND captured_at_utc >= ? AND captured_at_utc < ?
                ORDER BY captured_at_utc ASC, id ASC
                """,
                (account_id, window_start_utc, edge_end_utc),
            ).fetchall()
            for row_id, captured_at, balance in edge_rows:
                ts = str(captured_at)
                candidates.append(
                    (int(row_id), ts, float(balance), _epoch_microseconds(ts))
                )
    else:
        first_bucket_start_epoch = None

    if first_bucket_start_epoch is not None:
        rollup_rows = cursor.execute(
            f"""
            SELECT {_ROLLUP_SAMPLE_SELECT}
            FROM {table_name}
            WHERE account_id = ? AND {bucket_column} >= ?
            ORDER BY {bucket_column} ASC
            """,
            (account_id, first_bucket_start_epoch),
        ).fetchall()
    else:
        rollup_rows = cursor.execute(
            f"""
            SELECT {_ROLLUP_SAMPLE_SELECT}
            FROM {table_name}
            WHERE account_id = ?
            ORDER BY {bucket_column} ASC
            """,
            (account_id,),
        ).fetchall()

    ordered_out: List[Tuple[int, str, float]] = []
    seen_ids: set[int] = set()
    if candidates:
        candidates.sort(key=lambda row: (row[3], row[0]))
        for snapshot_id, captured_at, balance, _epoch_us in candidates:
            if snapshot_id not in seen_ids:
                seen_ids.add(snapshot_id)
                ordered_out.append((snapshot_id, captured_at, balance))

    for row in rollup_rows:
        # Each rollup row holds at most 4 samples within one non-overlapping time bucket.
        bucket_samples = [(row[0], row[1], row[2], row[3])]
        if row[4] != row[0]:
            bucket_samples.append((row[4], row[5], row[6], row[7]))
        if row[8] != row[0] and row[8] != row[4]:
            bucket_samples.append((row[8], row[9], row[10], row[11]))
        if row[12] != row[0] and row[12] != row[4] and row[12] != row[8]:
            bucket_samples.append((row[12], row[13], row[14], row[15]))
        if len(bucket_samples) > 1:
            bucket_samples.sort(key=lambda item: (item[3], item[0]))
        for snapshot_id, captured_at, balance, _epoch_us in bucket_samples:
            if snapshot_id not in seen_ids:
                seen_ids.add(snapshot_id)
                ordered_out.append((snapshot_id, captured_at, balance))

    return ordered_out


def load_hourly_wallet_snapshot_candidates(
    conn: sqlite3.Connection,
    account_id: str,
    window_start_utc: Optional[str],
) -> Optional[List[Tuple[int, str, float]]]:
    """Load hourly rollup samples for a comparison window."""
    return load_rollup_wallet_snapshot_candidates(
        conn, account_id, window_start_utc, HOUR_SECONDS
    )


def load_four_hour_wallet_snapshot_candidates(
    conn: sqlite3.Connection,
    account_id: str,
    window_start_utc: Optional[str],
) -> Optional[List[Tuple[int, str, float]]]:
    """Load four-hour rollup samples for a long comparison window."""
    return load_rollup_wallet_snapshot_candidates(
        conn, account_id, window_start_utc, FOUR_HOUR_SECONDS
    )
