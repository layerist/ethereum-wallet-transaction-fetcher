#!/usr/bin/env python3
"""
Reliable Async Etherscan BFS Crawler v21

Key improvements over v17:
- Validates transaction hashes and required numeric fields instead of silently coercing corrupt data.
- Detects pagination cycles using a digest of the complete page identity.
- Enforces MAX_TXS_PER_ADDRESS across normal + internal transactions combined.
- Preserves v17 persistent-state compatibility because the durable schema/semantics are unchanged.
- Uses the current Etherscan Free-tier-safe default page size of 1,000.
- Binds persistent state to crawl semantics so incompatible restarts fail closed.
- Requeues interrupted in-progress work before exit, not only on the next launch.
- Caps Retry-After delays and treats permanent HTTP/API failures as fatal.
- Detects any repeated pagination signature, not only immediately repeated pages.
- Rejects partially malformed API pages instead of silently dropping rows.
- Optional per-address transaction cap prevents pathological memory growth.
- Optional frontier cap prevents accidental unbounded graph explosions.
- Stronger SQLite schema/version metadata and path-collision checks.
- Better cancellation/error propagation between workers and the writer.
- Writer keeps NDJSON as the durability authority and reconciles SQLite IDs at startup.
- More complete metrics, including retries, pages, API rows and frontier upgrades.
- Correct URL default (plain URL, not Markdown link syntax).

Additional reliability improvements in v19:
- Rejects malformed transaction rows instead of marking incomplete addresses done.
- Prevents HTTP retry backoff from occupying the connection semaphore.
- Rejects inconsistent state/output combinations instead of silently losing data.
- Repairs interrupted final NDJSON writes while rejecting earlier corrupt records.
- Detects unexpected worker failures and reports interrupted runs as incomplete.
- Validates finite delay settings and HTTP Retry-After values.

Additional reliability improvements in v20:
- Coordinates exclusive access to both the state database and output file.
- Prevents writer failures during shutdown from deadlocking the crawler.
- Enforces request rate limits at dispatch and shares server Retry-After cooldowns.
- Batches frontier updates, detects stable pagination cycles and bounds combined fetches.
- Refuses unbound existing output; preserves the durable schema and record IDs.

Additional improvements in v21:
- Rejects overlapping pages with unambiguous transaction identities and handles capped page sizes.
- Preserves request failure details and coordinates throttling even without Retry-After.
- Validates stored record identities before deduplication and avoids redundant SQLite writes.
- Bounds temporary writer serialization buffers and protects shutdown from repeated cancellation.
- Stops workers promptly without draining the remaining in-memory frontier on shutdown.
- Keeps v20 environment variables, durable schema and record ID format unchanged.

Required environment variables:
  ETHERSCAN_API_KEY=...
  START_ADDRESS=0x...

Common optional variables:
  ETHERSCAN_CHAIN_ID=1
  CRAWL_DEPTH=2
  CRAWL_WORKERS=8
  CRAWL_CONCURRENT_REQUESTS=8
  ETHERSCAN_RATE_LIMIT_PER_SEC=2.8
  ETHERSCAN_BURST_SIZE=3
  ETHERSCAN_PAGE_SIZE=1000
  OUTPUT_FILE=transactions.ndjson
  STATE_DB=transactions.state.sqlite3
  INCLUDE_INTERNAL_TXS=false
  SKIP_SELF_TRANSFERS=false
  RESET_STATE=false
  FSYNC_WRITES=false

Safety limits (0 = unlimited):
  MAX_PAGES_PER_ADDRESS=0  # per endpoint, including any page-size fallback
  MAX_TXS_PER_ADDRESS=0
  MAX_FRONTIER_ADDRESSES=0

Resume notes: use the matching state/output pair with existing semantic metadata. Persistent .crawler.lock files
are intentional; do not delete them while a crawler may be running. Increasing
CRAWL_DEPTH extends existing work; reducing it requires a reset for a smaller crawl.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import math
import os
import random
import re
import signal
import sqlite3
import time
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass, field, fields, replace
from email.utils import parsedate_to_datetime
from datetime import timezone
from pathlib import Path
from typing import Any, Iterable, Iterator, Optional, TypeVar
from urllib.parse import urlsplit

import aiofiles
import aiohttp


SCHEMA_VERSION = "17"
DEFAULT_BASE_URL = "https://api.etherscan.io/v2/api"
RETRYABLE_HTTP = {408, 425, 429, 500, 502, 503, 504}
ADDRESS_RE = re.compile(r"^0x[a-fA-F0-9]{40}$")
TX_HASH_RE = re.compile(r"^0x[a-fA-F0-9]{64}$")


# =============================================================================
# CONFIGURATION
# =============================================================================


def env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    value = raw.strip().lower()
    if value in {"1", "true", "yes", "y", "on"}:
        return True
    if value in {"0", "false", "no", "n", "off"}:
        return False
    raise ValueError(f"{name} must be a boolean, got {raw!r}")


def env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    return default if raw is None or not raw.strip() else int(raw)


def env_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    return default if raw is None or not raw.strip() else float(raw)


@dataclass(frozen=True, slots=True)
class Config:
    api_key: str = field(default_factory=lambda: os.getenv("ETHERSCAN_API_KEY", "").strip(), repr=False)
    base_url: str = field(default_factory=lambda: os.getenv("ETHERSCAN_BASE_URL", DEFAULT_BASE_URL).strip())
    chain_id: str = field(default_factory=lambda: os.getenv("ETHERSCAN_CHAIN_ID", "1").strip())
    start_address: str = field(default_factory=lambda: os.getenv("START_ADDRESS", "").strip())

    depth: int = field(default_factory=lambda: env_int("CRAWL_DEPTH", 2))
    workers: int = field(default_factory=lambda: env_int("CRAWL_WORKERS", 8))
    concurrent_requests: int = field(default_factory=lambda: env_int("CRAWL_CONCURRENT_REQUESTS", 8))
    writer_queue_size: int = field(default_factory=lambda: env_int("WRITER_QUEUE_SIZE", 2_000))

    rate_limit_per_sec: float = field(default_factory=lambda: env_float("ETHERSCAN_RATE_LIMIT_PER_SEC", 2.8))
    burst_size: int = field(default_factory=lambda: env_int("ETHERSCAN_BURST_SIZE", 3))

    request_timeout_sec: float = field(default_factory=lambda: env_float("ETHERSCAN_REQUEST_TIMEOUT", 30.0))
    connect_timeout_sec: float = field(default_factory=lambda: env_float("ETHERSCAN_CONNECT_TIMEOUT", 10.0))
    sock_read_timeout_sec: float = field(default_factory=lambda: env_float("ETHERSCAN_SOCK_READ_TIMEOUT", 30.0))
    max_request_retries: int = field(default_factory=lambda: env_int("ETHERSCAN_MAX_RETRIES", 8))
    max_address_retries: int = field(default_factory=lambda: env_int("ADDRESS_MAX_RETRIES", 3))
    retry_base_sec: float = field(default_factory=lambda: env_float("RETRY_BASE_SEC", 0.8))
    retry_cap_sec: float = field(default_factory=lambda: env_float("RETRY_CAP_SEC", 30.0))
    max_retry_after_sec: float = field(default_factory=lambda: env_float("MAX_RETRY_AFTER_SEC", 120.0))

    startblock: int = field(default_factory=lambda: env_int("ETHERSCAN_STARTBLOCK", 0))
    endblock: int = field(default_factory=lambda: env_int("ETHERSCAN_ENDBLOCK", 99_999_999))
    # Since 2026-07-01 Etherscan Free tier caps affected account endpoints at 1,000.
    page_size: int = field(default_factory=lambda: env_int("ETHERSCAN_PAGE_SIZE", 1_000))
    max_pages_per_address: int = field(default_factory=lambda: env_int("MAX_PAGES_PER_ADDRESS", 0))
    max_txs_per_address: int = field(default_factory=lambda: env_int("MAX_TXS_PER_ADDRESS", 0))
    max_frontier_addresses: int = field(default_factory=lambda: env_int("MAX_FRONTIER_ADDRESSES", 0))

    output_file: Path = field(default_factory=lambda: Path(os.getenv("OUTPUT_FILE", "transactions.ndjson").strip()))
    state_db: Path = field(default_factory=lambda: Path(os.getenv("STATE_DB", "transactions.state.sqlite3").strip()))
    fsync_writes: bool = field(default_factory=lambda: env_bool("FSYNC_WRITES", False))
    sqlite_synchronous: str = field(default_factory=lambda: os.getenv("SQLITE_SYNCHRONOUS", "NORMAL").strip().upper())

    include_internal_txs: bool = field(default_factory=lambda: env_bool("INCLUDE_INTERNAL_TXS", False))
    skip_self_transfers: bool = field(default_factory=lambda: env_bool("SKIP_SELF_TRANSFERS", False))
    reset_state: bool = field(default_factory=lambda: env_bool("RESET_STATE", False))
    log_every_sec: float = field(default_factory=lambda: env_float("LOG_EVERY_SEC", 5.0))

    def validate(self) -> None:
        errors: list[str] = []
        if not self.api_key:
            errors.append("ETHERSCAN_API_KEY is missing")
        if not self.start_address:
            errors.append("START_ADDRESS is missing")
        elif not normalize_address(self.start_address):
            errors.append("START_ADDRESS is not a valid EVM address")
        if not self.chain_id.isascii() or (parse_nonnegative_int(self.chain_id) or 0) <= 0:
            errors.append("ETHERSCAN_CHAIN_ID must be a positive integer")
        if self.depth < 1:
            errors.append("CRAWL_DEPTH must be >= 1")
        if self.workers < 1 or self.concurrent_requests < 1:
            errors.append("CRAWL_WORKERS and CRAWL_CONCURRENT_REQUESTS must be >= 1")
        if not math.isfinite(self.rate_limit_per_sec) or self.rate_limit_per_sec <= 0 or self.burst_size < 1:
            errors.append("rate limit must be > 0 and burst size must be >= 1")
        if self.max_request_retries < 1 or self.max_address_retries < 0:
            errors.append("retry counts are invalid")
        if any(not math.isfinite(value) or value <= 0 for value in (
            self.request_timeout_sec, self.connect_timeout_sec, self.sock_read_timeout_sec
        )):
            errors.append("HTTP timeout values must be positive")
        if (not math.isfinite(self.retry_base_sec) or not math.isfinite(self.retry_cap_sec)
                or self.retry_base_sec <= 0 or self.retry_cap_sec < self.retry_base_sec):
            errors.append("retry delay values are invalid")
        if not math.isfinite(self.max_retry_after_sec) or self.max_retry_after_sec <= 0:
            errors.append("MAX_RETRY_AFTER_SEC must be positive")
        if self.writer_queue_size < 1:
            errors.append("WRITER_QUEUE_SIZE must be >= 1")
        if not math.isfinite(self.log_every_sec) or self.log_every_sec <= 0:
            errors.append("LOG_EVERY_SEC must be positive")
        try:
            url = urlsplit(self.base_url)
            if (url.scheme not in {"http", "https"} or not url.hostname
                    or url.username is not None or url.password is not None
                    or url.fragment or url.port == 0):
                raise ValueError
        except ValueError:
            errors.append("ETHERSCAN_BASE_URL must be a valid HTTP(S) URL without credentials or fragment")
        if not (1 <= self.page_size <= 10_000):
            errors.append("ETHERSCAN_PAGE_SIZE must be between 1 and 10000")
        if self.startblock < 0 or self.endblock < self.startblock:
            errors.append("invalid ETHERSCAN_STARTBLOCK/ETHERSCAN_ENDBLOCK range")
        if self.max_pages_per_address < 0 or self.max_txs_per_address < 0:
            errors.append("MAX_PAGES_PER_ADDRESS/MAX_TXS_PER_ADDRESS cannot be negative")
        if self.max_frontier_addresses < 0:
            errors.append("MAX_FRONTIER_ADDRESSES cannot be negative")
        if self.sqlite_synchronous not in {"OFF", "NORMAL", "FULL", "EXTRA"}:
            errors.append("SQLITE_SYNCHRONOUS must be OFF, NORMAL, FULL, or EXTRA")

        try:
            paths = [self.output_file, self.state_db,
                     *state_sidecars(self.state_db),
                     lock_path(self.output_file), lock_path(self.state_db)]
            resolved = [path.resolve() for path in paths]
            if len(set(resolved)) != len(resolved):
                errors.append("OUTPUT_FILE, STATE_DB, and their sidecars must not collide")
            identities = set()
            for path in paths:
                if path.is_symlink() and path not in {self.output_file, self.state_db}:
                    errors.append(f"Symlink sidecars are not supported: {path}")
                if path.exists():
                    stat = path.stat()
                    if not path.is_file():
                        errors.append(f"Expected a regular file: {path}")
                    identity = (stat.st_dev, stat.st_ino)
                    if stat.st_ino and identity in identities:
                        errors.append(f"File paths alias the same underlying file: {path}")
                    identities.add(identity)
                    if stat.st_nlink > 1:
                        errors.append(f"Hard-linked crawl files are not supported: {path}")
        except (OSError, RuntimeError) as exc:
            errors.append(f"Cannot validate file paths: {exc}")

        if errors:
            raise RuntimeError("Invalid configuration:\n- " + "\n- ".join(errors))


CFG = Config()

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger("etherscan-bfs")


# =============================================================================
# MODELS
# =============================================================================


@dataclass(frozen=True, slots=True)
class WorkItem:
    address: str
    depth: int


@dataclass(frozen=True, slots=True)
class Transaction:
    record_id: str
    hash: str
    from_addr: str
    to_addr: str
    value_wei: str
    value_eth: str
    timestamp: int
    block_number: int
    kind: str
    trace_id: str = ""
    is_error: str = ""


@dataclass(slots=True)
class FetchOutcome:
    ok: bool
    transactions: list[dict[str, Any]] = field(default_factory=list)
    error: str = ""


@dataclass(slots=True)
class WriteRequest:
    transactions: list[Transaction]
    done: asyncio.Future[int]


@dataclass(slots=True)
class Stats:
    started_monotonic: float = field(default_factory=time.monotonic)
    requests: int = 0
    request_retries: int = 0
    pages: int = 0
    api_rows: int = 0
    http_errors: int = 0
    soft_errors: int = 0
    addresses_done: int = 0
    addresses_failed: int = 0
    address_retries: int = 0
    frontier_inserted: int = 0
    frontier_upgraded: int = 0
    tx_observed: int = 0
    tx_written: int = 0
    tx_duplicates: int = 0
    malformed_transactions: int = 0


class FatalAPIError(RuntimeError):
    pass


class RequestExhaustedError(RuntimeError):
    """The request retry budget was exhausted without a usable response."""


class FrontierLimitError(RuntimeError):
    pass


class SafetyLimitError(RuntimeError):
    """A configured crawl bound was reached; allow recovery after raising it."""


class MalformedTransactionError(ValueError):
    """Explorer returned a transaction that cannot safely be written or traversed."""


# =============================================================================
# UTILITIES
# =============================================================================


def normalize_address(address: Any) -> Optional[str]:
    if not isinstance(address, str):
        return None
    value = address.strip()
    if not ADDRESS_RE.fullmatch(value):
        return None
    return value.lower()


def safe_int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError, OverflowError):
        return default


def parse_nonnegative_int(value: Any) -> Optional[int]:
    """Require an unsigned base-10 integer, not a truncated float or a bool."""
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value if value >= 0 else None
    if isinstance(value, str) and value.isascii() and value.isdecimal():
        try:
            return int(value)
        except ValueError:  # Includes Python's configured digit-length limit.
            return None
    return None


def wei_to_eth_str(value: Any) -> str:
    """Convert wei exactly: Decimal's default precision can round large balances."""
    wei = parse_nonnegative_int(value)
    if wei is None:
        return "0"
    whole, fraction = divmod(wei, 10**18)
    if fraction == 0:
        return str(whole)
    return f"{whole}.{fraction:018d}".rstrip("0")


def transaction_record_id(tx: dict[str, Any], kind: str) -> str:
    tx_hash = str(tx.get("hash", "")).strip().lower()
    if kind == "internal":
        trace_id = str(tx.get("traceId", "")).strip()
        if not trace_id:
            # Explorer-compatible APIs occasionally omit traceId. Hashing a broad set of
            # trace fields avoids huge record IDs while keeping fallback identity stable.
            fallback = "\x1f".join(
                str(tx.get(key, ""))
                for key in (
                    "blockNumber", "transactionIndex", "type", "callType", "from", "to",
                    "contractAddress", "value", "gas", "gasUsed", "input", "isError",
                )
            )
            trace_id = "fallback-" + hashlib.sha256(fallback.encode("utf-8")).hexdigest()[:24]
        return f"internal:{tx_hash}:{trace_id}"
    return f"normal:{tx_hash}"


def full_jitter_delay(attempt: int, base: float, cap: float) -> float:
    exponent = min(attempt, 30)
    return random.uniform(0.0, min(cap, base * (2**exponent)))


def parse_retry_after(value: Optional[str], cap: float) -> Optional[float]:
    if not value:
        return None
    try:
        delay = float(value)
        if not math.isfinite(delay):
            return None
        return min(cap, max(0.0, delay))
    except ValueError:
        try:
            retry_at = parsedate_to_datetime(value)
            if retry_at.tzinfo is None:
                retry_at = retry_at.replace(tzinfo=timezone.utc)
            return min(cap, max(0.0, retry_at.timestamp() - time.time()))
        except (TypeError, ValueError, OverflowError, OSError):
            return None


def is_no_transactions(data: dict[str, Any]) -> bool:
    result = data.get("result")
    status = str(data.get("status", ""))
    message = str(data.get("message", "")).strip().lower()
    result_text = result.strip().lower() if isinstance(result, str) else ""
    if status == "0":
        # A NOTOK response with an empty list is still an API error unless it
        # explicitly reports no transactions; otherwise rows could be lost.
        return ("no transactions found" in {message, result_text}
                and (result == [] or (isinstance(result, str) and result_text in {"", "no transactions found"})))
    return status == "1" and result == []


def api_error_text(data: dict[str, Any], *, redact: bool = True) -> str:
    parts = (
        str(data.get("message", "")).strip(),
        str(data.get("result", "")).strip(),
    )
    message = " | ".join(part for part in parts if part)
    return redact_secret(message) if redact else message


def redact_secret(text: str) -> str:
    return text.replace(CFG.api_key, "[REDACTED]") if CFG.api_key else text


def classify_api_error(data: dict[str, Any]) -> str:
    text = api_error_text(data, redact=False).lower()
    if any(token in text for token in (
        "rate limit", "max rate limit", "too many requests", "temporarily unavailable",
        "timeout", "server busy", "try again", "query timeout",
    )):
        return "retryable"
    if any(token in text for token in (
        "invalid api key", "missing api key", "unsupported chainid", "unsupported chain id",
        "missing chainid", "deprecated v1", "invalid action", "invalid module",
        "invalid address format", "invalid startblock", "invalid endblock",
    )):
        return "fatal"
    return "other"


def build_params(
    address: str, action: str, page: int, *, page_size: Optional[int] = None
) -> dict[str, str | int]:
    return {
        "chainid": CFG.chain_id,
        "module": "account",
        "action": action,
        "address": address,
        "startblock": CFG.startblock,
        "endblock": CFG.endblock,
        "page": page,
        "offset": CFG.page_size if page_size is None else page_size,
        "sort": "asc",
        "apikey": CFG.api_key,
    }


def state_semantics(start_address: str) -> dict[str, Any]:
    # Changing any of these can make previously completed addresses semantically stale.
    return {
        "schema_version": SCHEMA_VERSION,
        "chain_id": CFG.chain_id,
        "start_address": start_address,
        "startblock": CFG.startblock,
        "endblock": CFG.endblock,
        "include_internal_txs": CFG.include_internal_txs,
        "skip_self_transfers": CFG.skip_self_transfers,
    }


# =============================================================================
# RATE LIMITER
# =============================================================================


class TokenBucket:
    def __init__(self, rate: float, capacity: int) -> None:
        self.rate = rate
        self.capacity = float(capacity)
        self.tokens = float(capacity)
        self.updated = time.monotonic()
        self.lock = asyncio.Lock()
        self.paused_until = 0.0

    def defer(self, delay: float) -> None:
        # Called from the same event loop; no await between read and update.
        self.paused_until = max(self.paused_until, time.monotonic() + delay)

    async def acquire(self, stop_event: asyncio.Event) -> bool:
        while not stop_event.is_set():
            async with self.lock:
                now = time.monotonic()
                self.tokens = min(
                    self.capacity,
                    self.tokens + (now - self.updated) * self.rate,
                )
                self.updated = now
                if stop_event.is_set():
                    return False
                if now >= self.paused_until and self.tokens >= 1.0:
                    self.tokens -= 1.0
                    return True
                delay = max(self.paused_until - now, (1.0 - self.tokens) / self.rate)
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=delay)
            except asyncio.TimeoutError:
                pass
        return False


# =============================================================================
# SQLITE STATE
# =============================================================================


class StateStore:
    def __init__(self, path: Path, stats: Stats) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        self.stats = stats
        self.conn = sqlite3.connect(path, timeout=30.0, isolation_level=None)
        try:
            self.conn.execute("PRAGMA journal_mode=WAL")
            self.conn.execute(f"PRAGMA synchronous={CFG.sqlite_synchronous}")
            self.conn.execute("PRAGMA busy_timeout=30000")
            self.conn.execute("PRAGMA foreign_keys=ON")
            self.conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS metadata (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS addresses (
                    address TEXT PRIMARY KEY,
                    depth INTEGER NOT NULL CHECK(depth >= 1),
                    status TEXT NOT NULL CHECK(status IN ('queued','in_progress','done','failed')),
                    attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts >= 0),
                    last_error TEXT NOT NULL DEFAULT '',
                    updated_at INTEGER NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_addresses_status_depth
                    ON addresses(status, depth DESC);

                CREATE TABLE IF NOT EXISTS transaction_ids (
                    record_id TEXT PRIMARY KEY,
                    created_at INTEGER NOT NULL
                );
                """
            )
        except BaseException:
            self.conn.close()
            raise

    def close(self) -> None:
        self.conn.close()

    def reset(self) -> None:
        self.conn.executescript(
            "BEGIN IMMEDIATE; DELETE FROM addresses; DELETE FROM transaction_ids; "
            "DELETE FROM metadata; COMMIT;"
        )

    def bind_semantics(self, semantics: dict[str, Any], *, output_nonempty: bool = False) -> None:
        encoded = {key: json.dumps(value, sort_keys=True) for key, value in semantics.items()}
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            existing = dict(self.conn.execute("SELECT key, value FROM metadata").fetchall())
            if not existing:
                if output_nonempty or self.frontier_count() or self.conn.execute(
                    "SELECT 1 FROM transaction_ids LIMIT 1"
                ).fetchone():
                    raise RuntimeError(
                        "Existing crawl data has no semantic metadata. Restore the matching "
                        "state/output pair or use RESET_STATE=true."
                    )
                self.conn.executemany(
                    "INSERT INTO metadata(key, value) VALUES (?, ?)",
                    encoded.items(),
                )
            else:
                mismatches: list[str] = []
                for key, expected in encoded.items():
                    actual = existing.get(key)
                    if actual != expected:
                        mismatches.append(
                            f"{key}: state={actual!r}, current={expected!r}"
                        )
                if mismatches:
                    raise RuntimeError(
                        "STATE_DB belongs to incompatible crawl semantics. "
                        "Use the original configuration or RESET_STATE=true.\n- "
                        + "\n- ".join(mismatches)
                    )
            self.conn.execute("COMMIT")
        except Exception:
            self.conn.execute("ROLLBACK")
            raise

    def recover(self) -> int:
        now = int(time.time())
        cur = self.conn.execute(
            "UPDATE addresses SET status='queued', updated_at=? WHERE status='in_progress'",
            (now,),
        )
        return max(0, cur.rowcount)

    def frontier_count(self) -> int:
        row = self.conn.execute("SELECT COUNT(*) FROM addresses").fetchone()
        return int(row[0]) if row else 0

    def enqueue(self, address: str, depth: int) -> bool:
        return bool(self.enqueue_many((address,), depth))

    def enqueue_many(self, addresses: Iterable[str], depth: int) -> list[WorkItem]:
        """Atomically insert/upgrade a batch and return needed queue wake-ups."""
        now = int(time.time())
        wakeups: list[WorkItem] = []
        inserted = upgraded = 0
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            count = self.frontier_count() if CFG.max_frontier_addresses else 0
            for address in addresses:
                row = self.conn.execute(
                    "SELECT depth, status FROM addresses WHERE address=?", (address,)
                ).fetchone()
                if row is None:
                    if CFG.max_frontier_addresses and count >= CFG.max_frontier_addresses:
                        raise FrontierLimitError(
                            f"MAX_FRONTIER_ADDRESSES={CFG.max_frontier_addresses} reached"
                        )
                    self.conn.execute(
                        """INSERT INTO addresses(address, depth, status, attempts, last_error, updated_at)
                           VALUES (?, ?, 'queued', 0, '', ?)""", (address, depth, now)
                    )
                    count += 1
                    inserted += 1
                    wakeups.append(WorkItem(address, depth))
                elif depth > int(row[0]):
                    status = str(row[1])
                    new_status = "in_progress" if status == "in_progress" else "queued"
                    self.conn.execute(
                        """UPDATE addresses SET depth=?, status=?, attempts=0, last_error='', updated_at=?
                           WHERE address=?""", (depth, new_status, now, address)
                    )
                    upgraded += 1
                    # Existing queued work already has a token. Active work requeues on completion.
                    if status in {"done", "failed"}:
                        wakeups.append(WorkItem(address, depth))
            self.conn.execute("COMMIT")
        except BaseException:
            self.conn.execute("ROLLBACK")
            raise
        self.stats.frontier_inserted += inserted
        self.stats.frontier_upgraded += upgraded
        return wakeups

    def queued_items(self) -> list[WorkItem]:
        rows = self.conn.execute(
            "SELECT address, depth FROM addresses WHERE status='queued' ORDER BY depth DESC, address"
        ).fetchall()
        return [WorkItem(address=str(row[0]), depth=int(row[1])) for row in rows]

    def claim(self, address: str) -> Optional[WorkItem]:
        now = int(time.time())
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            row = self.conn.execute(
                "SELECT depth, status FROM addresses WHERE address=?", (address,)
            ).fetchone()
            if row is None or str(row[1]) != "queued":
                self.conn.execute("COMMIT")
                return None

            depth = int(row[0])
            cur = self.conn.execute(
                """
                UPDATE addresses
                SET status='in_progress', updated_at=?
                WHERE address=? AND status='queued'
                """,
                (now, address),
            )
            self.conn.execute("COMMIT")
            if cur.rowcount != 1:
                return None
            return WorkItem(address=address, depth=depth)
        except Exception:
            self.conn.execute("ROLLBACK")
            raise

    def complete(self, item: WorkItem) -> Optional[WorkItem]:
        now = int(time.time())
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            row = self.conn.execute(
                "SELECT depth, status FROM addresses WHERE address=?", (item.address,)
            ).fetchone()
            if row is None:
                self.conn.execute("COMMIT")
                return None

            durable_depth, status = int(row[0]), str(row[1])
            if status != "in_progress":
                self.conn.execute("COMMIT")
                return None

            if durable_depth > item.depth:
                self.conn.execute(
                    """
                    UPDATE addresses
                    SET status='queued', attempts=0, last_error='', updated_at=?
                    WHERE address=?
                    """,
                    (now, item.address),
                )
                self.conn.execute("COMMIT")
                return WorkItem(item.address, durable_depth)

            self.conn.execute(
                """
                UPDATE addresses
                SET status='done', attempts=0, last_error='', updated_at=?
                WHERE address=?
                """,
                (now, item.address),
            )
            self.conn.execute("COMMIT")
            return None
        except Exception:
            self.conn.execute("ROLLBACK")
            raise

    def mark_retry_or_failed(self, item: WorkItem, error: str) -> Optional[WorkItem]:
        now = int(time.time())
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            row = self.conn.execute(
                "SELECT depth, attempts, status FROM addresses WHERE address=?",
                (item.address,),
            ).fetchone()
            if row is None:
                self.conn.execute("COMMIT")
                return None

            durable_depth, old_attempts, status = int(row[0]), int(row[1]), str(row[2])
            # Do not overwrite a state another path has already moved away from in_progress.
            if status != "in_progress":
                self.conn.execute("COMMIT")
                return None

            # Failure at a superseded depth must not consume the new depth's budget.
            attempts = 0 if durable_depth > item.depth else old_attempts + 1
            retry = attempts <= CFG.max_address_retries
            self.conn.execute(
                """
                UPDATE addresses
                SET status=?, attempts=?, last_error=?, updated_at=?
                WHERE address=?
                """,
                (
                    "queued" if retry else "failed",
                    attempts,
                    error[:1000],
                    now,
                    item.address,
                ),
            )
            self.conn.execute("COMMIT")
            return WorkItem(item.address, durable_depth) if retry else None
        except Exception:
            self.conn.execute("ROLLBACK")
            raise

    def assert_output_consistent(self, output_ids: set[str]) -> int:
        """NDJSON is authoritative: never resume with durable IDs missing from it."""
        indexed_count = self.conn.execute("SELECT COUNT(*) FROM transaction_ids").fetchone()[0]
        if indexed_count > len(output_ids):
            raise RuntimeError(
                "STATE_DB contains transaction IDs absent from OUTPUT_FILE. "
                "Restore the original output or use RESET_STATE=true."
            )
        if indexed_count:
            for (record_id,) in self.conn.execute("SELECT record_id FROM transaction_ids"):
                if record_id not in output_ids:
                    raise RuntimeError(
                        "STATE_DB contains transaction IDs absent from OUTPUT_FILE. "
                        "Restore the original output or use RESET_STATE=true."
                    )
        return indexed_count

    def insert_transaction_ids(self, ids: Iterable[str]) -> int:
        now = int(time.time())
        before = self.conn.total_changes
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            self.conn.executemany(
                "INSERT OR IGNORE INTO transaction_ids(record_id, created_at) VALUES (?, ?)",
                ((record_id, now) for record_id in ids),
            )
            self.conn.execute("COMMIT")
        except BaseException:
            self.conn.execute("ROLLBACK")
            raise
        return self.conn.total_changes - before

    def counts(self) -> dict[str, int]:
        result = {"queued": 0, "in_progress": 0, "done": 0, "failed": 0}
        for status, count in self.conn.execute(
            "SELECT status, COUNT(*) FROM addresses GROUP BY status"
        ):
            result[str(status)] = int(count)
        return result


# =============================================================================
# HTTP CLIENT
# =============================================================================


class EtherscanClient:
    def __init__(
        self,
        session: aiohttp.ClientSession,
        semaphore: asyncio.Semaphore,
        limiter: TokenBucket,
        stop_event: asyncio.Event,
        stats: Stats,
    ) -> None:
        self.session = session
        self.semaphore = semaphore
        self.limiter = limiter
        self.stop_event = stop_event
        self.stats = stats

    async def _sleep_or_stop(self, delay: float) -> bool:
        if delay <= 0:
            return not self.stop_event.is_set()
        try:
            await asyncio.wait_for(self.stop_event.wait(), timeout=delay)
            return False
        except asyncio.TimeoutError:
            return True

    async def _request(self, params: dict[str, Any]) -> Optional[dict[str, Any]]:
        last_error = "request failed"
        for attempt in range(CFG.max_request_retries):
            if self.stop_event.is_set():
                return None
            retry_delay: Optional[float] = None
            try:
                # Backoff happens after leaving this semaphore: a throttled request
                # must not keep other workers from using the available connections.
                async with self.semaphore:
                    # Acquire the token after the semaphore: tokens must not accumulate
                    # in a backlog of workers waiting for a connection slot.
                    if not await self.limiter.acquire(self.stop_event):
                        return None
                    if attempt:
                        self.stats.request_retries += 1
                    self.stats.requests += 1
                    async with self.session.get(CFG.base_url, params=params, allow_redirects=False) as response:
                        status = response.status
                        if status in RETRYABLE_HTTP:
                            self.stats.http_errors += 1
                            last_error = f"HTTP {status}"
                            retry_delay = parse_retry_after(
                                response.headers.get("Retry-After"), CFG.max_retry_after_sec
                            )
                            if status in {429, 503}:
                                if retry_delay is None:
                                    retry_delay = min(
                                        CFG.retry_cap_sec,
                                        max(CFG.retry_base_sec, full_jitter_delay(
                                            attempt, CFG.retry_base_sec, CFG.retry_cap_sec
                                        )),
                                    )
                                self.limiter.defer(retry_delay)
                        elif status in {401, 403}:
                            self.stats.http_errors += 1
                            raise FatalAPIError(f"HTTP {status}: access denied")
                        elif status != 200:
                            self.stats.http_errors += 1
                            last_error = f"HTTP {status}"
                            if 300 <= status < 500:
                                raise FatalAPIError(last_error)
                        else:
                            try:
                                data = await response.json(content_type=None)
                            except (aiohttp.ContentTypeError, ValueError) as exc:
                                self.stats.http_errors += 1
                                last_error = f"invalid JSON: {type(exc).__name__}"
                            else:
                                if not isinstance(data, dict):
                                    self.stats.http_errors += 1
                                    last_error = (
                                        f"unexpected JSON root type: {type(data).__name__}"
                                    )
                                elif str(data.get("status", "")) == "0" and not is_no_transactions(data):
                                    classification = classify_api_error(data)
                                    message = api_error_text(data) or "unknown Etherscan API error"
                                    if classification == "fatal":
                                        raise FatalAPIError(message)
                                    if classification != "retryable":
                                        raise FatalAPIError(
                                            f"Non-retryable Etherscan API error: {message}"
                                        )
                                    self.stats.soft_errors += 1
                                    last_error = message
                                    raw_error = api_error_text(data, redact=False).lower()
                                    if any(token in raw_error for token in ("rate limit", "too many requests")):
                                        retry_delay = min(
                                            CFG.retry_cap_sec,
                                            max(CFG.retry_base_sec, full_jitter_delay(
                                                attempt, CFG.retry_base_sec, CFG.retry_cap_sec
                                            )),
                                        )
                                        self.limiter.defer(retry_delay)
                                elif str(data.get("status", "")) not in {"0", "1"}:
                                    self.stats.soft_errors += 1
                                    last_error = "missing or invalid Etherscan response status"
                                else:
                                    return data
            except FatalAPIError:
                raise
            except (aiohttp.InvalidURL, aiohttp.ClientConnectorCertificateError) as exc:
                raise FatalAPIError(f"Invalid API URL or TLS certificate ({type(exc).__name__})") from None
            except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
                self.stats.http_errors += 1
                # aiohttp exceptions can contain the complete URL (including apikey).
                last_error = type(exc).__name__

            if attempt + 1 >= CFG.max_request_retries:
                break
            delay = retry_delay if retry_delay is not None else full_jitter_delay(
                attempt, CFG.retry_base_sec, CFG.retry_cap_sec
            )
            if not await self._sleep_or_stop(delay):
                return None

        logger.debug(
            "Request exhausted retries action=%s address=%s: %s",
            params.get("action"), params.get("address"), redact_secret(last_error),
        )
        raise RequestExhaustedError(redact_secret(last_error))

    async def fetch_action(self, address: str, action: str, *, prior_rows: int = 0) -> FetchOutcome:
        result: list[dict[str, Any]] = []
        page = 1
        pages_requested = 0
        page_size = CFG.page_size
        kind = "internal" if action == "txlistinternal" else "normal"
        seen_signatures: set[str] = set()
        seen_explicit_ids: set[str] = set()

        while not self.stop_event.is_set():
            if CFG.max_pages_per_address and pages_requested >= CFG.max_pages_per_address:
                raise SafetyLimitError(f"MAX_PAGES_PER_ADDRESS exceeded for {action}")

            pages_requested += 1
            try:
                data = await self._request(build_params(address, action, page, page_size=page_size))
            except RequestExhaustedError as exc:
                return FetchOutcome(ok=False, error=f"{action} page {page}: {exc}")
            if data is None:
                return FetchOutcome(ok=False, error=f"request failed for {action} page {page}")
            self.stats.pages += 1

            if is_no_transactions(data):
                return FetchOutcome(ok=True, transactions=result)

            page_rows = data.get("result")
            if not isinstance(page_rows, list):
                return FetchOutcome(
                    ok=False,
                    error=f"unexpected result for {action}: {api_error_text(data)[:300]}",
                )
            if any(not isinstance(row, dict) for row in page_rows):
                return FetchOutcome(
                    ok=False,
                    error=f"malformed row(s) for {action} page {page}",
                )

            valid_rows: list[dict[str, Any]] = page_rows
            self.stats.api_rows += len(valid_rows)
            if len(valid_rows) > page_size:
                return FetchOutcome(ok=False, error=f"oversized API page for {action} page {page}")

            # A server may silently clamp a larger requested offset to 1,000.
            # Restart with the explicit supported size rather than mistaking a capped
            # page for EOF or assuming how the server computes the next offset.
            if page_size > 1_000 and len(valid_rows) == 1_000:
                logger.warning("Possible server page-size cap for %s; restarting %s with offset=1000", address, action)
                page_size = 1_000
                page = 1
                result.clear()
                seen_signatures.clear()
                seen_explicit_ids.clear()
                continue

            if valid_rows:
                # Confirmations and other incidental API fields can change on retry.
                # Compare the complete multiset of durable record identities instead.
                identity: list[str] = []
                explicit_ids: set[str] = set()
                for row in valid_rows:
                    record_id = transaction_record_id(row, kind)
                    identity.append(record_id)
                    # Fallback internal IDs can collide for indistinguishable traces;
                    # preserve their existing deduplication semantics.
                    trace = row.get("traceId")
                    if kind == "normal" or (trace is not None and str(trace).strip()):
                        if record_id in explicit_ids or record_id in seen_explicit_ids:
                            return FetchOutcome(
                                ok=False, error=f"duplicate or overlapping transaction IDs for {action} page {page}"
                            )
                        explicit_ids.add(record_id)
                seen_explicit_ids.update(explicit_ids)
                identity.sort()
                signature = hashlib.sha256(
                    json.dumps(identity, separators=(",", ":")).encode("utf-8")
                ).hexdigest()
                if signature in seen_signatures:
                    return FetchOutcome(
                        ok=False,
                        error=f"pagination cycle detected for {action} page {page}",
                    )
                seen_signatures.add(signature)

            if CFG.max_txs_per_address and prior_rows + len(result) + len(valid_rows) > CFG.max_txs_per_address:
                raise SafetyLimitError(
                    f"MAX_TXS_PER_ADDRESS={CFG.max_txs_per_address} exceeded for {action}"
                )

            result.extend(valid_rows)
            if len(page_rows) < page_size:
                return FetchOutcome(ok=True, transactions=result)
            page += 1

        return FetchOutcome(ok=False, error="shutdown")

    async def fetch_transactions(self, address: str) -> FetchOutcome:
        normal = await self.fetch_action(address, "txlist")
        if not normal.ok:
            return normal
        for tx in normal.transactions:
            tx["_kind"] = "normal"

        if not CFG.include_internal_txs:
            return normal

        internal = await self.fetch_action(address, "txlistinternal", prior_rows=len(normal.transactions))
        if not internal.ok:
            return internal
        for tx in internal.transactions:
            tx["_kind"] = "internal"

        normal.transactions.extend(internal.transactions)
        return normal


# =============================================================================
# WRITER
# =============================================================================


def output_record_id(row: Any) -> str:
    if not isinstance(row, dict):
        raise ValueError("expected a JSON object")
    record_id = row.get("record_id")
    tx_hash = row.get("hash")
    kind = row.get("kind")
    if record_id in (None, ""):
        if kind not in (None, "normal") or not isinstance(tx_hash, str) or not TX_HASH_RE.fullmatch(tx_hash):
            raise ValueError("missing transaction record ID")
        return f"normal:{tx_hash.lower()}"  # Legacy normal-only output.
    if not isinstance(record_id, str):
        raise ValueError("invalid transaction record ID")
    parts = record_id.split(":", 2)
    if (len(parts) < 2 or not TX_HASH_RE.fullmatch(parts[1])
            or parts[1] != parts[1].lower()
            or not ((parts[0] == "normal" and len(parts) == 2)
                    or (parts[0] == "internal" and len(parts) == 3 and parts[2].strip()))):
        raise ValueError("invalid transaction record ID")
    if tx_hash is not None and (not isinstance(tx_hash, str) or tx_hash.lower() != parts[1]):
        raise ValueError("record ID does not match transaction hash")
    if kind is not None and kind != parts[0]:
        raise ValueError("record ID does not match transaction kind")
    return record_id


def scan_output_ids(path: Path) -> set[str]:
    ids: set[str] = set()
    if not path.exists():
        return ids

    logger.info("Scanning existing output for restart dedupe: %s", path)
    with path.open("rb+") as file:
        offset = 0
        for line_no, line in enumerate(file, start=1):
            end_offset = offset + len(line)
            if not line.strip():
                if not line.endswith(b"\n"):
                    # An interrupted whitespace-only append is not a record.
                    file.truncate(offset)
                    file.flush()
                    if CFG.fsync_writes:
                        os.fsync(file.fileno())
                offset = end_offset
                continue
            try:
                row = json.loads(line)
            except (UnicodeDecodeError, ValueError, TypeError) as exc:
                # Binary iteration can only return a non-terminated line at EOF.
                if not line.endswith(b"\n"):
                    file.truncate(offset)
                    file.flush()
                    if CFG.fsync_writes:
                        os.fsync(file.fileno())
                    logger.warning("Discarded interrupted trailing NDJSON line %s: %s", line_no, exc)
                    break
                raise RuntimeError(f"Corrupt OUTPUT_FILE line {line_no}: {exc}") from exc
            # A complete JSON value with an invalid identity is corruption, not an
            # interrupted append. Do not silently truncate it, even at EOF.
            try:
                ids.add(output_record_id(row))
            except ValueError as exc:
                raise RuntimeError(f"Corrupt OUTPUT_FILE line {line_no}: {exc}") from exc
            if not line.endswith(b"\n"):
                file.seek(end_offset)
                file.write(b"\n")
                file.flush()
                if CFG.fsync_writes:
                    os.fsync(file.fileno())
                logger.warning("Restored missing newline in final output record")
                break
            offset = end_offset
    logger.info("Loaded %s output record IDs", len(ids))
    return ids


T = TypeVar("T")


async def await_protected(task: asyncio.Task[T]) -> T:
    """Wait for a critical task even if its caller is cancelled repeatedly."""
    cancelled = False
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            if task.cancelled():
                raise
            cancelled = True
        except Exception:
            break  # Retrieve the original exception below.
    if cancelled:
        # Retrieve failures to avoid unhandled-task warnings, but preserve cancellation.
        if not task.cancelled():
            task.exception()
        raise asyncio.CancelledError
    return task.result()


async def load_output_ids(path: Path) -> set[str]:
    # Keep the file lock until the background scanner stops touching the file.
    return await await_protected(asyncio.create_task(asyncio.to_thread(scan_output_ids, path)))


TRANSACTION_FIELDS = tuple(field.name for field in fields(Transaction))
WRITER_CHUNK_SIZE = 1_000


def serialize_transaction(tx: Transaction) -> str:
    # All fields are scalar; asdict's recursive deep copies are unnecessary.
    return json.dumps(
        {name: getattr(tx, name) for name in TRANSACTION_FIELDS},
        ensure_ascii=True, separators=(",", ":"),
    ) + "\n"


async def writer_loop(
    store: StateStore,
    queue: asyncio.Queue[Optional[WriteRequest]],
    output_ids: set[str],
    stats: Stats,
) -> None:
    CFG.output_file.parent.mkdir(parents=True, exist_ok=True)
    async with aiofiles.open(CFG.output_file, "a", encoding="utf-8", newline="\n") as file:
        while True:
            request = await queue.get()
            try:
                if request is None:
                    return

                unique: dict[str, Transaction] = {}
                for tx in request.transactions:
                    unique.setdefault(tx.record_id, tx)

                to_append = [
                    tx for tx in unique.values() if tx.record_id not in output_ids
                ]

                # NDJSON is authoritative. Persist it first. Only after the append is
                # flushed do we mirror IDs into SQLite. If the process dies in-between,
                # startup rescans NDJSON and repairs SQLite without duplicating output.
                if to_append:
                    for offset in range(0, len(to_append), WRITER_CHUNK_SIZE):
                        payload = "".join(
                            serialize_transaction(tx)
                            for tx in to_append[offset:offset + WRITER_CHUNK_SIZE]
                        )
                        await file.write(payload)
                    await file.flush()
                    if CFG.fsync_writes:
                        await asyncio.to_thread(os.fsync, file.fileno())
                    output_ids.update(tx.record_id for tx in to_append)

                if to_append:
                    store.insert_transaction_ids(tx.record_id for tx in to_append)
                appended = len(to_append)
                stats.tx_written += appended
                stats.tx_duplicates += len(request.transactions) - appended
                if not request.done.done():
                    request.done.set_result(appended)
            except asyncio.CancelledError:
                if request is not None and not request.done.done():
                    request.done.cancel()
                raise
            except Exception as exc:
                if request is not None and not request.done.done():
                    request.done.set_exception(exc)
                raise
            finally:
                queue.task_done()


# =============================================================================
# CRAWL WORKERS
# =============================================================================


def parse_transactions(
    rows: list[dict[str, Any]], stats: Stats
) -> tuple[list[Transaction], set[str]]:
    records: list[Transaction] = []
    neighbors: set[str] = set()

    def malformed(index: int, reason: str) -> None:
        stats.malformed_transactions += 1
        raise MalformedTransactionError(f"Invalid transaction at API row {index}: {reason}")

    for index, tx in enumerate(rows, start=1):
        tx_hash = str(tx.get("hash", "")).strip().lower()
        if not TX_HASH_RE.fullmatch(tx_hash):
            malformed(index, "invalid transaction hash")

        from_addr = normalize_address(tx.get("from"))
        raw_to = tx.get("to")
        to_addr = normalize_address(raw_to)
        raw_contract = tx.get("contractAddress")
        contract_address = normalize_address(raw_contract)
        if not from_addr:
            malformed(index, "invalid sender address")
        # Empty `to` is legitimate for contract creation.
        if raw_to not in (None, "") and not to_addr:
            malformed(index, "invalid recipient address")
        if raw_contract not in (None, "") and not contract_address:
            malformed(index, "invalid contract address")

        kind = tx.get("_kind", "normal")
        if kind not in {"normal", "internal"}:
            malformed(index, "invalid transaction kind")
        value_int = parse_nonnegative_int(tx.get("value"))
        timestamp = parse_nonnegative_int(tx.get("timeStamp"))
        block_number = parse_nonnegative_int(tx.get("blockNumber"))
        if value_int is None or timestamp is None or block_number is None:
            malformed(index, "invalid numeric field")
        if CFG.skip_self_transfers and to_addr and from_addr == to_addr:
            continue

        value_wei = str(value_int)
        records.append(
            Transaction(
                record_id=transaction_record_id(tx, kind),
                hash=tx_hash,
                from_addr=from_addr,
                to_addr=to_addr or contract_address or "",
                value_wei=value_wei,
                value_eth=wei_to_eth_str(value_int),
                timestamp=timestamp,
                block_number=block_number,
                kind=kind,
                trace_id=str(tx.get("traceId", "")),
                is_error=str(tx.get("isError", "")),
            )
        )
        neighbors.add(from_addr)
        if to_addr:
            neighbors.add(to_addr)
        if contract_address:
            neighbors.add(contract_address)

    stats.tx_observed += len(records)
    return records, neighbors


async def enqueue_retry_with_backoff(
    work_queue: asyncio.Queue[WorkItem],
    item: WorkItem,
    attempts: int,
    stop_event: asyncio.Event,
) -> None:
    delay = full_jitter_delay(
        max(0, attempts - 1), CFG.retry_base_sec, CFG.retry_cap_sec
    )
    if delay > 0:
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=delay)
            return
        except asyncio.TimeoutError:
            pass
    if not stop_event.is_set():
        await work_queue.put(item)


async def retry_address(
    store: StateStore, item: WorkItem, error: str,
    work_queue: asyncio.Queue[WorkItem], stop_event: asyncio.Event, stats: Stats,
) -> None:
    if stop_event.is_set():
        return  # recovery will requeue the in-progress address
    retry_item = store.mark_retry_or_failed(item, redact_secret(error))
    if retry_item is None:
        stats.addresses_failed += 1
        return
    stats.address_retries += 1
    attempts_row = store.conn.execute(
        "SELECT attempts FROM addresses WHERE address=?", (item.address,)
    ).fetchone()
    attempts = int(attempts_row[0]) if attempts_row else 1
    await enqueue_retry_with_backoff(work_queue, retry_item, attempts, stop_event)


async def worker_loop(
    worker_id: int,
    client: EtherscanClient,
    store: StateStore,
    work_queue: asyncio.Queue[WorkItem],
    writer_queue: asyncio.Queue[Optional[WriteRequest]],
    stop_event: asyncio.Event,
    fatal_event: asyncio.Event,
    stats: Stats,
) -> None:
    while not stop_event.is_set():
        item = await work_queue.get()
        try:
            if stop_event.is_set():
                return
            claimed = store.claim(item.address)
            if claimed is None:
                continue
            item = claimed

            outcome = await client.fetch_transactions(item.address)
            if not outcome.ok:
                await retry_address(store, item, outcome.error, work_queue, stop_event, stats)
                continue
            if stop_event.is_set():
                continue
            try:
                records, neighbors = parse_transactions(outcome.transactions, stats)
            except MalformedTransactionError as exc:
                logger.warning("Malformed API data for %s: %s", item.address, exc)
                await retry_address(store, item, str(exc), work_queue, stop_event, stats)
                continue
            if records:
                future: asyncio.Future[int] = asyncio.get_running_loop().create_future()
                await writer_queue.put(WriteRequest(records, future))
                await future

            if stop_event.is_set():
                continue
            if item.depth > 1:
                neighbors.discard(item.address)
                for neighbor in store.enqueue_many(sorted(neighbors), item.depth - 1):
                    work_queue.put_nowait(neighbor)

            requeue_item = store.complete(item)
            if requeue_item is not None:
                work_queue.put_nowait(requeue_item)
            else:
                stats.addresses_done += 1

        except (FatalAPIError, FrontierLimitError, SafetyLimitError) as exc:
            logger.error("Crawl stopped: %s", redact_secret(str(exc)))
            fatal_event.set()
            stop_event.set()
        except asyncio.CancelledError:
            raise
        except Exception:
            # Local persistence/programming errors must not consume address retry budgets.
            logger.exception("Worker %s failed for %s", worker_id, item.address)
            fatal_event.set()
            stop_event.set()
        finally:
            work_queue.task_done()


async def monitor_loop(
    store: StateStore,
    work_queue: asyncio.Queue[WorkItem],
    writer_queue: asyncio.Queue[Optional[WriteRequest]],
    stop_event: asyncio.Event,
    stats: Stats,
) -> None:
    last_requests = 0
    last_rows = 0
    last_time = stats.started_monotonic

    while not stop_event.is_set():
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=CFG.log_every_sec)
            return
        except asyncio.TimeoutError:
            pass

        counts = store.counts()
        now = time.monotonic()
        elapsed = max(0.001, now - stats.started_monotonic)
        interval = max(0.001, now - last_time)
        req_rate = (stats.requests - last_requests) / interval
        row_rate = (stats.api_rows - last_rows) / interval
        last_requests = stats.requests
        last_rows = stats.api_rows
        last_time = now

        logger.info(
            "addr done=%s queued=%s active=%s failed=%s | work_q=%s writer_q=%s | "
            "tx observed=%s new=%s dup=%s malformed=%s | req=%s retry=%s pages=%s "
            "http_err=%s api_retry=%s | %.2f req/s %.1f rows/s | elapsed=%.1fs",
            counts["done"], counts["queued"], counts["in_progress"], counts["failed"],
            work_queue.qsize(), writer_queue.qsize(), stats.tx_observed,
            stats.tx_written, stats.tx_duplicates, stats.malformed_transactions,
            stats.requests, stats.request_retries, stats.pages, stats.http_errors,
            stats.soft_errors, req_rate, row_rate, elapsed,
        )


# =============================================================================
# ORCHESTRATION
# =============================================================================


def state_sidecars(path: Path) -> tuple[Path, ...]:
    return tuple(Path(str(path) + suffix) for suffix in ("-wal", "-shm", "-journal"))


def lock_path(path: Path) -> Path:
    return Path(str(path.resolve()) + ".crawler.lock")


@contextmanager
def exclusive_file_lock(path: Path) -> Iterator[None]:
    """Keep a persistent lock inode; deleting it could let two crawlers run."""
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.is_symlink():
        raise RuntimeError(f"Refusing symlink lock file: {path}")
    with path.open("a+b") as handle:
        try:
            if os.name == "nt":
                import msvcrt
                # Windows locks a byte range, which may extend beyond EOF.
                handle.seek(0)
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            raise RuntimeError(f"Cannot acquire exclusive crawler lock: {path}") from exc
        # Closing the handle releases the OS lock, including after process exit.
        yield


def remove_state_files(path: Path) -> None:
    for candidate in (path, *state_sidecars(path)):
        candidate.unlink(missing_ok=True)


async def finish_writer(task: asyncio.Task[None], queue: asyncio.Queue[Optional[WriteRequest]]) -> None:
    """Stop a FIFO writer without waiting forever on a queue whose consumer died."""
    if task.done():
        await task
        return
    sentinel = asyncio.create_task(queue.put(None))
    try:
        await asyncio.wait({sentinel, task}, return_when=asyncio.FIRST_COMPLETED)
        if not task.done():
            await sentinel
        await task
    finally:
        if not sentinel.done():
            sentinel.cancel()
        await asyncio.gather(sentinel, return_exceptions=True)


async def run() -> int:
    global CFG
    original_config = CFG
    if CFG.reset_state and (CFG.output_file.is_symlink() or CFG.state_db.is_symlink()):
        raise RuntimeError("RESET_STATE requires non-symlink output and state paths")
    CFG = replace(CFG, output_file=CFG.output_file.resolve(), state_db=CFG.state_db.resolve())
    try:
        CFG.validate()
        with ExitStack() as locks:
            for path in sorted((lock_path(CFG.output_file), lock_path(CFG.state_db))):
                locks.enter_context(exclusive_file_lock(path))
            # Recheck after locking: another crawler may have created files or
            # sidecars between the initial validation and lock acquisition.
            CFG.validate()
            return await run_locked()
    finally:
        CFG = original_config


async def run_locked() -> int:
    start = normalize_address(CFG.start_address)
    if not start:
        raise RuntimeError("START_ADDRESS is not a valid EVM address")

    if CFG.page_size > 1_000:
        logger.warning(
            "ETHERSCAN_PAGE_SIZE=%s exceeds the current Free-tier cap of 1000 for "
            "affected account endpoints; use this only if your plan supports it",
            CFG.page_size,
        )

    if CFG.reset_state:
        CFG.output_file.unlink(missing_ok=True)
        remove_state_files(CFG.state_db)

    if (not CFG.state_db.exists() and CFG.output_file.exists()
            and CFG.output_file.stat().st_size > 0):
        raise RuntimeError("Existing output has no semantic metadata: matching STATE_DB is missing. "
                           "Restore the database or use RESET_STATE=true.")

    stats = Stats()
    store = StateStore(CFG.state_db, stats)
    stop_event = asyncio.Event()
    fatal_event = asyncio.Event()

    loop = asyncio.get_running_loop()

    def request_shutdown() -> None:
        if not stop_event.is_set():
            logger.warning("Shutdown requested; unfinished work will remain restartable")
            stop_event.set()

    installed_signals: list[signal.Signals] = []
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, request_shutdown)
            installed_signals.append(sig)
        except (NotImplementedError, RuntimeError):
            pass

    state_bound = False
    try:
        # Check provenance before touching the output or changing crawl status.
        output_nonempty = CFG.output_file.exists() and CFG.output_file.stat().st_size > 0
        store.bind_semantics(state_semantics(start), output_nonempty=output_nonempty)
        state_bound = True
        recovered = store.recover()
        if recovered:
            logger.warning("Recovered %s interrupted in-progress address(es)", recovered)

        output_ids = await load_output_ids(CFG.output_file)
        indexed_count = store.assert_output_consistent(output_ids)
        # The subset check above proves equality when cardinalities match.
        repaired = store.insert_transaction_ids(output_ids) if indexed_count < len(output_ids) else 0
        if repaired:
            logger.info("Reconciled %s transaction IDs into SQLite", repaired)

        if stop_event.is_set():
            return 130
        existing_depth = store.conn.execute("SELECT depth FROM addresses WHERE address=?", (start,)).fetchone()
        if existing_depth and int(existing_depth[0]) > CFG.depth:
            logger.warning("CRAWL_DEPTH cannot shrink an existing frontier; use RESET_STATE=true to reduce it")
        store.enqueue(start, CFG.depth)
        queued = store.queued_items()
        if not queued:
            counts = store.counts()
            logger.info(
                "No queued addresses. Existing state: done=%s failed=%s",
                counts["done"], counts["failed"],
            )
            return 3 if counts["failed"] else 0

        work_queue: asyncio.Queue[WorkItem] = asyncio.Queue()
        writer_queue: asyncio.Queue[Optional[WriteRequest]] = asyncio.Queue(
            CFG.writer_queue_size
        )
        for item in queued:
            work_queue.put_nowait(item)
        del queued

        timeout = aiohttp.ClientTimeout(
            total=CFG.request_timeout_sec,
            connect=CFG.connect_timeout_sec,
            sock_read=CFG.sock_read_timeout_sec,
        )
        connector = aiohttp.TCPConnector(
            limit=CFG.concurrent_requests,
            limit_per_host=CFG.concurrent_requests,
            ttl_dns_cache=300,
            keepalive_timeout=60,
            enable_cleanup_closed=True,
        )
        headers = {
            "Accept": "application/json",
            "User-Agent": "etherscan-bfs-crawler/21.0",
        }
        limiter = TokenBucket(CFG.rate_limit_per_sec, CFG.burst_size)
        semaphore = asyncio.Semaphore(CFG.concurrent_requests)

        async with aiohttp.ClientSession(
            timeout=timeout,
            connector=connector,
            headers=headers,
            raise_for_status=False,
        ) as session:
            client = EtherscanClient(session, semaphore, limiter, stop_event, stats)
            writer_task = asyncio.create_task(
                writer_loop(store, writer_queue, output_ids, stats), name="writer"
            )
            workers = [
                asyncio.create_task(
                    worker_loop(
                        i, client, store, work_queue, writer_queue,
                        stop_event, fatal_event, stats,
                    ),
                    name=f"worker-{i}",
                )
                for i in range(CFG.workers)
            ]
            monitor_task = asyncio.create_task(
                monitor_loop(store, work_queue, writer_queue, stop_event, stats),
                name="monitor",
            )

            join_task = asyncio.create_task(work_queue.join(), name="work-join")
            stop_task = asyncio.create_task(stop_event.wait(), name="stop-wait")

            normal_drain = False
            try:
                done, _ = await asyncio.wait(
                    {join_task, stop_task, writer_task, monitor_task, *workers},
                    return_when=asyncio.FIRST_COMPLETED,
                )
                for task in (*workers, writer_task, monitor_task):
                    if task not in done:
                        continue
                    if (task is not writer_task and stop_event.is_set()
                            and not task.cancelled() and task.exception() is None):
                        continue
                    detail = "cancelled" if task.cancelled() else repr(task.exception())
                    logger.error("Task %s exited unexpectedly: %s", task.get_name(), redact_secret(detail))
                    fatal_event.set()
                    stop_event.set()
                normal_drain = join_task in done and not stop_event.is_set()
            finally:
                stop_event.set()
                async def shutdown_tasks() -> None:
                    # Stop all producers before the FIFO sentinel drains accepted writes.
                    for task in (*workers, monitor_task, join_task, stop_task):
                        task.cancel()
                    await asyncio.gather(*workers, monitor_task, join_task, stop_task, return_exceptions=True)
                    try:
                        await finish_writer(writer_task, writer_queue)
                    except asyncio.CancelledError:
                        logger.error("Writer was cancelled unexpectedly")
                        fatal_event.set()
                    except Exception:
                        logger.exception("Writer failed during shutdown")
                        fatal_event.set()
                    finally:
                        # Resolve abandoned requests after a writer failure.
                        while not writer_queue.empty():
                            pending = writer_queue.get_nowait()
                            if pending is not None and not pending.done.done():
                                pending.done.cancel()
                            writer_queue.task_done()

                # Repeated cancellation must not release the database/file locks
                # while the writer or a producer is still using them.
                await await_protected(asyncio.create_task(shutdown_tasks(), name="shutdown"))

        # Make the DB immediately restart-clean even after Ctrl+C/fatal cancellation.
        requeued = store.recover()
        if requeued:
            logger.info("Requeued %s interrupted address(es) before exit", requeued)

        counts = store.counts()
        elapsed = max(0.001, time.monotonic() - stats.started_monotonic)
        logger.info(
            "Done | complete=%s queued=%s active=%s failed=%s | tx_new=%s dup=%s "
            "malformed=%s | requests=%s retries=%s pages=%s | elapsed=%.1fs",
            counts["done"], counts["queued"], counts["in_progress"], counts["failed"],
            stats.tx_written, stats.tx_duplicates, stats.malformed_transactions,
            stats.requests, stats.request_retries, stats.pages, elapsed,
        )

        if fatal_event.is_set():
            return 2
        if not normal_drain:
            return 130
        if counts["queued"] or counts["in_progress"]:
            logger.error("Work queue drained with unfinished durable work")
            return 2
        if counts["failed"]:
            # Crawl completed as far as possible but contains permanently failed addresses.
            return 3
        return 0
    finally:
        for sig in installed_signals:
            try:
                loop.remove_signal_handler(sig)
            except (NotImplementedError, RuntimeError):
                pass
        try:
            if state_bound:
                store.recover()
        finally:
            store.close()


def main() -> int:
    try:
        return asyncio.run(run())
    except KeyboardInterrupt:
        logger.warning("Interrupted")
        return 130
    except Exception:
        logger.exception("Fatal error")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
