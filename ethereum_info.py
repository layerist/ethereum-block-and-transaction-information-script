#!/usr/bin/env python3
"""
Etherscan Wallet Analyzer v8.3

A defensive, snapshot-aware analyzer for EVM normal transactions through
Etherscan API V2.

Highlights:
- strict validation of API payloads before accounting or CSV export
- fixed-block transaction pagination with cross-page ordering checks (not reorg-proof)
- bounded parallel page fetching and global request pacing
- adaptive retry/backoff with Retry-After support and API-key redaction
- thread-local HTTP sessions recreated after transport failures
- correct recent-block balance lookup plus optional PRO historical balance
- memory-bounded CSV deduplication and atomic single-writer updates
- explicit sampled-flow semantics, JSON output, and graceful interruption

Python: 3.10+
Dependency: requests
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
import math
import os
import random
import re
import signal
import stat
import tempfile
import threading
import time
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from decimal import Context, Decimal, InvalidOperation, ROUND_DOWN, localcontext
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence
from urllib.parse import quote, quote_plus, urlparse

import requests
from requests.adapters import HTTPAdapter

ACCOUNTING_CONTEXT = Context(prec=180)

LOG = logging.getLogger("etherscan_wallet_analyzer")
ADDRESS_RE = re.compile(r"^0x[a-fA-F0-9]{40}$")
TX_HASH_RE = re.compile(r"^0x[a-fA-F0-9]{64}$")
HEX_QUANTITY_RE = re.compile(r"^0x[0-9a-fA-F]+$")
DECIMAL_INTEGER_RE = re.compile(r"^(?:0|[1-9][0-9]*)$")
SYMBOL_RE = re.compile(r"^[A-Z0-9][A-Z0-9._-]{0,15}$")
METHOD_ID_RE = re.compile(r"^(?:0x|0x[a-fA-F0-9]{8})$")
WEI_PER_COIN = Decimal("1000000000000000000")
MAX_EVM_INTEGER = (1 << 256) - 1
DEFAULT_BASE_URL = "https://api.etherscan.io/v2/api"
RECENT_BALANCE_BLOCK_WINDOW = 128

CSV_FIELDS = (
    "chain_id",
    "hash",
    "blockNumber",
    "timeStamp",
    "from",
    "to",
    "direction",
    "status",
    "value_native",
    "native_symbol",
    "gas",
    "gasPrice",
    "gasUsed",
    "fee_native",
    "nonce",
    "methodId",
    "functionName",
    "txreceipt_status",
    "isError",
    "confirmations",
)

REQUIRED_TX_INTEGER_FIELDS = (
    "blockNumber",
    "timeStamp",
    "transactionIndex",
    "value",
    "gas",
    "gasPrice",
    "gasUsed",
    "nonce",
    "confirmations",
)


def redact_secret(value: object, secret: str) -> str:
    text = str(value)
    if secret:
        for form in sorted({secret, quote(secret, safe=""), quote_plus(secret)}, key=len, reverse=True):
            text = text.replace(form, "<redacted>")
    return re.sub(r"(?i)(apikey(?:%3d|=))[^&\s]+", r"\1<redacted>", text)


class SecretFormatter(logging.Formatter):
    def __init__(self, secret: str, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.secret = secret

    def format(self, record: logging.LogRecord) -> str:
        return redact_secret(super().format(record), self.secret)


class AppError(RuntimeError):
    """Base application error."""


class APIError(AppError):
    """Etherscan returned an invalid or unsuccessful API response."""


class RetryableAPIError(APIError):
    """Temporary API failure that may succeed after a retry."""


class RateLimitError(RetryableAPIError):
    """Etherscan rate limit was reached."""


class ValidationError(AppError):
    """Invalid user input or configuration."""


@dataclass(frozen=True, slots=True)
class Settings:
    base_url: str = DEFAULT_BASE_URL
    chain_id: str = "1"
    native_symbol: str = "ETH"
    connect_timeout: float = 5.0
    read_timeout: float = 25.0
    max_retries: int = 7
    backoff_base: float = 1.0
    backoff_max: float = 30.0
    jitter: float = 0.25
    requests_per_second: float = 2.8
    page_size: int = 1000
    workers: int = 3
    pool_size: int = 8

    def validate(self) -> None:
        try:
            parsed = urlparse(self.base_url)
            hostname = parsed.hostname
        except ValueError as exc:
            raise ValidationError("base_url must be a valid HTTPS URL") from exc
        if parsed.scheme != "https" or not hostname:
            raise ValidationError("base_url must be a valid HTTPS URL")
        if parsed.username is not None or parsed.password is not None:
            raise ValidationError("base_url must not contain credentials")
        if parsed.fragment or parsed.query:
            raise ValidationError("base_url must not contain a query or URL fragment")
        try:
            if parsed.port is not None and parsed.port <= 0:
                raise ValidationError("base_url must contain a valid port")
        except ValueError as exc:
            raise ValidationError("base_url must contain a valid port") from exc
        if (
            not DECIMAL_INTEGER_RE.fullmatch(self.chain_id)
            or len(self.chain_id) > 78
            or not 0 < int(self.chain_id) <= MAX_EVM_INTEGER
        ):
            raise ValidationError("chain_id must be a positive EVM integer")
        if not SYMBOL_RE.fullmatch(self.native_symbol):
            raise ValidationError(
                "native_symbol must be 1-16 characters using A-Z, 0-9, '.', '_' or '-'"
            )

        finite_positive = {
            "connect_timeout": self.connect_timeout,
            "read_timeout": self.read_timeout,
            "backoff_base": self.backoff_base,
            "backoff_max": self.backoff_max,
            "requests_per_second": self.requests_per_second,
        }
        for name, value in finite_positive.items():
            if not math.isfinite(value) or value <= 0:
                raise ValidationError(f"{name} must be a finite positive number")

        if not math.isfinite(self.jitter) or not 0 <= self.jitter <= 1:
            raise ValidationError("jitter must be a finite number in [0, 1]")
        if not 1 <= self.max_retries <= 20:
            raise ValidationError("max_retries must be in [1, 20]")
        if self.requests_per_second > 30 or not math.isfinite(1.0 / self.requests_per_second):
            raise ValidationError("requests_per_second must have a finite interval and be <= 30")
        if not 1 <= self.page_size <= 1000:
            raise ValidationError("page_size must be in [1, 1000]")
        if not 1 <= self.workers <= 32:
            raise ValidationError("workers must be in [1, 32]")
        if self.pool_size < self.workers:
            raise ValidationError("pool_size must be at least workers")
        if self.pool_size > 256:
            raise ValidationError("pool_size must be <= 256")
        if self.backoff_base > self.backoff_max:
            raise ValidationError("backoff_base cannot exceed backoff_max")


@dataclass(frozen=True, slots=True)
class TxStats:
    total_received: Decimal = Decimal(0)
    total_sent: Decimal = Decimal(0)
    total_fees: Decimal = Decimal(0)
    successful: int = 0
    failed: int = 0
    self_transfers: int = 0

    @property
    def net_flow(self) -> Decimal:
        with localcontext(ACCOUNTING_CONTEXT):
            return self.total_received - self.total_sent - self.total_fees


class StopController:
    """Cooperative cancellation shared by request and worker threads."""

    def __init__(self, parent: StopController | None = None) -> None:
        self.event = threading.Event()
        self._signal_count = 0
        self._parent = parent

    def request_stop(self, *_: object) -> None:
        # Python invokes signal handlers on the main thread. Avoid acquiring a
        # non-reentrant lock when an additional signal interrupts this handler.
        self._signal_count += 1
        if self._signal_count > 1:
            raise KeyboardInterrupt
        # Do not acquire Event/logging locks from a signal handler. Workers
        # observe this flag during their bounded cooperative waits.

    def raise_if_set(self) -> None:
        if self._parent is not None:
            self._parent.raise_if_set()
        if self._signal_count or self.event.is_set():
            raise KeyboardInterrupt

    def wait(self, seconds: float) -> None:
        deadline = time.monotonic() + max(0.0, seconds)
        while True:
            self.raise_if_set()
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return
            self.event.wait(min(remaining, 0.25))


class Pacer:
    """Thread-safe global minimum-interval request pacer."""

    def __init__(self, requests_per_second: float) -> None:
        self._base_interval = 1.0 / requests_per_second
        self._extra_delay = 0.0
        self._next_allowed = 0.0
        self._lock = threading.Lock()

    def acquire(self, stop: StopController) -> None:
        while True:
            stop.raise_if_set()
            with self._lock:
                now = time.monotonic()
                wait_for = self._next_allowed - now
                if wait_for <= 0:
                    self._next_allowed = now + self._base_interval + self._extra_delay
                    return
            stop.wait(min(wait_for, 0.25))

    def penalize(self, retry_after: float | None = None) -> None:
        with self._lock:
            self._extra_delay = min(max(self._extra_delay * 1.75, 0.25), 5.0)
            # Even without Retry-After, other workers must honor the cooldown.
            cooldown = max(retry_after or 0.0, self._extra_delay)
            self._next_allowed = max(self._next_allowed, time.monotonic() + cooldown)

    def defer(self, seconds: float) -> None:
        """Apply an explicit server cooldown to every worker."""
        with self._lock:
            self._next_allowed = max(self._next_allowed, time.monotonic() + seconds)

    def reward(self) -> None:
        with self._lock:
            self._extra_delay *= 0.85
            if self._extra_delay < 0.01:
                self._extra_delay = 0.0


class EtherscanClient:
    """Small Etherscan API V2 client with retries, pacing and validation."""

    def __init__(self, api_key: str, settings: Settings, stop: StopController) -> None:
        api_key = api_key.strip()
        if len(api_key) < 10:
            raise ValidationError("API key is missing or looks invalid")
        settings.validate()
        self.api_key = api_key
        self.settings = settings
        self.stop = stop
        self.pacer = Pacer(settings.requests_per_second)
        self._local = threading.local()
        self._sessions: list[requests.Session] = []
        self._sessions_lock = threading.Lock()
        self._closed = False

    def __enter__(self) -> "EtherscanClient":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def _session(self) -> requests.Session:
        if self._closed:
            raise AppError("Etherscan client is closed")
        session = getattr(self._local, "session", None)
        if session is not None:
            return session

        session = requests.Session()
        adapter = HTTPAdapter(
            pool_connections=self.settings.pool_size,
            pool_maxsize=self.settings.pool_size,
            max_retries=0,
            pool_block=True,
        )
        session.mount("https://", adapter)
        session.headers.update(
            {
                "User-Agent": "Etherscan-Wallet-Analyzer/8.3",
                "Accept": "application/json",
            }
        )
        with self._sessions_lock:
            if self._closed:
                session.close()
                raise AppError("Etherscan client is closed")
            self._sessions.append(session)
        self._local.session = session
        return session

    def close(self) -> None:
        with self._sessions_lock:
            self._closed = True
            sessions, self._sessions = self._sessions, []
        self._local.session = None
        for session in sessions:
            try:
                session.close()
            except Exception:
                LOG.debug("Ignoring session close failure", exc_info=True)

    def _discard_thread_session(self) -> None:
        session = getattr(self._local, "session", None)
        if session is None:
            return
        try:
            session.close()
        except Exception:
            LOG.debug("Ignoring discarded session close failure", exc_info=True)
        finally:
            self._local.session = None
            with self._sessions_lock:
                try:
                    self._sessions.remove(session)
                except ValueError:
                    pass

    def _backoff_delay(self, attempt: int, retry_after: float | None = None) -> float:
        if retry_after is None:
            base = min(
                self.settings.backoff_base * (2**attempt),
                self.settings.backoff_max,
            )
            delay = base * random.uniform(
                1.0 - self.settings.jitter,
                1.0 + self.settings.jitter,
            )
            delay = min(delay, self.settings.backoff_max)
        else:
            # Retry-After is authoritative, but cap pathological server values.
            delay = min(retry_after, max(self.settings.backoff_max, 300.0))
        return delay

    @staticmethod
    def _retry_after(response: requests.Response | None) -> float | None:
        if response is None:
            return None
        raw = response.headers.get("Retry-After", "").strip()
        if not raw:
            return None
        try:
            seconds = float(raw)
            if not math.isfinite(seconds):
                return None
            return max(seconds, 0.0)
        except ValueError:
            try:
                dt = parsedate_to_datetime(raw)
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                seconds = (dt - datetime.now(timezone.utc)).total_seconds()
                return max(seconds, 0.0) if math.isfinite(seconds) else None
            except (TypeError, ValueError, OverflowError):
                return None

    @staticmethod
    def _is_no_records(result: Any, message: str) -> bool:
        markers = {"no transactions found", "no records found"}
        # Do not convert contradictory or nonempty results into an empty page.
        if isinstance(result, str):
            return result.strip().lower() in markers
        return result == [] and message.strip().lower() in markers

    @staticmethod
    def _is_rate_limit(result: Any, message: str) -> bool:
        text = f"{message} {result}".lower()
        markers = (
            "rate limit",
            "max calls per sec",
            "too many requests",
            "throttl",
            "max rate limit reached",
        )
        return any(marker in text for marker in markers)

    @staticmethod
    def _is_quota_error(result: Any, message: str) -> bool:
        text = f"{message} {result}".lower()
        return any(marker in text for marker in (
            "community free api limit", "daily limit", "daily quota",
            "daily api limit", "monthly limit", "monthly quota",
        ))

    @staticmethod
    def _is_temporary_api_error(result: Any, message: str) -> bool:
        text = f"{message} {result}".lower()
        markers = (
            "timeout",
            "timed out",
            "temporarily unavailable",
            "temporary unavailable",
            "server busy",
            "server too busy",
            "try again",
            "gateway",
            "upstream",
            "service unavailable",
        )
        return any(marker in text for marker in markers)

    def _redact(self, value: object) -> str:
        return redact_secret(value, self.api_key)

    def request(
        self,
        params: Mapping[str, Any],
        *,
        allow_no_records: bool = False,
    ) -> dict[str, Any]:
        query = {**params, "chainid": self.settings.chain_id, "apikey": self.api_key}
        last_error: BaseException | None = None
        stop = getattr(self._local, "batch_stop", self.stop)

        for attempt in range(self.settings.max_retries):
            stop.raise_if_set()
            response: requests.Response | None = None
            delay = 0.0
            try:
                self.pacer.acquire(stop)
                stop.raise_if_set()
                response = self._session().get(
                    self.settings.base_url,
                    params=query,
                    timeout=(self.settings.connect_timeout, self.settings.read_timeout),
                    allow_redirects=False,
                )
                stop.raise_if_set()
                if 300 <= response.status_code < 400:
                    raise APIError(f"Unexpected HTTP redirect ({response.status_code}); refusing to forward API credentials")

                if response.status_code == 429:
                    raise RateLimitError("HTTP 429 Too Many Requests")
                if response.status_code in {408, 425} or 500 <= response.status_code <= 599:
                    raise RetryableAPIError(f"Etherscan HTTP {response.status_code}")
                response.raise_for_status()

                try:
                    data = response.json(parse_float=Decimal)
                except ValueError:
                    raise RetryableAPIError("Invalid JSON response") from None

                if not isinstance(data, dict):
                    raise RetryableAPIError("Etherscan response is not a JSON object")

                rpc_error = data.get("error")
                if rpc_error is not None:
                    rpc_message = self._redact(
                        rpc_error.get("message", rpc_error)
                        if isinstance(rpc_error, dict)
                        else rpc_error
                    )
                    rpc_code = self._redact(rpc_error.get("code")) if isinstance(rpc_error, dict) else None
                    if self._is_quota_error(rpc_error, rpc_message):
                        raise APIError(f"API quota exhausted: {rpc_message}")
                    if self._is_rate_limit(rpc_error, rpc_message):
                        raise RateLimitError(f"JSON-RPC error {rpc_code}: {rpc_message}")
                    if self._is_temporary_api_error(rpc_error, rpc_message):
                        raise RetryableAPIError(f"JSON-RPC error {rpc_code}: {rpc_message}")
                    raise APIError(f"JSON-RPC error {rpc_code}: {rpc_message}")

                status_raw = data.get("status")
                status = "" if "status" not in data else str(status_raw)
                message = str(data.get("message", ""))
                result = data.get("result")

                if status == "0":
                    if allow_no_records and self._is_no_records(result, message):
                        self.pacer.reward()
                        return {**data, "result": []}
                    if self._is_quota_error(result, message):
                        raise APIError(f"API quota exhausted: {self._redact(result or message)}")
                    if self._is_rate_limit(result, message):
                        raise RateLimitError(self._redact(result or message))
                    if self._is_temporary_api_error(result, message):
                        raise RetryableAPIError(
                            f"Etherscan temporary API error: "
                            f"{self._redact(result or message or 'unknown error')}"
                        )
                    raise APIError(
                        f"Etherscan API error: "
                        f"{self._redact(result or message or 'unknown error')}"
                    )

                # Account-style API responses use status=1. Proxy/JSON-RPC-style
                # responses may omit status entirely, so both forms are accepted.
                allowed_statuses = {"", "1"} if params.get("module") == "proxy" else {"1"}
                if status not in allowed_statuses:
                    raise APIError(f"Unexpected Etherscan status value: {self._redact(status)!r}")
                if "result" not in data:
                    raise APIError("Etherscan response is missing the result field")

                self.pacer.reward()
                return data

            except KeyboardInterrupt:
                raise
            except RateLimitError as exc:
                last_error = exc
                retry_after = self._retry_after(response)
                delay = self._backoff_delay(attempt, retry_after)
                self.pacer.penalize(delay)
                LOG.warning(
                    "Rate limited (attempt %d/%d): %s",
                    attempt + 1,
                    self.settings.max_retries,
                    self._redact(exc),
                )
            except (requests.Timeout, requests.ConnectionError, requests.exceptions.ChunkedEncodingError,
                    requests.exceptions.ContentDecodingError, RetryableAPIError) as exc:
                last_error = exc
                if isinstance(exc, requests.exceptions.SSLError) and "CERTIFICATE_VERIFY_FAILED" in str(exc).upper():
                    raise APIError(f"TLS certificate verification failed: {self._redact(exc)}") from None
                if isinstance(exc, requests.RequestException):
                    self._discard_thread_session()
                retry_after = self._retry_after(response)
                delay = self._backoff_delay(attempt, retry_after)
                if retry_after is not None:
                    self.pacer.defer(delay)
                LOG.warning(
                    "Temporary request failure (attempt %d/%d): %s",
                    attempt + 1,
                    self.settings.max_retries,
                    self._redact(exc),
                )
            except requests.RequestException as exc:
                raise APIError(f"Permanent HTTP failure: {self._redact(exc)}") from None
            finally:
                if response is not None:
                    response.close()

            if attempt + 1 < self.settings.max_retries:
                LOG.debug("Retrying in %.2f seconds", delay)
                stop.wait(delay)

        raise APIError(
            f"Request failed after {self.settings.max_retries} attempts: "
            f"{self._redact(last_error or 'unknown error')}"
        )

    def get_latest_block(self) -> int:
        data = self.request({"module": "proxy", "action": "eth_blockNumber"})
        result = data.get("result")
        if (
            not isinstance(result, str)
            or not HEX_QUANTITY_RE.fullmatch(result)
            or len(result) > 66
        ):
            raise APIError(f"Unexpected latest block response: {self._redact(repr(result))}")
        return int(result, 16)

    def get_balance(self, address: str, tag: str = "latest") -> Decimal:
        data = self.request(
            {
                "module": "account",
                "action": "balance",
                "address": address,
                "tag": tag,
            }
        )
        return wei_to_native_strict(data.get("result"), "balance")

    def get_historical_balance(self, address: str, block_number: int) -> Decimal:
        data = self.request(
            {
                "module": "account",
                "action": "balancehistory",
                "address": address,
                "blockno": block_number,
            }
        )
        return wei_to_native_strict(data.get("result"), "historical balance")

    def get_eth_price(self) -> Decimal:
        data = self.request({"module": "stats", "action": "ethprice"})
        result = data.get("result")
        if not isinstance(result, dict):
            raise APIError("Unexpected ETH price response")
        price = decimal_strict(result.get("ethusd"), "ethusd")
        # Bound untrusted Decimal exponents/significands before multiplying or
        # formatting, without truncating any realistic market price.
        if price < 0 or price.adjusted() > 30 or price.as_tuple().exponent < -50:
            raise APIError("ETH/USD price is outside the supported numeric range")
        return price

    def fetch_transaction_page(
        self,
        address: str,
        page: int,
        offset: int,
        end_block: int,
    ) -> list[dict[str, Any]]:
        data = self.request(
            {
                "module": "account",
                "action": "txlist",
                "address": address,
                "startblock": 0,
                "endblock": end_block,
                "page": page,
                "offset": offset,
                "sort": "desc",
            },
            allow_no_records=True,
        )
        result = data.get("result", [])
        if not isinstance(result, list):
            raise APIError(f"Unexpected transaction list for page {page}")
        if any(not isinstance(tx, dict) for tx in result):
            raise APIError(f"Malformed transaction item on page {page}")
        if len(result) > offset:
            raise APIError(
                f"Etherscan returned {len(result)} rows for page {page}, exceeding offset {offset}"
            )
        return result

    def _fetch_pages_bounded(
        self,
        address: str,
        page_count: int,
        page_size: int,
        end_block: int,
    ) -> tuple[dict[int, list[dict[str, Any]]], int]:
        """Fetch at most `workers` pages concurrently without pre-queuing all pages."""

        if page_count <= 0:
            return {}, 0
        pages: dict[int, list[dict[str, Any]]] = {}
        failures: dict[int, APIError] = {}
        batch_stop = StopController(parent=self.stop)
        workers = min(self.settings.workers, page_count)
        terminal_page = page_count
        next_page = 1
        first_pending = 1
        executor = ThreadPoolExecutor(max_workers=workers, thread_name_prefix="etherscan")
        inflight: dict[Future[list[dict[str, Any]]], int] = {}

        def fetch_page(page: int) -> list[dict[str, Any]]:
            self._local.batch_stop = batch_stop
            try:
                return self.fetch_transaction_page(address, page, page_size, end_block)
            finally:
                del self._local.batch_stop

        def submit_available() -> None:
            nonlocal next_page
            while (len(inflight) < workers and next_page <= terminal_page
                   and next_page < first_pending + workers
                   and (not failures or next_page < min(failures))):
                page = next_page
                next_page += 1
                future = executor.submit(fetch_page, page)
                inflight[future] = page

        try:
            submit_available()
            while inflight:
                self.stop.raise_if_set()
                done, _ = wait(tuple(inflight), return_when=FIRST_COMPLETED, timeout=0.25)
                if not done:
                    continue

                for future in sorted(done, key=inflight.__getitem__):
                    page = inflight.pop(future)
                    try:
                        batch = future.result()
                    except APIError as exc:
                        failures[page] = exc
                        continue
                    pages[page] = batch
                    LOG.debug("Fetched page %d: %d transactions", page, len(batch))
                    if len(batch) < page_size:
                        terminal_page = min(terminal_page, page)

                # Cancel speculative pages now known to be beyond the end.
                for future, page in list(inflight.items()):
                    if page > terminal_page and future.cancel():
                        inflight.pop(future)

                while first_pending in pages:
                    first_pending += 1
                if first_pending <= terminal_page and first_pending in failures:
                    raise failures[first_pending]
                submit_available()
        except BaseException:
            batch_stop.event.set()
            for future in inflight:
                future.cancel()
            executor.shutdown(wait=True, cancel_futures=True)
            raise
        else:
            executor.shutdown(wait=True)

        for page, exc in sorted(failures.items()):
            if page <= terminal_page:
                raise exc
            LOG.debug("Ignoring failed speculative page %d beyond short page %d: %s",
                      page, terminal_page, self._redact(exc))
        return pages, terminal_page

    def get_transactions(
        self,
        address: str,
        limit: int,
        end_block: int,
    ) -> list[dict[str, Any]]:
        if limit <= 0:
            return []

        # Etherscan's `page` is relative to `offset`; `offset` must stay constant
        # across all pages. Shrinking only the final offset shifts page boundaries.
        page_size = min(self.settings.page_size, limit)
        page_count = (limit + page_size - 1) // page_size
        pages, terminal_page = self._fetch_pages_bounded(
            address,
            page_count,
            page_size,
            end_block,
        )

        ordered: list[dict[str, Any]] = []
        seen: set[str] = set()
        previous_order_key: tuple[int, int] | None = None

        # Concurrent speculative requests must not hide inconsistent paging:
        # if one page is short, no later fetched page may contain records.
        for page, batch in pages.items():
            if page > terminal_page and batch:
                raise APIError(
                    f"Transaction page {page} has records after short page "
                    f"{terminal_page}; inconsistent pagination"
                )

        for page in range(1, min(page_count, terminal_page) + 1):
            self.stop.raise_if_set()
            batch = pages.pop(page, None)
            if batch is None:
                raise APIError(f"Transaction page {page} was not fetched")
            if not batch:
                break

            for raw_tx in batch:
                self.stop.raise_if_set()
                tx = validate_transaction(raw_tx, page=page, end_block=end_block)
                tx_hash = tx["hash"]
                if transaction_direction(tx, address) == "other":
                    raise APIError(f"Transaction {tx_hash} does not involve the requested address")
                order_key = (
                    int(str(tx["blockNumber"])),
                    int(str(tx["transactionIndex"])),
                )

                if previous_order_key is not None and order_key >= previous_order_key:
                    raise APIError(
                        "Transaction pagination has repeated or out-of-order positions: "
                        f"page {page} has order key {order_key} after {previous_order_key}"
                    )
                previous_order_key = order_key

                if tx_hash in seen:
                    raise APIError(
                        "Duplicate transaction encountered across paginated results: "
                        f"{tx_hash}. Refusing to silently hide unstable pagination."
                    )

                seen.add(tx_hash)
                if len(ordered) < limit:
                    ordered.append(tx)

            if len(batch) < page_size:
                break

        return ordered


def decimal_strict(value: Any, field: str) -> Decimal:
    if value is None or isinstance(value, bool):
        raise APIError(f"Invalid numeric value for {field}: {value!r}")
    try:
        result = Decimal(str(value).strip())
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise APIError(f"Invalid numeric value for {field}: {value!r}") from exc
    if not result.is_finite():
        raise APIError(f"Non-finite numeric value for {field}: {value!r}")
    return result


def int_strict(value: Any, field: str, *, minimum: int = 0) -> int:
    if isinstance(value, int) and not isinstance(value, bool):
        number = value
    elif isinstance(value, str):
        text = value.strip()
        # Bound before conversion to avoid Python's enormous-integer limit.
        if len(text) > 78:
            raise APIError(f"{field} exceeds the EVM uint256 range")
        if not DECIMAL_INTEGER_RE.fullmatch(text):
            raise APIError(f"Invalid decimal integer value for {field}: {value!r}")
        number = int(text)
    else:
        raise APIError(f"Invalid integer type for {field}: {type(value).__name__}")
    if number > MAX_EVM_INTEGER:
        raise APIError(f"{field} exceeds the EVM uint256 range")
    if number < minimum:
        raise APIError(f"{field} must be >= {minimum}")
    return number


def require_field(tx: Mapping[str, Any], field: str, tx_hash: str) -> Any:
    if field not in tx:
        raise APIError(f"Transaction {tx_hash} is missing required field {field!r}")
    return tx[field]


def validate_evm_address(value: Any, field: str, *, allow_empty: bool = False) -> str:
    text = str(value if value is not None else "").strip().lower()
    if allow_empty and text == "":
        return ""
    if not ADDRESS_RE.fullmatch(text):
        raise APIError(f"Invalid {field} address: {value!r}")
    return text


def validate_transaction(
    tx: Mapping[str, Any],
    *,
    page: int,
    end_block: int,
) -> dict[str, Any]:
    tx_hash = str(tx.get("hash", "")).strip().lower()
    if not TX_HASH_RE.fullmatch(tx_hash):
        raise APIError(f"Invalid transaction hash on page {page}: {tx.get('hash')!r}")

    normalized = dict(tx)
    normalized["hash"] = tx_hash

    for field in REQUIRED_TX_INTEGER_FIELDS:
        raw = require_field(tx, field, tx_hash)
        value = int_strict(raw, f"{field} for {tx_hash}")
        normalized[field] = str(value)

    block_number = int(normalized["blockNumber"])
    if block_number > end_block:
        raise APIError(
            f"Transaction {tx_hash} is outside snapshot block {end_block}: "
            f"block={block_number}"
        )

    timestamp = int(normalized["timeStamp"])
    try:
        datetime.fromtimestamp(timestamp, tz=timezone.utc)
    except (ValueError, OverflowError, OSError) as exc:
        raise APIError(f"Invalid Unix timestamp for {tx_hash}: {timestamp}") from exc

    normalized["from"] = validate_evm_address(
        require_field(tx, "from", tx_hash),
        "from",
    )
    normalized["to"] = validate_evm_address(
        require_field(tx, "to", tx_hash),
        "to",
        allow_empty=True,
    )
    normalized["contractAddress"] = validate_evm_address(
        tx.get("contractAddress", ""), "contractAddress", allow_empty=True,
    )
    if int(normalized["gasUsed"]) > int(normalized["gas"]):
        raise APIError(f"gasUsed exceeds gas limit for {tx_hash}")

    is_error = str(require_field(tx, "isError", tx_hash)).strip()
    receipt = str(tx.get("txreceipt_status", "")).strip()
    if is_error not in {"0", "1"}:
        raise APIError(f"Invalid isError for {tx_hash}: {is_error!r}")
    if receipt not in {"", "0", "1"}:
        raise APIError(f"Invalid txreceipt_status for {tx_hash}: {receipt!r}")
    if receipt and (is_error == "1") != (receipt == "0"):
        raise APIError(f"Conflicting execution status fields for {tx_hash}")
    normalized["isError"] = is_error
    normalized["txreceipt_status"] = receipt

    method_id = str(tx.get("methodId", "")).strip()
    if method_id and not METHOD_ID_RE.fullmatch(method_id):
        raise APIError(f"Invalid methodId for {tx_hash}: {method_id!r}")
    normalized["methodId"] = method_id
    function_name = tx.get("functionName")
    if function_name is not None and not isinstance(function_name, str):
        raise APIError(f"Invalid functionName type for {tx_hash}")
    normalized["functionName"] = function_name or ""

    return normalized


def wei_to_native_strict(value: Any, field: str) -> Decimal:
    wei = int_strict(value, field)
    with localcontext(ACCOUNTING_CONTEXT):
        return Decimal(wei) / WEI_PER_COIN


def format_decimal(value: Decimal, places: int = 8) -> str:
    if not 0 <= places <= 50:
        raise ValueError("places must be in [0, 50]")
    with localcontext(ACCOUNTING_CONTEXT):
        quantum = Decimal(1).scaleb(-places)
        return format(value.quantize(quantum, rounding=ROUND_DOWN), "f")


def iso_utc_strict(timestamp: Any, field: str = "timeStamp") -> str:
    value = int_strict(timestamp, field)
    try:
        return datetime.fromtimestamp(value, tz=timezone.utc).isoformat()
    except (TypeError, ValueError, OverflowError, OSError) as exc:
        raise APIError(f"Invalid Unix timestamp for {field}: {timestamp!r}") from exc


def validate_address(address: str) -> str:
    normalized = address.strip()
    if not ADDRESS_RE.fullmatch(normalized):
        raise ValidationError(f"Invalid EVM address: {address!r}")
    return normalized.lower()


def normalize_symbol(symbol: str) -> str:
    normalized = symbol.strip().upper()
    if not SYMBOL_RE.fullmatch(normalized):
        raise ValidationError(
            "--symbol must be 1-16 characters using A-Z, 0-9, '.', '_' or '-'"
        )
    return normalized


def transaction_succeeded(tx: Mapping[str, Any]) -> bool:
    return str(tx.get("isError", "0")) != "1" and str(
        tx.get("txreceipt_status", "1")
    ) != "0"


def transaction_fee_native(tx: Mapping[str, Any]) -> Decimal:
    gas_used = int_strict(tx.get("gasUsed"), "gasUsed")
    gas_price = int_strict(tx.get("gasPrice"), "gasPrice")
    with localcontext(ACCOUNTING_CONTEXT):
        return Decimal(gas_used * gas_price) / WEI_PER_COIN


def transaction_direction(tx: Mapping[str, Any], address: str) -> str:
    tx_from = str(tx.get("from", "")).lower()
    address = address.lower()
    tx_to = str(tx.get("to") or tx.get("contractAddress") or "").lower()
    if tx_from == address and tx_to == address:
        return "self"
    if tx_from == address:
        return "out"
    if tx_to == address:
        return "in"
    return "other"


def calculate_stats(
    txs: Sequence[Mapping[str, Any]], address: str, *, stop: StopController | None = None,
) -> TxStats:
    received = sent = fees = 0  # Accumulate exact integer wei, independent of thread context.
    successful = failed = self_transfers = 0

    for tx in txs:
        if stop is not None:
            stop.raise_if_set()
        direction = transaction_direction(tx, address)
        if direction == "other":
            raise APIError(f"Transaction {tx.get('hash')} does not involve the requested address")
        succeeded = transaction_succeeded(tx)
        successful += int(succeeded)
        failed += int(not succeeded)
        value = int_strict(tx.get("value"), "value")

        if direction == "self":
            self_transfers += 1
        elif succeeded and direction == "in":
            received += value
        elif succeeded and direction == "out":
            sent += value

        # Failed outbound transactions still consume execution gas.
        if direction in {"out", "self"}:
            fees += int_strict(tx.get("gasUsed"), "gasUsed") * int_strict(tx.get("gasPrice"), "gasPrice")

    with localcontext(ACCOUNTING_CONTEXT):
        return TxStats(Decimal(received) / WEI_PER_COIN, Decimal(sent) / WEI_PER_COIN,
                       Decimal(fees) / WEI_PER_COIN, successful, failed, self_transfers)


def load_existing_candidate_hashes(
    path: Path,
    *,
    chain_id: str,
    candidate_hashes: set[str],
    stop: StopController | None = None,
) -> set[str]:
    """Return only candidate hashes already present in CSV.

    Memory usage is bounded by the number of transactions currently being
    appended instead of the size of the historical CSV.
    """

    if not path.exists() or path.stat().st_size == 0:
        return set()

    found: set[str] = set()
    try:
        with path.open("r", encoding="utf-8-sig", newline="") as handle:
            reader = csv.DictReader(handle, strict=True)
            actual_fields = tuple(reader.fieldnames or ())
            if actual_fields != CSV_FIELDS:
                raise AppError(
                    f"Existing CSV {path} has an incompatible schema. "
                    "Use a new CSV path or migrate the file before appending. "
                    f"Expected columns: {', '.join(CSV_FIELDS)}"
                )

            for row_number, row in enumerate(reader, start=2):
                if stop is not None and row_number % 1024 == 0:
                    stop.raise_if_set()
                row_chain_id = str(row.get("chain_id", "")).strip()
                tx_hash = str(row.get("hash", "")).strip().lower()
                if (
                    None in row
                    or any(value is None for value in row.values())
                    or not DECIMAL_INTEGER_RE.fullmatch(row_chain_id)
                    or len(row_chain_id) > 78
                    or not 0 < int(row_chain_id) <= MAX_EVM_INTEGER
                    or not TX_HASH_RE.fullmatch(tx_hash)
                ):
                    raise AppError(f"Malformed CSV row {row_number} in {path}")
                if int(row_chain_id) == int(chain_id) and tx_hash in candidate_hashes:
                    found.add(tx_hash)
    except (OSError, csv.Error, UnicodeError) as exc:
        raise AppError(f"Cannot read existing CSV {path}: {exc}") from exc

    return found


def csv_safe_text(value: Any) -> str:
    """Prevent spreadsheet formula execution from untrusted API text."""
    text = str(value if value is not None else "").replace("\x00", "")
    dangerous = ("=", "+", "-", "@", "＝", "＋", "－", "＠")
    # Some spreadsheet importers ignore leading control characters or BOMs.
    stripped = text.lstrip("\ufeff" + "".join(chr(n) for n in range(1, 33))).lstrip()
    return "'" + text if text.startswith(("\t", "\r", "\n")) or stripped.startswith(dangerous) else text


def tx_to_csv_row(
    tx: Mapping[str, Any],
    *,
    address: str,
    settings: Settings,
) -> dict[str, Any]:
    return {
        "chain_id": settings.chain_id,
        "hash": str(tx.get("hash", "")).lower(),
        "blockNumber": tx.get("blockNumber", ""),
        "timeStamp": iso_utc_strict(tx.get("timeStamp"), "timeStamp"),
        "from": tx.get("from", ""),
        "to": tx.get("to", ""),
        "direction": transaction_direction(tx, address),
        "status": "success" if transaction_succeeded(tx) else "failed",
        "value_native": format_decimal(
            wei_to_native_strict(tx.get("value"), "value"),
            18,
        ),
        "native_symbol": settings.native_symbol,
        "gas": tx.get("gas", ""),
        "gasPrice": tx.get("gasPrice", ""),
        "gasUsed": tx.get("gasUsed", ""),
        "fee_native": format_decimal(transaction_fee_native(tx), 18),
        "nonce": tx.get("nonce", ""),
        "methodId": tx.get("methodId", ""),
        "functionName": csv_safe_text(tx.get("functionName", "")),
        "txreceipt_status": tx.get("txreceipt_status", ""),
        "isError": tx.get("isError", ""),
        "confirmations": tx.get("confirmations", ""),
    }


def file_signature(info: os.stat_result | None) -> tuple[int, ...] | None:
    return None if info is None else (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def stat_if_exists(path: Path) -> os.stat_result | None:
    try:
        return path.stat()
    except FileNotFoundError:
        return None


def append_csv(
    path: Path,
    txs: Iterable[Mapping[str, Any]],
    *,
    address: str,
    settings: Settings,
    stop: StopController | None = None,
) -> int:
    """Atomically update a single-writer CSV; use a separate file per wallet."""
    try:
        path = path.expanduser().resolve()
    except (OSError, RuntimeError) as exc:
        raise AppError(f"Cannot resolve CSV path {path}: {exc}") from exc

    # Validate and format every candidate before staging the output.
    # A malformed transaction cannot leave a half-exported CSV behind.
    candidate_rows: dict[str, dict[str, Any]] = {}
    for tx in txs:
        if stop is not None:
            stop.raise_if_set()
        if not isinstance(tx, Mapping):
            raise APIError(f"Cannot export non-object transaction: {type(tx).__name__}")
        validated = validate_transaction(tx, page=0, end_block=MAX_EVM_INTEGER)
        tx_hash = validated["hash"]
        if transaction_direction(validated, address) == "other":
            raise APIError(f"Cannot export unrelated transaction {tx_hash}")
        if tx_hash in candidate_rows:
            raise APIError(f"Duplicate transaction in export batch: {tx_hash}")
        candidate_rows[tx_hash] = tx_to_csv_row(
            validated, address=address, settings=settings
        )

    temp_path: Path | None = None
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        initial = stat_if_exists(path)
        if initial is not None and not stat.S_ISREG(initial.st_mode):
            raise AppError(f"CSV path is not a regular file: {path}")
        existing_hashes = load_existing_candidate_hashes(
            path, chain_id=settings.chain_id, candidate_hashes=set(candidate_rows), stop=stop,
        )
        rows_to_write = [row for tx_hash, row in candidate_rows.items() if tx_hash not in existing_hashes]
        needs_header = initial is None or initial.st_size == 0
        if stop is not None:
            stop.raise_if_set()
        if file_signature(stat_if_exists(path)) != file_signature(initial):
            raise AppError(f"CSV changed during export: {path}; retry with a single writer")
        if not needs_header and not rows_to_write:
            return 0

        # Stage the complete file in the same directory; a failed export or
        # interruption leaves the old CSV intact. Copy in bounded-size chunks.
        with tempfile.NamedTemporaryFile(mode="wb", dir=path.parent,
                                         prefix=f".{path.name}.", suffix=".tmp", delete=False) as handle:
            temp_path = Path(handle.name)
            if not needs_header:
                with path.open("rb") as source:
                    last_byte = b""
                    while chunk := source.read(1024 * 1024):
                        if stop is not None:
                            stop.raise_if_set()
                        handle.write(chunk)
                        last_byte = chunk[-1:]
                    if last_byte not in (b"\n", b"\r"):
                        handle.write(b"\n")
        with temp_path.open("a", encoding="utf-8", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=CSV_FIELDS, extrasaction="raise")
            if needs_header:
                writer.writeheader()
            for row in rows_to_write:
                if stop is not None:
                    stop.raise_if_set()
                writer.writerow(row)
            handle.flush()
            os.fsync(handle.fileno())
        if initial is not None:
            os.chmod(temp_path, stat.S_IMODE(initial.st_mode))
        if stop is not None:
            stop.raise_if_set()
        # Detect modifications during staging. This is not a multi-writer lock.
        current = stat_if_exists(path)
        if file_signature(current) != file_signature(initial):
            raise AppError(f"CSV changed during export: {path}; retry with a single writer")
        os.replace(temp_path, path)
        temp_path = None
    except (OSError, csv.Error, UnicodeError) as exc:
        raise AppError(f"Cannot update CSV {path}: {exc}") from exc
    finally:
        if temp_path is not None:
            try:
                temp_path.unlink(missing_ok=True)
            except OSError:
                LOG.warning("Could not remove staged CSV %s", temp_path)

    return len(rows_to_write)


def _transaction_range(txs: Sequence[Mapping[str, Any]]) -> dict[str, Any] | None:
    if not txs:
        return None
    newest = txs[0]
    oldest = txs[-1]
    return {
        "newest_block": int_strict(newest.get("blockNumber"), "newest blockNumber"),
        "newest_time_utc": iso_utc_strict(newest.get("timeStamp"), "newest timeStamp"),
        "oldest_block": int_strict(oldest.get("blockNumber"), "oldest blockNumber"),
        "oldest_time_utc": iso_utc_strict(oldest.get("timeStamp"), "oldest timeStamp"),
    }


def summary_dict(
    *,
    address: str,
    balance: Decimal,
    balance_block: int | None,
    balance_source: str,
    price_usd: Decimal | None,
    txs: Sequence[Mapping[str, Any]],
    requested_count: int,
    stats: TxStats,
    elapsed: float,
    settings: Settings,
    snapshot_block: int,
    latest_block: int,
) -> dict[str, Any]:
    stats_dict = {
        key: str(value) if isinstance(value, Decimal) else value
        for key, value in {**asdict(stats), "net_flow": stats.net_flow}.items()
    }
    result: dict[str, Any] = {
        "address": address,
        "chain_id": settings.chain_id,
        "native_symbol": settings.native_symbol,
        "latest_block_at_start": latest_block,
        "snapshot_block": snapshot_block,
        "balance_block": balance_block,
        "balance_source": balance_source,
        "balance_matches_snapshot": (
            balance_block is not None and balance_block == snapshot_block
        ),
        "balance": str(balance),
        "transactions": len(txs),
        "requested_transactions": requested_count,
        "transaction_limit_reached": len(txs) >= requested_count,
        "transaction_range": _transaction_range(txs),
        "stats_scope": "sampled normal transactions only; excludes internal/token transfers and other balance changes",
        "fee_scope": "gasUsed * gasPrice only; excludes separately charged L1/blob fees",
        "stats": stats_dict,
        "elapsed_seconds": round(elapsed, 3),
    }
    if price_usd is not None:
        result["price_usd"] = str(price_usd)
        result["price_scope"] = "current ETH/USD price, not historical at snapshot_block"
        with localcontext(ACCOUNTING_CONTEXT):
            result["balance_usd"] = str(balance * price_usd)
    return result


def print_summary(summary: Mapping[str, Any]) -> None:
    stats = summary["stats"]
    symbol = summary["native_symbol"]
    LOG.info("-" * 72)
    LOG.info("Address             : %s", summary["address"])
    LOG.info("Chain ID            : %s", summary["chain_id"])
    LOG.info("Latest block(start) : %s", summary["latest_block_at_start"])
    LOG.info("Snapshot block      : %s", summary["snapshot_block"])
    LOG.info(
        "Balance block       : %s (%s)",
        summary["balance_block"],
        summary["balance_source"],
    )
    LOG.info(
        "Balance             : %s %s",
        format_decimal(Decimal(str(summary["balance"]))),
        symbol,
    )
    if "price_usd" in summary:
        LOG.info(
            "%s price           : $%s (current)",
            symbol,
            format_decimal(Decimal(str(summary["price_usd"])), 2),
        )
        LOG.info(
            "Balance value       : ~$%s",
            format_decimal(Decimal(str(summary["balance_usd"])), 2),
        )
    LOG.info(
        "Transactions        : %d / requested %d",
        summary["transactions"],
        summary["requested_transactions"],
    )
    LOG.info("Successful / failed: %s / %s", stats["successful"], stats["failed"])
    LOG.info("Self-transfers      : %s", stats["self_transfers"])
    LOG.info(
        "Total received      : %s %s",
        format_decimal(Decimal(stats["total_received"])),
        symbol,
    )
    LOG.info(
        "Total sent          : %s %s",
        format_decimal(Decimal(stats["total_sent"])),
        symbol,
    )
    LOG.info(
        "Execution gas fees  : %s %s",
        format_decimal(Decimal(stats["total_fees"])),
        symbol,
    )
    LOG.info(
        "Net sampled flow    : %s %s",
        format_decimal(Decimal(stats["net_flow"])),
        symbol,
    )
    LOG.info("Flow scope          : %s", summary["stats_scope"])
    LOG.info("Fee scope           : %s", summary["fee_scope"])
    LOG.info("Execution time      : %.2fs", summary["elapsed_seconds"])
    LOG.info("-" * 72)


def resolve_balance(
    client: EtherscanClient,
    *,
    address: str,
    snapshot_block: int,
    latest_block: int,
    use_historical_balance: bool,
) -> tuple[Decimal, int | None, str]:
    distance = latest_block - snapshot_block
    if distance < 0:
        raise ValidationError("snapshot block cannot be above the latest block")

    if distance < RECENT_BALANCE_BLOCK_WINDOW:
        return client.get_balance(address, hex(snapshot_block)), snapshot_block, "recent-block"

    if use_historical_balance:
        return (
            client.get_historical_balance(address, snapshot_block),
            snapshot_block,
            "historical-pro",
        )

    LOG.warning(
        "Snapshot block %d is older than Etherscan's %d-block recent-balance window; "
        "using a live latest balance (exact block unknown). Use "
        "--historical-balance if your API plan supports the PRO endpoint.",
        snapshot_block,
        RECENT_BALANCE_BLOCK_WINDOW,
    )
    # A live `latest` query is not tied to the block sampled at startup.
    # Never label this balance with a block number we did not actually query.
    return client.get_balance(address, "latest"), None, "latest-fallback"


def run(args: argparse.Namespace, stop: StopController) -> None:
    address = validate_address(args.address)
    api_key = (args.api_key or os.getenv("ETHERSCAN_API_KEY", "")).strip()
    if not api_key:
        raise ValidationError("Provide --api-key or set ETHERSCAN_API_KEY")

    symbol = normalize_symbol(args.symbol)
    settings = Settings(
        base_url=args.base_url,
        chain_id=str(args.chain_id),
        native_symbol=symbol,
        connect_timeout=args.connect_timeout,
        read_timeout=args.read_timeout,
        max_retries=args.retries,
        backoff_base=args.backoff_base,
        backoff_max=args.backoff_max,
        jitter=args.jitter,
        requests_per_second=args.rps,
        page_size=args.page_size,
        workers=args.workers,
        pool_size=args.pool_size,
    )
    settings.validate()

    started = time.perf_counter()
    with EtherscanClient(api_key, settings, stop) as client:
        latest_block = client.get_latest_block()
        snapshot_block = args.end_block if args.end_block is not None else latest_block
        if snapshot_block > latest_block:
            raise ValidationError(
                f"--end-block {snapshot_block} is above latest block {latest_block}"
            )

        balance, balance_block, balance_source = resolve_balance(
            client,
            address=address,
            snapshot_block=snapshot_block,
            latest_block=latest_block,
            use_historical_balance=args.historical_balance,
        )

        price_usd: Decimal | None = None
        if args.price_auto and settings.chain_id == "1" and settings.native_symbol == "ETH":
            try:
                price_usd = client.get_eth_price()
            except APIError as exc:
                LOG.warning("ETH/USD price is unavailable: %s", exc)

        txs = client.get_transactions(address, args.count, snapshot_block)

    stop.raise_if_set()
    stats = calculate_stats(txs, address, stop=stop)
    stop.raise_if_set()

    # Complete requested persistence before reporting success on stdout.
    if args.csv:
        path = Path(args.csv)
        written = append_csv(path, txs, address=address, settings=settings, stop=stop)
        LOG.info(
            "CSV updated: +%d new rows -> %s",
            written,
            path.expanduser().resolve(),
        )

    summary = summary_dict(
        address=address,
        balance=balance,
        balance_block=balance_block,
        balance_source=balance_source,
        price_usd=price_usd,
        txs=txs,
        requested_count=args.count,
        stats=stats,
        elapsed=time.perf_counter() - started,
        settings=settings,
        snapshot_block=snapshot_block,
        latest_block=latest_block,
    )

    stop.raise_if_set()
    if args.json:
        print(json.dumps(summary, ensure_ascii=False, indent=2), flush=True)
    else:
        print_summary(summary)


def bounded_int(minimum: int, maximum: int | None = None):
    def parse(value: str) -> int:
        try:
            number = int(value)
        except ValueError as exc:
            raise argparse.ArgumentTypeError("must be an integer") from exc
        if number < minimum:
            raise argparse.ArgumentTypeError(f"must be >= {minimum}")
        if maximum is not None and number > maximum:
            raise argparse.ArgumentTypeError(f"must be <= {maximum}")
        return number

    return parse


def finite_float(
    *,
    minimum: float | None = None,
    maximum: float | None = None,
    minimum_inclusive: bool = True,
):
    def parse(value: str) -> float:
        try:
            number = float(value)
        except ValueError as exc:
            raise argparse.ArgumentTypeError("must be a number") from exc
        if not math.isfinite(number):
            raise argparse.ArgumentTypeError("must be finite")
        if minimum is not None:
            invalid = number < minimum if minimum_inclusive else number <= minimum
            if invalid:
                operator = ">=" if minimum_inclusive else ">"
                raise argparse.ArgumentTypeError(f"must be {operator} {minimum}")
        if maximum is not None and number > maximum:
            raise argparse.ArgumentTypeError(f"must be <= {maximum}")
        return number

    return parse


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Analyze an EVM wallet through Etherscan API V2",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("address", help="EVM wallet address")
    parser.add_argument(
        "--api-key",
        help="Etherscan API key (prefer ETHERSCAN_API_KEY to avoid process-list exposure)",
    )
    parser.add_argument(
        "--chain-id",
        type=bounded_int(1, MAX_EVM_INTEGER),
        default=1,
        help="EVM chain ID",
    )
    parser.add_argument(
        "--symbol",
        default="ETH",
        help="native currency symbol, e.g. ETH, BNB, POL",
    )
    parser.add_argument(
        "--count",
        type=bounded_int(1),
        default=100,
        help="latest normal transactions to analyze",
    )
    parser.add_argument(
        "--end-block",
        type=bounded_int(0, MAX_EVM_INTEGER),
        help="fixed snapshot block; latest by default",
    )
    parser.add_argument(
        "--historical-balance",
        action="store_true",
        help=(
            "use Etherscan's PRO historical-balance endpoint when --end-block is "
            f"older than the recent {RECENT_BALANCE_BLOCK_WINDOW}-block window"
        ),
    )
    parser.add_argument("--csv", metavar="PATH", help="append new transactions to CSV (one wallet per file; single writer)")
    parser.add_argument(
        "--json",
        action="store_true",
        help="print machine-readable JSON summary to stdout",
    )
    parser.add_argument(
        "--no-price-auto",
        dest="price_auto",
        action="store_false",
        help="disable automatic current ETH/USD lookup on Ethereum mainnet",
    )
    parser.set_defaults(price_auto=True)
    parser.add_argument(
        "--workers",
        type=bounded_int(1, 32),
        default=3,
        help="parallel transaction-page requests",
    )
    parser.add_argument(
        "--pool-size",
        type=bounded_int(1, 256),
        default=8,
        help="HTTP connection pool size",
    )
    parser.add_argument(
        "--page-size",
        type=bounded_int(1, 1000),
        default=1000,
        help="records per transaction request",
    )
    parser.add_argument(
        "--rps",
        type=finite_float(minimum=0.0, maximum=30.0, minimum_inclusive=False),
        default=2.8,
        help="global requests per second",
    )
    parser.add_argument(
        "--retries",
        type=bounded_int(1, 20),
        default=7,
        help="attempts per request",
    )
    parser.add_argument(
        "--backoff-base",
        type=finite_float(minimum=0.0, minimum_inclusive=False),
        default=1.0,
        help="initial retry backoff seconds",
    )
    parser.add_argument(
        "--backoff-max",
        type=finite_float(minimum=0.0, minimum_inclusive=False),
        default=30.0,
        help="maximum exponential backoff seconds",
    )
    parser.add_argument(
        "--jitter",
        type=finite_float(minimum=0.0, maximum=1.0),
        default=0.25,
        help="backoff jitter fraction",
    )
    parser.add_argument(
        "--connect-timeout",
        type=finite_float(minimum=0.0, minimum_inclusive=False),
        default=5.0,
        help="HTTP connect timeout seconds",
    )
    parser.add_argument(
        "--read-timeout",
        type=finite_float(minimum=0.0, minimum_inclusive=False),
        default=25.0,
        help="HTTP read timeout seconds",
    )
    parser.add_argument("--base-url", default=DEFAULT_BASE_URL, help=argparse.SUPPRESS)
    parser.add_argument("--verbose", action="store_true", help="enable debug logging")
    return parser


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s | %(levelname)-8s | %(message)s",
        datefmt="%H:%M:%S",
    )

    # urllib3 logs full request paths, including query-string API keys, at DEBUG.
    # Redact all CLI log output, including chained exception tracebacks.
    key = (args.api_key or os.getenv("ETHERSCAN_API_KEY", "")).strip()
    for handler in logging.getLogger().handlers:
        handler.setFormatter(SecretFormatter(
            key, "%(asctime)s | %(levelname)-8s | %(message)s", datefmt="%H:%M:%S",
        ))
    logging.getLogger("urllib3").setLevel(logging.WARNING)

    if args.backoff_base > args.backoff_max:
        parser.error("--backoff-base cannot exceed --backoff-max")

    stop = StopController()
    signal.signal(signal.SIGINT, stop.request_stop)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, stop.request_stop)

    try:
        run(args, stop)
        return 0
    except KeyboardInterrupt:
        LOG.error("Interrupted")
        return 130
    except ValidationError as exc:
        LOG.error("Configuration error: %s", exc)
        return 2
    except AppError as exc:
        LOG.error("Fatal error: %s", exc)
        return 1
    except BrokenPipeError:
        # Avoid a secondary flush failure and traceback during interpreter exit.
        try:
            import sys
            with open(os.devnull, "w") as sink:
                os.dup2(sink.fileno(), sys.stdout.fileno())
        except (OSError, AttributeError, ValueError):
            pass
        return 1
    except Exception:
        LOG.exception("Unexpected fatal error")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
