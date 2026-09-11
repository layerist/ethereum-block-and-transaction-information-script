#!/usr/bin/env python3
"""
Etherscan Wallet Analyzer v7

Key improvements over v6:
- strictly validates transaction numeric/address/status fields before accounting
- refuses silent zero-substitution for malformed API values in stats and CSV output
- recreates a thread-local HTTP session after transport failures
- validates backoff/jitter/pool configuration more completely
- verifies descending pagination order across page boundaries
- checks page ordering so unstable/malformed pagination fails loudly
- limits CSV dedupe memory to the active chain while preserving schema validation
- keeps API-key redaction, retry pacing, snapshot-stable pagination and graceful shutdown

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
import threading
import time
from concurrent.futures import Future, ThreadPoolExecutor, as_completed
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_DOWN, getcontext
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence
from urllib.parse import urlparse

import requests
from requests.adapters import HTTPAdapter

getcontext().prec = 50

LOG = logging.getLogger("etherscan_wallet_analyzer")
ADDRESS_RE = re.compile(r"^0x[a-fA-F0-9]{40}$")
TX_HASH_RE = re.compile(r"^0x[a-fA-F0-9]{64}$")
HEX_QUANTITY_RE = re.compile(r"^0x[0-9a-fA-F]+$")
WEI_PER_COIN = Decimal("1000000000000000000")
DEFAULT_BASE_URL = "https://api.etherscan.io/v2/api"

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


class AppError(RuntimeError):
    """Base application error."""


class APIError(AppError):
    """Etherscan returned an API-level error."""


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
        parsed = urlparse(self.base_url)
        if parsed.scheme != "https" or not parsed.netloc:
            raise ValidationError("base_url must be a valid HTTPS URL")
        if not self.chain_id.isdigit() or int(self.chain_id) <= 0:
            raise ValidationError("chain_id must be a positive integer")
        if not self.native_symbol.strip():
            raise ValidationError("native_symbol cannot be empty")
        if self.connect_timeout <= 0 or self.read_timeout <= 0:
            raise ValidationError("timeouts must be positive")
        if not 1 <= self.max_retries <= 20:
            raise ValidationError("max_retries must be in [1, 20]")
        if not 0 < self.requests_per_second <= 30:
            raise ValidationError("requests_per_second must be in (0, 30]")
        if not 1 <= self.page_size <= 1000:
            raise ValidationError("page_size must be in [1, 1000]")
        if not 1 <= self.workers <= 32:
            raise ValidationError("workers must be in [1, 32]")
        if self.pool_size < self.workers:
            raise ValidationError("pool_size must be at least workers")
        if self.pool_size > 256:
            raise ValidationError("pool_size must be <= 256")
        if self.backoff_base <= 0 or self.backoff_max <= 0:
            raise ValidationError("backoff values must be positive")
        if self.backoff_base > self.backoff_max:
            raise ValidationError("backoff_base cannot exceed backoff_max")
        if not 0 <= self.jitter <= 1:
            raise ValidationError("jitter must be in [0, 1]")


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
        return self.total_received - self.total_sent - self.total_fees


class StopController:
    def __init__(self) -> None:
        self.event = threading.Event()
        self._signal_count = 0
        self._lock = threading.Lock()

    def request_stop(self, *_: object) -> None:
        with self._lock:
            self._signal_count += 1
            count = self._signal_count
        self.event.set()
        if count == 1:
            LOG.warning("Interrupt received; cancelling pending work...")
        else:
            raise KeyboardInterrupt

    def raise_if_set(self) -> None:
        if self.event.is_set():
            raise KeyboardInterrupt

    def wait(self, seconds: float) -> None:
        if seconds > 0 and self.event.wait(seconds):
            raise KeyboardInterrupt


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

    def penalize(self) -> None:
        with self._lock:
            self._extra_delay = min(max(self._extra_delay * 1.75, 0.25), 5.0)

    def reward(self) -> None:
        with self._lock:
            self._extra_delay *= 0.85
            if self._extra_delay < 0.01:
                self._extra_delay = 0.0


class EtherscanClient:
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

    def __enter__(self) -> "EtherscanClient":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def _session(self) -> requests.Session:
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
            {"User-Agent": "Etherscan-Wallet-Analyzer/7.0", "Accept": "application/json"}
        )
        self._local.session = session
        with self._sessions_lock:
            self._sessions.append(session)
        return session

    def close(self) -> None:
        with self._sessions_lock:
            sessions, self._sessions = self._sessions, []
        for session in sessions:
            session.close()

    def _discard_thread_session(self) -> None:
        session = getattr(self._local, "session", None)
        if session is None:
            return
        try:
            session.close()
        finally:
            self._local.session = None
            with self._sessions_lock:
                try:
                    self._sessions.remove(session)
                except ValueError:
                    pass

    def _sleep_backoff(self, attempt: int, retry_after: float | None = None) -> None:
        if retry_after is None:
            base = min(self.settings.backoff_base * (2**attempt), self.settings.backoff_max)
            delay = base * random.uniform(1.0 - self.settings.jitter, 1.0 + self.settings.jitter)
        else:
            delay = min(max(retry_after, 0.0), self.settings.backoff_max)
        LOG.debug("Retrying in %.2f seconds", delay)
        self.stop.wait(delay)

    @staticmethod
    def _retry_after(response: requests.Response | None) -> float | None:
        if response is None:
            return None
        raw = response.headers.get("Retry-After", "").strip()
        if not raw:
            return None
        try:
            return max(float(raw), 0.0)
        except ValueError:
            try:
                dt = parsedate_to_datetime(raw)
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                return max((dt - datetime.now(timezone.utc)).total_seconds(), 0.0)
            except (TypeError, ValueError, OverflowError):
                return None

    @staticmethod
    def _is_no_transactions(result: Any, message: str) -> bool:
        text = f"{message} {result}".lower()
        return result == [] or "no transactions found" in text

    @staticmethod
    def _is_rate_limit(result: Any, message: str) -> bool:
        text = f"{message} {result}".lower()
        markers = ("rate limit", "max calls per sec", "too many requests", "throttl")
        return any(marker in text for marker in markers)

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
        )
        return any(marker in text for marker in markers)

    def _redact(self, value: object) -> str:
        text = str(value)
        if self.api_key:
            text = text.replace(self.api_key, "<redacted>")
        text = re.sub(
            r"(?i)(apikey=)[^&\\s]+",
            r"\\1<redacted>",
            text,
        )
        return text

    def request(self, params: Mapping[str, Any]) -> dict[str, Any]:
        query = {**params, "chainid": self.settings.chain_id, "apikey": self.api_key}
        last_error: BaseException | None = None

        for attempt in range(self.settings.max_retries):
            self.stop.raise_if_set()
            response: requests.Response | None = None
            try:
                self.pacer.acquire(self.stop)
                response = self._session().get(
                    self.settings.base_url,
                    params=query,
                    timeout=(self.settings.connect_timeout, self.settings.read_timeout),
                )

                if response.status_code == 429:
                    raise RateLimitError("HTTP 429 Too Many Requests")
                if response.status_code in {408, 425} or 500 <= response.status_code <= 599:
                    raise RetryableAPIError(f"Etherscan HTTP {response.status_code}")
                response.raise_for_status()

                try:
                    data = response.json()
                except ValueError as exc:
                    preview = response.text[:200].replace("\n", " ")
                    raise RetryableAPIError(f"Invalid JSON response: {preview!r}") from exc
                if not isinstance(data, dict):
                    raise RetryableAPIError("Etherscan response is not a JSON object")

                rpc_error = data.get("error")
                if isinstance(rpc_error, dict):
                    rpc_message = self._redact(rpc_error.get("message", rpc_error))
                    rpc_code = rpc_error.get("code")
                    if self._is_rate_limit(rpc_error, rpc_message):
                        raise RateLimitError(f"JSON-RPC error {rpc_code}: {rpc_message}")
                    if self._is_temporary_api_error(rpc_error, rpc_message):
                        raise RetryableAPIError(f"JSON-RPC error {rpc_code}: {rpc_message}")
                    raise APIError(f"JSON-RPC error {rpc_code}: {rpc_message}")

                status = str(data.get("status", ""))
                message = str(data.get("message", ""))
                result = data.get("result")
                if status == "0":
                    if self._is_no_transactions(result, message):
                        self.pacer.reward()
                        return {**data, "result": []}
                    if self._is_rate_limit(result, message):
                        raise RateLimitError(self._redact(result or message))
                    if self._is_temporary_api_error(result, message):
                        raise RetryableAPIError(
                            f"Etherscan temporary API error: {self._redact(result or message)}"
                        )
                    raise APIError(
                        f"Etherscan API error: {self._redact(result or message or 'unknown error')}"
                    )

                self.pacer.reward()
                return data

            except KeyboardInterrupt:
                raise
            except RateLimitError as exc:
                last_error = exc
                self.pacer.penalize()
                LOG.warning(
                    "Rate limited (attempt %d/%d): %s",
                    attempt + 1,
                    self.settings.max_retries,
                    self._redact(exc),
                )
                if attempt + 1 < self.settings.max_retries:
                    self._sleep_backoff(attempt, self._retry_after(response))
            except (requests.Timeout, requests.ConnectionError, RetryableAPIError) as exc:
                last_error = exc
                if isinstance(exc, (requests.Timeout, requests.ConnectionError)):
                    self._discard_thread_session()
                LOG.warning(
                    "Temporary request failure (attempt %d/%d): %s",
                    attempt + 1,
                    self.settings.max_retries,
                    self._redact(exc),
                )
                if attempt + 1 < self.settings.max_retries:
                    self._sleep_backoff(attempt, self._retry_after(response))
            except requests.RequestException as exc:
                raise APIError(f"Permanent HTTP failure: {self._redact(exc)}") from exc

        raise APIError(
            f"Request failed after {self.settings.max_retries} attempts: {self._redact(last_error)}"
        )

    def get_latest_block(self) -> int:
        data = self.request({"module": "proxy", "action": "eth_blockNumber"})
        result = data.get("result")
        if not isinstance(result, str) or not HEX_QUANTITY_RE.fullmatch(result):
            raise APIError(f"Unexpected latest block response: {result!r}")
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

    def get_eth_price(self) -> Decimal:
        data = self.request({"module": "stats", "action": "ethprice"})
        result = data.get("result")
        if not isinstance(result, dict):
            raise APIError("Unexpected ETH price response")
        return decimal_strict(result.get("ethusd"), "ethusd")

    def fetch_transaction_page(self, address: str, page: int, offset: int, end_block: int) -> list[dict[str, Any]]:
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
            }
        )
        result = data.get("result", [])
        if not isinstance(result, list):
            raise APIError(f"Unexpected transaction list for page {page}")
        if any(not isinstance(tx, dict) for tx in result):
            raise APIError(f"Malformed transaction item on page {page}")
        return result

    def get_transactions(self, address: str, limit: int, end_block: int) -> list[dict[str, Any]]:
        if limit <= 0:
            return []

        # IMPORTANT: Etherscan's `page` is relative to `offset`.
        # `offset` therefore must remain constant for every page. Changing the
        # final page to a smaller offset shifts its start position and causes
        # overlap/missing transactions.
        page_size = min(self.settings.page_size, limit)
        page_count = math.ceil(limit / page_size)
        pages: dict[int, list[dict[str, Any]]] = {}
        workers = min(self.settings.workers, page_count)

        with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="etherscan") as executor:
            futures: dict[Future[list[dict[str, Any]]], int] = {
                executor.submit(
                    self.fetch_transaction_page,
                    address,
                    page,
                    page_size,
                    end_block,
                ): page
                for page in range(1, page_count + 1)
            }
            try:
                for future in as_completed(futures):
                    self.stop.raise_if_set()
                    page = futures[future]
                    pages[page] = future.result()
                    LOG.debug("Fetched page %d: %d transactions", page, len(pages[page]))
            except BaseException:
                for future in futures:
                    future.cancel()
                raise

        ordered: list[dict[str, Any]] = []
        seen: set[str] = set()
        previous_block: int | None = None

        for page in range(1, page_count + 1):
            batch = pages.get(page)
            if batch is None:
                raise APIError(f"Transaction page {page} was not fetched")
            if not batch:
                break

            for raw_tx in batch:
                tx = validate_transaction(raw_tx, page=page, end_block=end_block)
                tx_hash = str(tx["hash"]).lower()
                block_number = int(str(tx["blockNumber"]))

                if previous_block is not None and block_number > previous_block:
                    raise APIError(
                        f"Transaction page {page} is not sorted descending by block: "
                        f"{block_number} followed {previous_block}"
                    )
                previous_block = block_number

                if tx_hash in seen:
                    LOG.debug("Duplicate transaction skipped: %s", tx_hash)
                    continue

                seen.add(tx_hash)
                ordered.append(tx)
                if len(ordered) >= limit:
                    return ordered

            if len(batch) < page_size:
                break

        return ordered


def decimal_strict(value: Any, field: str) -> Decimal:
    try:
        result = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise APIError(f"Invalid numeric value for {field}: {value!r}") from exc
    if not result.is_finite():
        raise APIError(f"Non-finite numeric value for {field}: {value!r}")
    return result


def int_strict(value: Any, field: str, *, minimum: int = 0) -> int:
    try:
        number = int(str(value))
    except (TypeError, ValueError) as exc:
        raise APIError(f"Invalid integer value for {field}: {value!r}") from exc
    if number < minimum:
        raise APIError(f"{field} must be >= {minimum}: {value!r}")
    return number


def validate_optional_evm_address(value: Any, field: str) -> str:
    text = str(value or "").strip().lower()
    # Contract creation legitimately has an empty `to` field.
    if text == "" and field == "to":
        return text
    if not ADDRESS_RE.fullmatch(text):
        raise APIError(f"Invalid {field} address: {value!r}")
    return text


def validate_transaction(tx: Mapping[str, Any], *, page: int, end_block: int) -> dict[str, Any]:
    tx_hash = str(tx.get("hash", "")).lower()
    if not TX_HASH_RE.fullmatch(tx_hash):
        raise APIError(f"Invalid transaction hash on page {page}: {tx.get('hash')!r}")

    block_number = int_strict(tx.get("blockNumber"), f"blockNumber for {tx_hash}")
    if block_number > end_block:
        raise APIError(
            f"Transaction {tx_hash} is outside snapshot block {end_block}: block={block_number}"
        )

    # Validate every field used by accounting/export. Returning a shallow copy
    # keeps the original API shape while guaranteeing downstream calculations
    # cannot silently turn malformed values into zero.
    int_strict(tx.get("timeStamp"), f"timeStamp for {tx_hash}")
    validate_optional_evm_address(tx.get("from"), "from")
    validate_optional_evm_address(tx.get("to"), "to")
    for field in ("value", "gas", "gasPrice", "gasUsed", "nonce", "confirmations"):
        int_strict(tx.get(field, "0"), f"{field} for {tx_hash}")

    is_error = str(tx.get("isError", "0"))
    receipt = str(tx.get("txreceipt_status", "1"))
    if is_error not in {"0", "1"}:
        raise APIError(f"Invalid isError for {tx_hash}: {is_error!r}")
    if receipt not in {"", "0", "1"}:
        raise APIError(f"Invalid txreceipt_status for {tx_hash}: {receipt!r}")

    return dict(tx)


def safe_decimal(value: Any) -> Decimal:
    try:
        result = Decimal(str(value))
        return result if result.is_finite() else Decimal(0)
    except (InvalidOperation, TypeError, ValueError):
        return Decimal(0)


def wei_to_native(value: Any) -> Decimal:
    return safe_decimal(value) / WEI_PER_COIN


def wei_to_native_strict(value: Any, field: str) -> Decimal:
    return decimal_strict(value, field) / WEI_PER_COIN


def format_decimal(value: Decimal, places: int = 8) -> str:
    quantum = Decimal(1).scaleb(-places)
    return format(value.quantize(quantum, rounding=ROUND_DOWN), "f")


def iso_utc(timestamp: Any) -> str:
    try:
        return datetime.fromtimestamp(int(timestamp), tz=timezone.utc).isoformat()
    except (TypeError, ValueError, OverflowError, OSError):
        return ""


def validate_address(address: str) -> str:
    normalized = address.strip()
    if not ADDRESS_RE.fullmatch(normalized):
        raise ValidationError(f"Invalid EVM address: {address!r}")
    return normalized.lower()


def transaction_succeeded(tx: Mapping[str, Any]) -> bool:
    return str(tx.get("isError", "0")) != "1" and str(tx.get("txreceipt_status", "1")) != "0"


def transaction_fee_native(tx: Mapping[str, Any]) -> Decimal:
    gas_used = decimal_strict(tx.get("gasUsed"), "gasUsed")
    gas_price = decimal_strict(tx.get("gasPrice"), "gasPrice")
    return (gas_used * gas_price) / WEI_PER_COIN


def transaction_direction(tx: Mapping[str, Any], address: str) -> str:
    tx_from = str(tx.get("from", "")).lower()
    tx_to = str(tx.get("to", "")).lower()
    if tx_from == address and tx_to == address:
        return "self"
    if tx_from == address:
        return "out"
    if tx_to == address:
        return "in"
    return "other"


def calculate_stats(txs: Sequence[Mapping[str, Any]], address: str) -> TxStats:
    address = address.lower()
    received = sent = fees = Decimal(0)
    successful = failed = self_transfers = 0

    for tx in txs:
        succeeded = transaction_succeeded(tx)
        successful += int(succeeded)
        failed += int(not succeeded)
        tx_from = str(tx.get("from", "")).lower()
        tx_to = str(tx.get("to", "")).lower()
        value = wei_to_native_strict(tx.get("value"), "value")

        if tx_from == address and tx_to == address:
            self_transfers += 1
        elif succeeded and tx_to == address:
            received += value
        elif succeeded and tx_from == address:
            sent += value

        if tx_from == address:
            fees += transaction_fee_native(tx)

    return TxStats(received, sent, fees, successful, failed, self_transfers)


def load_existing_keys(path: Path, chain_id_filter: str | None = None) -> set[tuple[str, str]]:
    if not path.exists() or path.stat().st_size == 0:
        return set()

    keys: set[tuple[str, str]] = set()
    try:
        with path.open("r", encoding="utf-8-sig", newline="") as handle:
            reader = csv.DictReader(handle)
            actual_fields = tuple(reader.fieldnames or ())
            if actual_fields != CSV_FIELDS:
                raise AppError(
                    f"Existing CSV {path} has an incompatible schema. "
                    "Use a new CSV path or migrate the file before appending. "
                    f"Expected columns: {', '.join(CSV_FIELDS)}"
                )

            for row_number, row in enumerate(reader, start=2):
                chain_id = str(row.get("chain_id", "")).strip()
                tx_hash = str(row.get("hash", "")).lower()
                if not chain_id.isdigit() or not TX_HASH_RE.fullmatch(tx_hash):
                    LOG.warning("Ignoring malformed CSV row %d in %s", row_number, path)
                    continue
                if chain_id_filter is None or chain_id == chain_id_filter:
                    keys.add((chain_id, tx_hash))
    except (OSError, csv.Error) as exc:
        raise AppError(f"Cannot read existing CSV {path}: {exc}") from exc

    return keys


def tx_to_csv_row(tx: Mapping[str, Any], *, address: str, settings: Settings) -> dict[str, Any]:
    return {
        "chain_id": settings.chain_id,
        "hash": tx.get("hash", ""),
        "blockNumber": tx.get("blockNumber", ""),
        "timeStamp": iso_utc(tx.get("timeStamp")),
        "from": tx.get("from", ""),
        "to": tx.get("to", ""),
        "direction": transaction_direction(tx, address),
        "status": "success" if transaction_succeeded(tx) else "failed",
        "value_native": format_decimal(wei_to_native(tx.get("value")), 18),
        "native_symbol": settings.native_symbol,
        "gas": tx.get("gas", ""),
        "gasPrice": tx.get("gasPrice", ""),
        "gasUsed": tx.get("gasUsed", ""),
        "fee_native": format_decimal(transaction_fee_native(tx), 18),
        "nonce": tx.get("nonce", ""),
        "methodId": tx.get("methodId", ""),
        "functionName": tx.get("functionName", ""),
        "txreceipt_status": tx.get("txreceipt_status", ""),
        "isError": tx.get("isError", ""),
        "confirmations": tx.get("confirmations", ""),
    }


def append_csv(path: Path, txs: Iterable[Mapping[str, Any]], *, address: str, settings: Settings) -> int:
    path = path.expanduser().resolve()
    path.parent.mkdir(parents=True, exist_ok=True)
    existing = load_existing_keys(path, settings.chain_id)
    needs_header = not path.exists() or path.stat().st_size == 0
    written = 0
    try:
        with path.open("a", encoding="utf-8", newline="", buffering=1024 * 1024) as handle:
            writer = csv.DictWriter(handle, fieldnames=CSV_FIELDS, extrasaction="ignore")
            if needs_header:
                writer.writeheader()
            for tx in txs:
                tx_hash = str(tx.get("hash", "")).lower()
                key = (settings.chain_id, tx_hash)
                if not TX_HASH_RE.fullmatch(tx_hash) or key in existing:
                    continue
                writer.writerow(tx_to_csv_row(tx, address=address, settings=settings))
                existing.add(key)
                written += 1
            handle.flush()
            os.fsync(handle.fileno())
    except OSError as exc:
        raise AppError(f"Cannot write CSV {path}: {exc}") from exc
    return written


def summary_dict(*, address: str, balance: Decimal, balance_block: int, price_usd: Decimal | None, txs: Sequence[Mapping[str, Any]], stats: TxStats, elapsed: float, settings: Settings, snapshot_block: int) -> dict[str, Any]:
    result: dict[str, Any] = {
        "address": address,
        "chain_id": settings.chain_id,
        "native_symbol": settings.native_symbol,
        "snapshot_block": snapshot_block,
        "balance_block": balance_block,
        "balance": str(balance),
        "transactions": len(txs),
        "stats": {**asdict(stats), "net_flow": stats.net_flow},
        "elapsed_seconds": round(elapsed, 3),
    }
    result["stats"] = {key: str(value) if isinstance(value, Decimal) else value for key, value in result["stats"].items()}
    if price_usd is not None:
        result["price_usd"] = str(price_usd)
        result["balance_usd"] = str(balance * price_usd)
    return result


def print_summary(summary: Mapping[str, Any]) -> None:
    stats = summary["stats"]
    symbol = summary["native_symbol"]
    LOG.info("-" * 68)
    LOG.info("Address            : %s", summary["address"])
    LOG.info("Chain ID           : %s", summary["chain_id"])
    LOG.info("Snapshot block     : %s", summary["snapshot_block"])
    LOG.info("Balance block      : %s", summary["balance_block"])
    LOG.info("Balance            : %s %s", format_decimal(Decimal(summary["balance"])), symbol)
    if "price_usd" in summary:
        LOG.info("%s price          : $%s", symbol, format_decimal(Decimal(summary["price_usd"]), 2))
        LOG.info("Balance value      : ~$%s", format_decimal(Decimal(summary["balance_usd"]), 2))
    LOG.info("Transactions       : %d", summary["transactions"])
    LOG.info("Successful / failed: %s / %s", stats["successful"], stats["failed"])
    LOG.info("Self-transfers     : %s", stats["self_transfers"])
    LOG.info("Total received     : %s %s", format_decimal(Decimal(stats["total_received"])), symbol)
    LOG.info("Total sent         : %s %s", format_decimal(Decimal(stats["total_sent"])), symbol)
    LOG.info("Network fees       : %s %s", format_decimal(Decimal(stats["total_fees"])), symbol)
    LOG.info("Net sampled flow   : %s %s", format_decimal(Decimal(stats["net_flow"])), symbol)
    LOG.info("Execution time     : %.2fs", summary["elapsed_seconds"])
    LOG.info("-" * 68)


def run(args: argparse.Namespace, stop: StopController) -> None:
    address = validate_address(args.address)
    api_key = (args.api_key or os.getenv("ETHERSCAN_API_KEY", "")).strip()
    if not api_key:
        raise ValidationError("Provide --api-key or set ETHERSCAN_API_KEY")

    settings = Settings(
        base_url=args.base_url,
        chain_id=str(args.chain_id),
        native_symbol=args.symbol.upper(),
        connect_timeout=args.connect_timeout,
        read_timeout=args.read_timeout,
        max_retries=args.retries,
        backoff_base=args.backoff_base,
        backoff_max=args.backoff_max,
        jitter=args.jitter,
        requests_per_second=args.rps,
        page_size=args.page_size,
        workers=args.workers,
        pool_size=max(args.pool_size, args.workers),
    )

    started = time.perf_counter()
    with EtherscanClient(api_key, settings, stop) as client:
        latest_block = client.get_latest_block()
        snapshot_block = args.end_block if args.end_block is not None else latest_block
        if snapshot_block > latest_block:
            raise ValidationError(
                f"--end-block {snapshot_block} is above latest block {latest_block}"
            )

        # Etherscan's normal balance endpoint supports a specific hex block only
        # within the most recent 128 blocks. For older snapshots, keep the
        # analyzer usable on free plans by reporting the latest balance and
        # explicitly recording which block that balance belongs to.
        if latest_block - snapshot_block <= 128:
            balance_block = snapshot_block
            balance = client.get_balance(address, hex(snapshot_block))
        else:
            balance_block = latest_block
            LOG.warning(
                "Snapshot block %d is older than Etherscan's recent-balance window; "
                "using latest balance at block %d. Historical balance requires the "
                "dedicated historical-balance endpoint.",
                snapshot_block,
                latest_block,
            )
            balance = client.get_balance(address, "latest")
        price_usd: Decimal | None = None
        if args.price_auto and settings.chain_id == "1" and settings.native_symbol == "ETH":
            try:
                price_usd = client.get_eth_price()
            except APIError as exc:
                LOG.warning("ETH/USD price is unavailable: %s", exc)
        txs = client.get_transactions(address, args.count, snapshot_block)

    stats = calculate_stats(txs, address)
    summary = summary_dict(
        address=address,
        balance=balance,
        balance_block=balance_block,
        price_usd=price_usd,
        txs=txs,
        stats=stats,
        elapsed=time.perf_counter() - started,
        settings=settings,
        snapshot_block=snapshot_block,
    )
    if args.json:
        print(json.dumps(summary, ensure_ascii=False, indent=2))
    else:
        print_summary(summary)

    if args.csv:
        path = Path(args.csv)
        written = append_csv(path, txs, address=address, settings=settings)
        LOG.info("CSV updated: +%d new rows -> %s", written, path.expanduser().resolve())


def positive_int(value: str) -> int:
    try:
        number = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("must be an integer") from exc
    if number <= 0:
        raise argparse.ArgumentTypeError("must be greater than zero")
    return number


def non_negative_int(value: str) -> int:
    try:
        number = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("must be an integer") from exc
    if number < 0:
        raise argparse.ArgumentTypeError("must be zero or greater")
    return number


def positive_float(value: str) -> float:
    try:
        number = float(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("must be a number") from exc
    if number <= 0:
        raise argparse.ArgumentTypeError("must be greater than zero")
    return number


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Analyze an EVM wallet through Etherscan API V2",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("address", help="EVM wallet address")
    parser.add_argument("--api-key", help="Etherscan API key (prefer ETHERSCAN_API_KEY)")
    parser.add_argument("--chain-id", type=positive_int, default=1, help="EVM chain ID")
    parser.add_argument("--symbol", default="ETH", help="native currency symbol, e.g. ETH, BNB, POL")
    parser.add_argument("--count", type=positive_int, default=100, help="latest normal transactions")
    parser.add_argument("--end-block", type=non_negative_int, help="fixed snapshot block; latest by default")
    parser.add_argument("--csv", metavar="PATH", help="append new transactions to CSV")
    parser.add_argument("--json", action="store_true", help="print machine-readable JSON summary")
    parser.add_argument("--no-price-auto", dest="price_auto", action="store_false", help="disable automatic ETH/USD on chain 1")
    parser.set_defaults(price_auto=True)
    parser.add_argument("--workers", type=positive_int, default=3, help="parallel page requests")
    parser.add_argument("--pool-size", type=positive_int, default=8, help="HTTP connection pool size")
    parser.add_argument("--page-size", type=positive_int, default=1000, help="records per request (max 1000)")
    parser.add_argument("--rps", type=positive_float, default=2.8, help="global requests per second")
    parser.add_argument("--retries", type=positive_int, default=7, help="attempts per request")
    parser.add_argument("--backoff-base", type=positive_float, default=1.0, help="initial retry backoff seconds")
    parser.add_argument("--backoff-max", type=positive_float, default=30.0, help="maximum retry/backoff seconds")
    parser.add_argument("--jitter", type=float, default=0.25, help="backoff jitter fraction in [0, 1]")
    parser.add_argument("--connect-timeout", type=positive_float, default=5.0)
    parser.add_argument("--read-timeout", type=positive_float, default=25.0)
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
    if args.page_size > 1000:
        parser.error("--page-size cannot exceed 1000")
    if args.workers > 32:
        parser.error("--workers cannot exceed 32")
    if args.rps > 30:
        parser.error("--rps cannot exceed 30")
    if args.retries > 20:
        parser.error("--retries cannot exceed 20")
    if args.pool_size > 256:
        parser.error("--pool-size cannot exceed 256")
    if not 0 <= args.jitter <= 1:
        parser.error("--jitter must be in [0, 1]")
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
    except Exception:
        LOG.exception("Unexpected fatal error")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
