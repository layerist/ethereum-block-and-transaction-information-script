#!/usr/bin/env python3
"""
Etherscan Wallet Analyzer v4

Features:
- Etherscan API V2 with configurable chain ID
- globally paced requests with adaptive cooldown after rate limits
- deterministic, ordered pagination
- retry handling with Retry-After support and jittered exponential backoff
- thread-local HTTP sessions for safe parallel requests
- correct value and fee accounting for successful and failed transactions
- resumable, duplicate-safe CSV export
- API key from --api-key or ETHERSCAN_API_KEY
- graceful Ctrl+C shutdown

Python: 3.10+
Dependencies: requests
"""

from __future__ import annotations

import argparse
import csv
import logging
import math
import os
import random
import re
import signal
import sys
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_DOWN, getcontext
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

import requests
from requests.adapters import HTTPAdapter

getcontext().prec = 50

LOG = logging.getLogger("etherscan_wallet_analyzer")
ADDRESS_RE = re.compile(r"^0x[a-fA-F0-9]{40}$")
TX_HASH_RE = re.compile(r"^0x[a-fA-F0-9]{64}$")
WEI_PER_ETH = Decimal("1000000000000000000")
GWEI_PER_ETH = Decimal("1000000000")

CSV_FIELDS = (
    "hash",
    "blockNumber",
    "timeStamp",
    "from",
    "to",
    "value_eth",
    "gas",
    "gasPrice",
    "gasUsed",
    "fee_eth",
    "txreceipt_status",
    "isError",
    "confirmations",
)


class AppError(RuntimeError):
    """Base application error."""


class APIError(AppError):
    """Etherscan returned an API-level error."""


class RateLimitError(APIError):
    """Etherscan rate limit was reached."""


class ValidationError(AppError):
    """Invalid user input or configuration."""


@dataclass(frozen=True, slots=True)
class Settings:
    base_url: str = "https://api.etherscan.io/v2/api"
    chain_id: str = "1"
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
        if not self.base_url.startswith("https://"):
            raise ValidationError("base_url must use HTTPS")
        if not self.chain_id.isdigit() or int(self.chain_id) <= 0:
            raise ValidationError("chain_id must be a positive integer")
        if self.connect_timeout <= 0 or self.read_timeout <= 0:
            raise ValidationError("timeouts must be positive")
        if self.max_retries < 1:
            raise ValidationError("max_retries must be at least 1")
        if not 0 < self.requests_per_second <= 30:
            raise ValidationError("requests_per_second must be in (0, 30]")
        if not 1 <= self.page_size <= 1000:
            raise ValidationError("page_size must be in [1, 1000]")
        if not 1 <= self.workers <= 32:
            raise ValidationError("workers must be in [1, 32]")


@dataclass(frozen=True, slots=True)
class TxStats:
    total_received: Decimal = Decimal(0)
    total_sent: Decimal = Decimal(0)
    total_fees: Decimal = Decimal(0)
    successful: int = 0
    failed: int = 0


class StopController:
    def __init__(self) -> None:
        self.event = threading.Event()

    def request_stop(self, *_: object) -> None:
        if not self.event.is_set():
            LOG.warning("Interrupt received; stopping after active requests...")
            self.event.set()
        else:
            raise KeyboardInterrupt

    def raise_if_set(self) -> None:
        if self.event.is_set():
            raise KeyboardInterrupt


class Pacer:
    """Thread-safe minimum-interval request pacer.

    Unlike a bursty token bucket, this does not send an initial burst, which is
    safer for APIs enforcing a strict calls-per-second window.
    """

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
                    interval = self._base_interval + self._extra_delay
                    self._next_allowed = now + interval
                    return
            stop.event.wait(min(wait_for, 0.25))

    def penalize(self) -> None:
        with self._lock:
            self._extra_delay = min(
                max(self._extra_delay * 1.75, 0.25),
                5.0,
            )

    def reward(self) -> None:
        with self._lock:
            self._extra_delay *= 0.85
            if self._extra_delay < 0.01:
                self._extra_delay = 0.0


class EtherscanClient:
    def __init__(
        self,
        api_key: str,
        settings: Settings,
        stop: StopController,
    ) -> None:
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
            {
                "User-Agent": "Etherscan-Wallet-Analyzer/4.0",
                "Accept": "application/json",
            }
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

    def _sleep_backoff(self, attempt: int, retry_after: float | None = None) -> None:
        if retry_after is None:
            base = min(
                self.settings.backoff_base * (2**attempt),
                self.settings.backoff_max,
            )
            factor = random.uniform(1.0 - self.settings.jitter, 1.0 + self.settings.jitter)
            delay = base * factor
        else:
            delay = min(max(retry_after, 0.0), self.settings.backoff_max)

        LOG.debug("Retrying in %.2f seconds", delay)
        if self.stop.event.wait(delay):
            raise KeyboardInterrupt

    @staticmethod
    def _retry_after(response: requests.Response) -> float | None:
        raw = response.headers.get("Retry-After")
        if not raw:
            return None
        try:
            return float(raw)
        except ValueError:
            return None

    @staticmethod
    def _is_no_transactions(result: Any, message: str) -> bool:
        text = f"{message} {result}".lower()
        return "no transactions found" in text or result == []

    @staticmethod
    def _is_rate_limit(result: Any, message: str) -> bool:
        text = f"{message} {result}".lower()
        return "rate limit" in text or "max calls per sec" in text

    def request(self, params: Mapping[str, Any]) -> dict[str, Any]:
        query = {
            **params,
            "chainid": self.settings.chain_id,
            "apikey": self.api_key,
        }
        last_error: BaseException | None = None

        for attempt in range(self.settings.max_retries):
            self.stop.raise_if_set()
            response: requests.Response | None = None
            try:
                self.pacer.acquire(self.stop)
                response = self._session().get(
                    self.settings.base_url,
                    params=query,
                    timeout=(
                        self.settings.connect_timeout,
                        self.settings.read_timeout,
                    ),
                )

                if response.status_code == 429:
                    raise RateLimitError("HTTP 429 Too Many Requests")
                if 500 <= response.status_code <= 599:
                    raise APIError(f"Etherscan HTTP {response.status_code}")
                response.raise_for_status()

                try:
                    data = response.json()
                except ValueError as exc:
                    preview = response.text[:200].replace("\n", " ")
                    raise APIError(f"Invalid JSON response: {preview!r}") from exc

                if not isinstance(data, dict):
                    raise APIError("Etherscan response is not a JSON object")

                status = str(data.get("status", ""))
                message = str(data.get("message", ""))
                result = data.get("result")

                if status == "0":
                    if self._is_no_transactions(result, message):
                        self.pacer.reward()
                        return {**data, "result": []}
                    if self._is_rate_limit(result, message):
                        raise RateLimitError(str(result or message))
                    raise APIError(f"Etherscan API error: {result or message or 'unknown error'}")

                self.pacer.reward()
                return data

            except KeyboardInterrupt:
                raise
            except RateLimitError as exc:
                last_error = exc
                self.pacer.penalize()
                retry_after = self._retry_after(response) if response is not None else None
                LOG.warning(
                    "Rate limited (attempt %d/%d): %s",
                    attempt + 1,
                    self.settings.max_retries,
                    exc,
                )
                if attempt + 1 < self.settings.max_retries:
                    self._sleep_backoff(attempt, retry_after)
            except (requests.RequestException, APIError) as exc:
                last_error = exc
                LOG.warning(
                    "Request failed (attempt %d/%d): %s",
                    attempt + 1,
                    self.settings.max_retries,
                    exc,
                )
                if attempt + 1 < self.settings.max_retries:
                    self._sleep_backoff(attempt)

        raise APIError(f"Request failed after {self.settings.max_retries} attempts: {last_error}")

    def get_balance(self, address: str) -> Decimal:
        data = self.request(
            {
                "module": "account",
                "action": "balance",
                "address": address,
                "tag": "latest",
            }
        )
        return wei_to_eth(data.get("result"))

    def get_eth_price(self) -> Decimal:
        data = self.request({"module": "stats", "action": "ethprice"})
        result = data.get("result")
        if not isinstance(result, dict):
            raise APIError("Unexpected ETH price response")
        return safe_decimal(result.get("ethusd"))

    def fetch_transaction_page(
        self,
        address: str,
        page: int,
        offset: int,
    ) -> list[dict[str, Any]]:
        data = self.request(
            {
                "module": "account",
                "action": "txlist",
                "address": address,
                "startblock": 0,
                "endblock": 99_999_999,
                "page": page,
                "offset": offset,
                "sort": "desc",
            }
        )
        result = data.get("result", [])
        if not isinstance(result, list):
            raise APIError(f"Unexpected transaction list for page {page}")
        return [tx for tx in result if isinstance(tx, dict)]

    def get_transactions(self, address: str, limit: int) -> list[dict[str, Any]]:
        if limit <= 0:
            return []

        page_size = min(self.settings.page_size, limit)
        page_count = math.ceil(limit / page_size)
        pages: dict[int, list[dict[str, Any]]] = {}

        # Parallel requests are useful for larger exports, while collecting by
        # page number preserves Etherscan's descending transaction order.
        from concurrent.futures import ThreadPoolExecutor, as_completed

        workers = min(self.settings.workers, page_count)
        with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="etherscan") as executor:
            future_to_page = {
                executor.submit(self.fetch_transaction_page, address, page, page_size): page
                for page in range(1, page_count + 1)
            }
            try:
                for future in as_completed(future_to_page):
                    self.stop.raise_if_set()
                    page = future_to_page[future]
                    pages[page] = future.result()
                    LOG.debug("Fetched page %d: %d transactions", page, len(pages[page]))
            except BaseException:
                for future in future_to_page:
                    future.cancel()
                raise

        ordered: list[dict[str, Any]] = []
        seen: set[str] = set()
        for page in range(1, page_count + 1):
            batch = pages.get(page, [])
            if not batch:
                break
            for tx in batch:
                tx_hash = str(tx.get("hash", "")).lower()
                if not TX_HASH_RE.fullmatch(tx_hash) or tx_hash in seen:
                    continue
                seen.add(tx_hash)
                ordered.append(tx)
                if len(ordered) >= limit:
                    return ordered
            if len(batch) < page_size:
                break
        return ordered


def safe_decimal(value: Any) -> Decimal:
    try:
        return Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        return Decimal(0)


def wei_to_eth(value: Any) -> Decimal:
    return safe_decimal(value) / WEI_PER_ETH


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
    # Modern txlist responses normally include both fields. Treat an explicit
    # failure in either one as failed; absent receipt status remains compatible
    # with old transactions.
    return str(tx.get("isError", "0")) != "1" and str(tx.get("txreceipt_status", "1")) != "0"


def transaction_fee_eth(tx: Mapping[str, Any]) -> Decimal:
    return wei_to_eth(safe_decimal(tx.get("gasUsed")) * safe_decimal(tx.get("gasPrice")))


def calculate_stats(txs: Sequence[Mapping[str, Any]], address: str) -> TxStats:
    address = address.lower()
    received = Decimal(0)
    sent = Decimal(0)
    fees = Decimal(0)
    successful = 0
    failed = 0

    for tx in txs:
        succeeded = transaction_succeeded(tx)
        if succeeded:
            successful += 1
        else:
            failed += 1

        tx_from = str(tx.get("from", "")).lower()
        tx_to = str(tx.get("to", "")).lower()
        value = wei_to_eth(tx.get("value"))

        # Failed transactions do not transfer value, but still consume gas.
        if succeeded and tx_to == address:
            received += value
        if tx_from == address:
            if succeeded:
                sent += value
            fees += transaction_fee_eth(tx)

    return TxStats(received, sent, fees, successful, failed)


def load_existing_hashes(path: Path) -> set[str]:
    if not path.exists():
        return set()
    hashes: set[str] = set()
    try:
        with path.open("r", encoding="utf-8-sig", newline="") as handle:
            for row in csv.DictReader(handle):
                tx_hash = str(row.get("hash", "")).lower()
                if TX_HASH_RE.fullmatch(tx_hash):
                    hashes.add(tx_hash)
    except (OSError, csv.Error) as exc:
        raise AppError(f"Cannot read existing CSV {path}: {exc}") from exc
    return hashes


def tx_to_csv_row(tx: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "hash": tx.get("hash", ""),
        "blockNumber": tx.get("blockNumber", ""),
        "timeStamp": iso_utc(tx.get("timeStamp")),
        "from": tx.get("from", ""),
        "to": tx.get("to", ""),
        "value_eth": format_decimal(wei_to_eth(tx.get("value")), 18),
        "gas": tx.get("gas", ""),
        "gasPrice": tx.get("gasPrice", ""),
        "gasUsed": tx.get("gasUsed", ""),
        "fee_eth": format_decimal(transaction_fee_eth(tx), 18),
        "txreceipt_status": tx.get("txreceipt_status", ""),
        "isError": tx.get("isError", ""),
        "confirmations": tx.get("confirmations", ""),
    }


def append_csv(path: Path, rows: Iterable[Mapping[str, Any]]) -> int:
    path = path.expanduser().resolve()
    path.parent.mkdir(parents=True, exist_ok=True)
    existing = load_existing_hashes(path)
    needs_header = not path.exists() or path.stat().st_size == 0
    written = 0

    try:
        with path.open("a", encoding="utf-8", newline="", buffering=1024 * 1024) as handle:
            writer = csv.DictWriter(handle, fieldnames=CSV_FIELDS, extrasaction="ignore")
            if needs_header:
                writer.writeheader()
            for tx in rows:
                tx_hash = str(tx.get("hash", "")).lower()
                if not TX_HASH_RE.fullmatch(tx_hash) or tx_hash in existing:
                    continue
                writer.writerow(tx_to_csv_row(tx))
                existing.add(tx_hash)
                written += 1
            handle.flush()
            os.fsync(handle.fileno())
    except OSError as exc:
        raise AppError(f"Cannot write CSV {path}: {exc}") from exc
    return written


def print_summary(
    *,
    balance: Decimal,
    price: Decimal,
    txs: Sequence[Mapping[str, Any]],
    stats: TxStats,
    elapsed: float,
    chain_id: str,
) -> None:
    usd_value = balance * price
    LOG.info("-" * 64)
    LOG.info("Chain ID          : %s", chain_id)
    LOG.info("Balance           : %s ETH (~$%.2f)", format_decimal(balance), usd_value)
    LOG.info("ETH price         : $%s", format_decimal(price, 2) if price else "unavailable")
    LOG.info("Transactions      : %d", len(txs))
    LOG.info("Successful TXs    : %d", stats.successful)
    LOG.info("Failed TXs        : %d", stats.failed)
    LOG.info("Total received    : %s ETH", format_decimal(stats.total_received))
    LOG.info("Total sent        : %s ETH", format_decimal(stats.total_sent))
    LOG.info("Total network fees: %s ETH", format_decimal(stats.total_fees))
    LOG.info("Execution time    : %.2fs", elapsed)
    LOG.info("-" * 64)


def run(args: argparse.Namespace, stop: StopController) -> None:
    address = validate_address(args.address)
    api_key = (args.api_key or os.getenv("ETHERSCAN_API_KEY", "")).strip()
    if not api_key:
        raise ValidationError("Provide --api-key or set ETHERSCAN_API_KEY")

    settings = Settings(
        base_url=args.base_url,
        chain_id=str(args.chain_id),
        connect_timeout=args.connect_timeout,
        read_timeout=args.read_timeout,
        max_retries=args.retries,
        requests_per_second=args.rps,
        page_size=args.page_size,
        workers=args.workers,
    )

    started = time.perf_counter()
    with EtherscanClient(api_key, settings, stop) as client:
        # Balance and price are independent; fetching them serially keeps the
        # simple path predictable and costs less than one second at Free rate.
        balance = client.get_balance(address)
        try:
            price = client.get_eth_price()
        except (APIError, requests.RequestException) as exc:
            LOG.warning("ETH/USD price is unavailable: %s", exc)
            price = Decimal(0)
        txs = client.get_transactions(address, args.count)

    stats = calculate_stats(txs, address)
    print_summary(
        balance=balance,
        price=price,
        txs=txs,
        stats=stats,
        elapsed=time.perf_counter() - started,
        chain_id=settings.chain_id,
    )

    if args.csv:
        path = Path(args.csv)
        written = append_csv(path, txs)
        LOG.info("CSV updated: +%d new rows -> %s", written, path.expanduser().resolve())


def positive_int(value: str) -> int:
    try:
        number = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("must be an integer") from exc
    if number <= 0:
        raise argparse.ArgumentTypeError("must be greater than zero")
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
    parser.add_argument(
        "--api-key",
        help="Etherscan API key (prefer ETHERSCAN_API_KEY environment variable)",
    )
    parser.add_argument("--chain-id", type=positive_int, default=1, help="EVM chain ID")
    parser.add_argument("--count", type=positive_int, default=100, help="latest normal transactions")
    parser.add_argument("--csv", metavar="PATH", help="append new transactions to CSV")
    parser.add_argument("--workers", type=positive_int, default=3, help="parallel page requests")
    parser.add_argument("--page-size", type=positive_int, default=1000, help="records per request (max 1000)")
    parser.add_argument("--rps", type=positive_float, default=2.8, help="global requests per second")
    parser.add_argument("--retries", type=positive_int, default=7, help="attempts per request")
    parser.add_argument("--connect-timeout", type=positive_float, default=5.0)
    parser.add_argument("--read-timeout", type=positive_float, default=25.0)
    parser.add_argument("--base-url", default="https://api.etherscan.io/v2/api", help=argparse.SUPPRESS)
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
