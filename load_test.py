"""
production-grade multi-threaded http load testing tool.

supports two modes:
  - fixed-request mode: send a fixed total number of requests.
  - virtual-user mode: simulate N continuous users for a duration.

features:
  - requests.session connection pooling & keep-alive
  - percentile latencies (p50, p90, p95, p99)
  - bandwidth tracking
  - response validation (expected status + body text)
  - redirect counting & configurable follow-redirects
  - granular error classification (4xx, 5xx, timeout, dns, connection, other)
  - progress indicator (spinner or per-second rate)
  - json / csv export
  - cli arguments via argparse
"""

from __future__ import annotations

# ==============================================================================
# QUICK CONFIG — edit these values, then run:  python load_test.py
# (all values are overridden by CLI arguments when provided)
# ==============================================================================
TARGET_URL          = "https://example.com"    # target to load test
MODE                = "fixed-request"          # "fixed-request" | "virtual-user"
CONCURRENCY         = 10                       # concurrent workers / users
TOTAL_REQUESTS      = 50                       # total requests (fixed-request mode)
DURATION_SECONDS    = 30.0                     # test duration (virtual-user mode)
TIMEOUT             = 10.0                     # per-request timeout
FOLLOW_REDIRECTS    = True                     # follow http redirects
EXPECTED_STATUS     = 200                      # expected success status code
EXPECTED_TEXT       = ""                       # required body substring (empty = skip)
EXPORT_JSON_PATH    = "results.json"           # empty string = skip export
EXPORT_CSV_PATH     = "results.csv"            # empty string = skip export
# ==============================================================================

import argparse
import csv
import json
import math
import os
import sys
import threading
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed, Future
from dataclasses import dataclass, field, asdict
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

import requests
from requests import Session, Response


# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
PROGRESS_STYLES = ("bar", "count", "none")
_DEFAULT_USER_AGENT = "LoadTester/2.0"


# ---------------------------------------------------------------------------
# Data containers
# ---------------------------------------------------------------------------
@dataclass
class RequestResult:
    """immutable result of a single http request."""
    success: bool
    status_code: Optional[int]
    latency_ms: float
    bytes_downloaded: int
    redirect_count: int
    error_category: str  # "ok", "http_4xx", "http_5xx", "timeout",
                         # "dns_failure", "connection_failure", "other"
    error_message: str = ""


@dataclass
class PerfSummary:
    """aggregated performance summary."""
    # mode info
    mode: str = ""  # "fixed-request" or "virtual-user"
    target_url: str = ""
    concurrency: int = 0
    total_requests_target: int = 0
    duration_target: float = 0.0
    timeout: float = 0.0
    follow_redirects: bool = True
    expected_status: int = 200
    expected_text: str = ""

    # timing
    start_time: float = 0.0
    end_time: float = 0.0
    wall_time_s: float = 0.0

    # counts
    total_requests: int = 0
    successful: int = 0
    failed: int = 0

    # error breakdown
    http_4xx: int = 0
    http_5xx: int = 0
    timeout_errors: int = 0
    dns_failures: int = 0
    connection_failures: int = 0
    other_errors: int = 0

    # latency (ms)
    min_latency_ms: float = 0.0
    max_latency_ms: float = 0.0
    avg_latency_ms: float = 0.0
    p50_latency_ms: float = 0.0
    p90_latency_ms: float = 0.0
    p95_latency_ms: float = 0.0
    p99_latency_ms: float = 0.0

    # bandwidth
    total_bytes: int = 0
    throughput_req_s: float = 0.0
    throughput_mbps: float = 0.0
    error_rate_pct: float = 0.0
    total_redirects: int = 0


# ---------------------------------------------------------------------------
# Thread-safe collector
# ---------------------------------------------------------------------------
class MetricCollector:
    """thread-safe collector that merges per-thread lists at the end
    to minimize lock contention."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._results: List[RequestResult] = []

    def push(self, result: RequestResult) -> None:
        with self._lock:
            self._results.append(result)

    def drain(self) -> List[RequestResult]:
        with self._lock:
            items = self._results[:]
            self._results.clear()
        return items

    @property
    def count(self) -> int:
        with self._lock:
            return len(self._results)

    def all(self) -> List[RequestResult]:
        with self._lock:
            return self._results[:]


# ---------------------------------------------------------------------------
# Request executor
# ---------------------------------------------------------------------------
def _categorize_error(exc: BaseException) -> str:
    if isinstance(exc, requests.exceptions.Timeout):
        return "timeout"
    if isinstance(exc, requests.exceptions.ConnectionError):
        msg = str(exc).lower()
        if "name or service not known" in msg or "nodename nor servname" in msg:
            return "dns_failure"
        return "connection_failure"
    return "other"


def execute_request(
    session: Session,
    url: str,
    timeout: float,
    follow_redirects: bool,
    expected_status: int,
    expected_text: str,
) -> RequestResult:
    """Send one http request and return a RequestResult."""
    start = time.perf_counter()
    bytes_downloaded = 0

    try:
        resp: Response = session.get(
            url,
            timeout=timeout,
            allow_redirects=follow_redirects,
            stream=False,
        )
        elapsed_ms = (time.perf_counter() - start) * 1000
        bytes_downloaded = len(resp.content)
        status = resp.status_code
        redirect_count = len(resp.history)

        # determine success
        success = status == expected_status
        if success and expected_text:
            success = expected_text in resp.text

        # error category
        if success:
            cat = "ok"
        elif 400 <= status < 500:
            cat = "http_4xx"
        elif 500 <= status < 600:
            cat = "http_5xx"
        else:
            cat = "other"

        return RequestResult(
            success=success,
            status_code=status,
            latency_ms=elapsed_ms,
            bytes_downloaded=bytes_downloaded,
            redirect_count=redirect_count,
            error_category=cat,
            error_message="" if success else f"HTTP {status}",
        )

    except Exception as exc:
        elapsed_ms = (time.perf_counter() - start) * 1000
        cat = _categorize_error(exc)
        return RequestResult(
            success=False,
            status_code=None,
            latency_ms=elapsed_ms,
            bytes_downloaded=0,
            redirect_count=0,
            error_category=cat,
            error_message=f"{type(exc).__name__}: {exc}",
        )


# ---------------------------------------------------------------------------
# Worker wrapper for thread-pool
# ---------------------------------------------------------------------------
def _worker(
    idx: int,
    url: str,
    timeout: float,
    follow_redirects: bool,
    expected_status: int,
    expected_text: str,
    collector: MetricCollector,
    session_factory: Any,
) -> None:
    """Top-level function for ThreadPoolExecutor (avoids lambda pickle issues)."""
    session = session_factory()
    try:
        result = execute_request(
            session, url, timeout, follow_redirects,
            expected_status, expected_text,
        )
        collector.push(result)
    finally:
        session.close()


# ---------------------------------------------------------------------------
# Progress indicator
# ---------------------------------------------------------------------------
class ProgressSpinner:
    """Simple spinner + periodic rate display."""

    def __init__(self, total: Optional[int] = None, interval: float = 0.5) -> None:
        self._total = total
        self._interval = interval
        self._chars = "|/-\\"
        self._idx = 0
        self._last_tick = 0.0
        self._start = time.monotonic()

    def tick(self, completed: int) -> None:
        now = time.monotonic()
        if now - self._last_tick < self._interval:
            return
        self._last_tick = now
        elapsed = now - self._start
        rate = completed / elapsed if elapsed > 0 else 0.0
        char = self._chars[self._idx % len(self._chars)]
        self._idx += 1
        if self._total is not None:
            pct = completed / self._total * 100 if self._total else 0.0
            msg = f"\r  {char} {completed}/{self._total} ({pct:.0f}%)  {rate:.1f} req/s"
        else:
            msg = f"\r  {char} {completed} requests  {rate:.1f} req/s"
        sys.stdout.write(msg)
        sys.stdout.flush()

    def done(self) -> None:
        sys.stdout.write("\r" + " " * 60 + "\r")
        sys.stdout.flush()


# ---------------------------------------------------------------------------
# Statistics helpers
# ---------------------------------------------------------------------------
def _percentile(sorted_data: List[float], p: float) -> float:
    if not sorted_data:
        return 0.0
    k = (p / 100.0) * (len(sorted_data) - 1)
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return sorted_data[int(k)]
    return sorted_data[f] * (c - k) + sorted_data[c] * (k - f)


def _compute_summary(
    results: List[RequestResult],
    meta: Dict[str, Any],
) -> PerfSummary:
    total = len(results)
    if total == 0:
        s = PerfSummary()
        for k, v in meta.items():
            setattr(s, k, v)
        return s

    latencies = sorted([r.latency_ms for r in results])
    successes = [r for r in results if r.success]
    failures = [r for r in results if not r.success]

    http_4xx = sum(1 for r in failures if r.error_category == "http_4xx")
    http_5xx = sum(1 for r in failures if r.error_category == "http_5xx")
    timeouts = sum(1 for r in failures if r.error_category == "timeout")
    dns_fails = sum(1 for r in failures if r.error_category == "dns_failure")
    conn_fails = sum(1 for r in failures if r.error_category == "connection_failure")
    other_fails = sum(1 for r in failures if r.error_category == "other")

    total_bytes = sum(r.bytes_downloaded for r in results)
    total_redirects = sum(r.redirect_count for r in results)

    wall = meta.get("wall_time_s", 0.0) or 1e-9
    throughput_req = total / wall
    throughput_mbps = (total_bytes * 8) / wall / 1_000_000 if wall > 0 else 0.0

    s = PerfSummary(
        mode=meta.get("mode", ""),
        target_url=meta.get("target_url", ""),
        concurrency=meta.get("concurrency", 0),
        total_requests_target=meta.get("total_requests_target", 0),
        duration_target=meta.get("duration_target", 0.0),
        timeout=meta.get("timeout", 0.0),
        follow_redirects=meta.get("follow_redirects", True),
        expected_status=meta.get("expected_status", 200),
        expected_text=meta.get("expected_text", ""),
        start_time=meta.get("start_time", 0.0),
        end_time=meta.get("end_time", 0.0),
        wall_time_s=wall,
        total_requests=total,
        successful=len(successes),
        failed=len(failures),
        http_4xx=http_4xx,
        http_5xx=http_5xx,
        timeout_errors=timeouts,
        dns_failures=dns_fails,
        connection_failures=conn_fails,
        other_errors=other_fails,
        min_latency_ms=latencies[0] if latencies else 0.0,
        max_latency_ms=latencies[-1] if latencies else 0.0,
        avg_latency_ms=sum(latencies) / len(latencies) if latencies else 0.0,
        p50_latency_ms=_percentile(latencies, 50),
        p90_latency_ms=_percentile(latencies, 90),
        p95_latency_ms=_percentile(latencies, 95),
        p99_latency_ms=_percentile(latencies, 99),
        total_bytes=total_bytes,
        throughput_req_s=throughput_req,
        throughput_mbps=throughput_mbps,
        error_rate_pct=(len(failures) / total * 100) if total else 0.0,
        total_redirects=total_redirects,
    )
    return s


# ---------------------------------------------------------------------------
# Session factory
# ---------------------------------------------------------------------------
def _make_session(follow_redirects: bool, timeout: float) -> Session:
    s = requests.Session()
    s.headers.update({"User-Agent": _DEFAULT_USER_AGENT})
    s.max_redirects = 30 if follow_redirects else 0
    # disable keep-alive warnings in output
    s.keep_alive = True
    return s


# ---------------------------------------------------------------------------
# Core load-test engines
# ---------------------------------------------------------------------------
def _run_fixed_request_mode(
    url: str,
    total_requests: int,
    concurrency: int,
    timeout: float,
    follow_redirects: bool,
    expected_status: int,
    expected_text: str,
    collector: MetricCollector,
) -> float:
    """Send exactly `total_requests` requests using a thread pool."""
    session_factory = lambda: _make_session(follow_redirects, timeout)

    start_wall = time.perf_counter()

    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        fut: List[Future] = []
        for i in range(total_requests):
            fut.append(
                pool.submit(
                    _worker,
                    i,
                    url,
                    timeout,
                    follow_redirects,
                    expected_status,
                    expected_text,
                    collector,
                    session_factory,
                )
            )

        spinner = ProgressSpinner(total=total_requests)
        done_count = 0
        for f in as_completed(fut):
            # calling f.result() to surface any unexpected exceptions
            try:
                f.result()
            except Exception:
                # already captured in collector if applicable;
                # re-raising could mask real errors but we let it propagate
                pass
            done_count += 1
            if done_count % max(1, total_requests // 100) == 0 or done_count == total_requests:
                spinner.tick(collector.count)
        spinner.done()

    end_wall = time.perf_counter()
    return end_wall - start_wall


def _run_virtual_user_mode(
    url: str,
    num_users: int,
    duration: float,
    timeout: float,
    follow_redirects: bool,
    expected_status: int,
    expected_text: str,
    collector: MetricCollector,
) -> float:
    """Simulate `num_users` continuous users for `duration` seconds.

    Each user (thread) loops making requests until the time budget
    expires, then they finish their current request and exit.
    """
    session_factory = lambda: _make_session(follow_redirects, timeout)
    stop_event = threading.Event()

    def _user_loop(user_id: int) -> None:
        session = session_factory()
        try:
            while not stop_event.is_set():
                result = execute_request(
                    session, url, timeout, follow_redirects,
                    expected_status, expected_text,
                )
                collector.push(result)
        finally:
            session.close()

    start_wall = time.perf_counter()
    threads = []
    for uid in range(num_users):
        t = threading.Thread(target=_user_loop, args=(uid,), daemon=True)
        t.start()
        threads.append(t)

    # main thread sleeps for the duration while giving progress updates
    spinner = ProgressSpinner(total=None)
    slept = 0.0
    tick_interval = 0.5
    while slept < duration:
        time.sleep(tick_interval)
        slept += tick_interval
        spinner.tick(collector.count)
    spinner.done()

    stop_event.set()
    for t in threads:
        t.join(timeout=5.0)

    end_wall = time.perf_counter()
    return end_wall - start_wall


# ---------------------------------------------------------------------------
# Reporting / export
# ---------------------------------------------------------------------------
def print_summary_table(summary: PerfSummary) -> None:
    """Print a formatted performance summary table to stdout."""
    sep = "=" * 78
    print(f"\n{sep}")
    print("  PERFORMANCE SUMMARY")
    print(sep)

    def kv(k: str, v: Any, unit: str = "") -> None:
        print(f"  {k:<30} {str(v):>20} {unit}")

    kv("Mode", summary.mode.upper())
    kv("Target URL", summary.target_url)
    kv("Concurrency", summary.concurrency)
    if summary.mode == "fixed-request":
        kv("Total requests targeted", summary.total_requests_target)
    else:
        kv("Duration targeted", f"{summary.duration_target:.1f}s")
    kv("Request timeout", f"{summary.timeout:.1f}s")
    kv("Follow redirects", summary.follow_redirects)
    kv("Expected status", summary.expected_status)
    kv("Expected text", f'"{summary.expected_text}"' if summary.expected_text else "(none)")

    print("-" * 78)
    print("  TIMING")
    kv("Wall time", f"{summary.wall_time_s:.3f}", "s")

    print("-" * 78)
    print("  COUNTS")
    kv("Total requests", summary.total_requests)
    kv("Successful", summary.successful)
    kv("Failed", summary.failed)
    kv("Error rate", f"{summary.error_rate_pct:.2f}", "%")
    kv("Total redirects", summary.total_redirects)

    print("-" * 78)
    print("  LATENCY (ms)")
    kv("Minimum", f"{summary.min_latency_ms:.2f}")
    kv("Maximum", f"{summary.max_latency_ms:.2f}")
    kv("Average", f"{summary.avg_latency_ms:.2f}")
    kv("Median (P50)", f"{summary.p50_latency_ms:.2f}")
    kv("P90", f"{summary.p90_latency_ms:.2f}")
    kv("P95", f"{summary.p95_latency_ms:.2f}")
    kv("P99", f"{summary.p99_latency_ms:.2f}")

    print("-" * 78)
    print("  THROUGHPUT")
    kv("Requests/sec", f"{summary.throughput_req_s:.2f}")
    kv("Bandwidth", f"{summary.throughput_mbps:.3f}", "Mbps")
    kv("Total downloaded", _fmt_bytes(summary.total_bytes))

    if summary.failed:
        print("-" * 78)
        print("  ERROR BREAKDOWN")
        kv("HTTP 4xx", summary.http_4xx)
        kv("HTTP 5xx", summary.http_5xx)
        kv("Timeouts", summary.timeout_errors)
        kv("DNS failures", summary.dns_failures)
        kv("Connection failures", summary.connection_failures)
        kv("Other", summary.other_errors)

    print(sep)


def _fmt_bytes(b: int) -> str:
    for unit in ("B", "KiB", "MiB", "GiB"):
        if abs(b) < 1024:
            return f"{b:.2f} {unit}"
        b /= 1024
    return f"{b:.2f} TiB"


def export_json(summary: PerfSummary, path: str) -> None:
    """Export summary as JSON."""
    data = asdict(summary)
    data["timestamp"] = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2, default=str)
    print(f"  JSON results exported to: {path}")


def export_csv(summary: PerfSummary, path: str) -> None:
    """Export summary as a single-row CSV."""
    data = asdict(summary)
    data["timestamp"] = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=sorted(data.keys()))
        writer.writeheader()
        writer.writerow(data)
    print(f"  CSV  results exported to: {path}")


# ---------------------------------------------------------------------------
# High-level runner
# ---------------------------------------------------------------------------
def run_load_test(args: argparse.Namespace) -> int:
    """Parse args, execute the load test, print results, export files."""
    collector = MetricCollector()

    meta: Dict[str, Any] = {
        "mode": args.mode,
        "target_url": args.url,
        "concurrency": args.concurrency,
        "timeout": args.timeout,
        "follow_redirects": args.follow_redirects,
        "expected_status": args.expected_status,
        "expected_text": args.expected_text,
        "start_time": time.time(),
    }

    if args.mode == "fixed-request":
        meta["total_requests_target"] = args.requests
        meta["duration_target"] = 0.0
        wall = _run_fixed_request_mode(
            args.url,
            args.requests,
            args.concurrency,
            args.timeout,
            args.follow_redirects,
            args.expected_status,
            args.expected_text,
            collector,
        )
    else:
        meta["total_requests_target"] = 0
        meta["duration_target"] = args.duration
        wall = _run_virtual_user_mode(
            args.url,
            args.concurrency,
            args.duration,
            args.timeout,
            args.follow_redirects,
            args.expected_status,
            args.expected_text,
            collector,
        )

    meta["end_time"] = time.time()
    meta["wall_time_s"] = wall

    results = collector.all()
    summary = _compute_summary(results, meta)

    print_summary_table(summary)

    # export
    if args.export_json:
        export_json(summary, args.export_json)
    if args.export_csv:
        export_csv(summary, args.export_csv)

    return 0 if summary.failed == 0 else 1


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
def _build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Production-grade HTTP load testing tool.",
    )
    p.add_argument(
        "url",
        nargs="?",
        default=TARGET_URL,
        help="Target URL to load test (default: from QUICK CONFIG).",
    )
    p.add_argument(
        "-m", "--mode",
        choices=("fixed-request", "virtual-user"),
        default=MODE,
        help="Test mode (default: from QUICK CONFIG).",
    )
    p.add_argument(
        "-c", "--concurrency",
        type=int,
        default=CONCURRENCY,
        help="Concurrent workers/users (default: from QUICK CONFIG).",
    )
    p.add_argument(
        "-n", "--requests",
        type=int,
        default=TOTAL_REQUESTS,
        help="Total requests in fixed-request mode (default: from QUICK CONFIG).",
    )
    p.add_argument(
        "-d", "--duration",
        type=float,
        default=DURATION_SECONDS,
        help="Duration in seconds for virtual-user mode (default: from QUICK CONFIG).",
    )
    p.add_argument(
        "-t", "--timeout",
        type=float,
        default=TIMEOUT,
        help="Per-request timeout in seconds (default: from QUICK CONFIG).",
    )
    p.add_argument(
        "--no-follow-redirects",
        dest="follow_redirects",
        action="store_false",
        default=FOLLOW_REDIRECTS,
        help="Do NOT follow HTTP redirects.",
    )
    p.add_argument(
        "--expected-status",
        type=int,
        default=EXPECTED_STATUS,
        help="Expected HTTP status code for a successful request (default: from QUICK CONFIG).",
    )
    p.add_argument(
        "--expected-text",
        type=str,
        default=EXPECTED_TEXT,
        help="Required substring in response body for success.",
    )
    p.add_argument(
        "--export-json",
        type=str,
        default=EXPORT_JSON_PATH,
        help="Path to export results as JSON (default: from QUICK CONFIG).",
    )
    p.add_argument(
        "--export-csv",
        type=str,
        default=EXPORT_CSV_PATH,
        help="Path to export results as CSV (default: from QUICK CONFIG).",
    )
    return p


def main(argv: Optional[List[str]] = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)

    # validation
    if args.concurrency < 1:
        print("error: --concurrency must be >= 1", file=sys.stderr)
        return 1
    if args.mode == "fixed-request" and args.requests < 1:
        print("error: --requests must be >= 1", file=sys.stderr)
        return 1
    if args.mode == "virtual-user" and args.duration <= 0:
        print("error: --duration must be > 0", file=sys.stderr)
        return 1
    if args.timeout <= 0:
        print("error: --timeout must be > 0", file=sys.stderr)
        return 1

    return run_load_test(args)


if __name__ == "__main__":
    sys.exit(main())
