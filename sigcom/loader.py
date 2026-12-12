"""Batches transformed records into target-system writes and captures the target's raw results.

No success/error *reports* are built here. Every response the target returns is written to
``<object>[_deferred]_results.jsonl`` (one JSON object per row, appended after every batch so memory
stays flat for millions of rows) - the target side of the audit trail - and the reports in
:mod:`sigcom.reports` are generated from it (success = read-back from the target,
errors = the target's own ``errors`` array).
"""
from __future__ import annotations

import json
import logging
import os
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Callable, Optional

from .connectors import TargetConnector
from .errors import ConnectorError
from .xref import XrefStore

log = logging.getLogger(__name__)


class LoadAborted(Exception):
    """The load was stopped on purpose: too many consecutive failed batches (usually a systemic
    problem - wrong object/field name, missing permission), the error threshold, or a cancel."""


class LoadCancelled(LoadAborted):
    """The user asked the run to stop."""


class BatchLoader:
    BISECT_BUDGET = 40      # extra API calls one batch may spend isolating bad rows

    def __init__(self, client: TargetConnector, xref: XrefStore, *, object_name: str, target_object: str,
                 operation: str, id_param: Optional[str], run_id: str, batch_size: int,
                 max_batch_bytes: int, max_consecutive_failed_batches: int,
                 results_path: Path, record_xref: bool = True,
                 max_error_percent: float = 0.0, max_errors: int = 0, error_check_min_rows: int = 100,
                 retry_attempts: int = 0, retry_wait: float = 2.0,
                 progress: Optional[Callable[[dict], None]] = None,
                 cancelled: Optional[Callable[[], bool]] = None,
                 workers: int = 1, limiter=None):
        self.client = client
        self.xref = xref
        self.object_name = object_name
        self.target_object = target_object
        self.operation = operation
        self.id_param = id_param
        self.run_id = run_id
        self.batch_size = batch_size
        self.max_batch_bytes = max_batch_bytes
        self.max_failed = max_consecutive_failed_batches
        self.max_error_percent = max_error_percent
        self.max_errors = max_errors
        self.error_check_min_rows = error_check_min_rows
        self.retry_attempts = retry_attempts
        self.retry_wait = retry_wait
        self.progress = progress
        self.cancelled = cancelled
        self.workers = max(1, int(workers))
        self.limiter = limiter
        self._pool: Optional[ThreadPoolExecutor] = None
        self._pending: deque = deque()      # (batch_no, batch, future), oldest first
        # results_path may be the legacy ``.json`` name; rows are spooled to the ``.jsonl`` beside it
        self.results_path = Path(results_path).with_suffix(".jsonl")
        self.record_xref = record_xref
        self._batch: list[tuple[int, str, dict]] = []
        self._batch_bytes = 0
        self._consecutive_failed = 0
        self._closed = False
        self._batch_ok = 0
        self._fh = None
        self._started = time.time()
        self.batches_sent = 0
        self.succeeded = 0
        self.failed = 0

    # ------------------------------------------------------------------ queueing
    def add(self, row_no: int, source_id: str, record: dict) -> None:
        size = len(json.dumps(record, default=str))
        if self._batch and self._batch_bytes + size > self.max_batch_bytes:
            self.flush()  # stay well under the target's request-size limit
        self._batch.append((row_no, source_id, record))
        self._batch_bytes += size
        if len(self._batch) >= self.batch_size:
            self.flush()

    # ------------------------------------------------------------------ sending
    def _fail(self, items: list, exc: ConnectorError) -> list[dict]:
        return [{"responseStatus": "FAILURE",
                 "errors": exc.errors or [{"type": "API_ERROR", "message": str(exc)}]} for _ in items]

    def _send(self, items: list[tuple[int, str, dict]], budget: list[int]) -> list[dict]:
        """Write one batch. A whole-request failure is retried (idempotent operations only, because a
        retried create could duplicate records) and, when the target rejected the request, split in
        half so one bad row cannot take its neighbours down with it."""
        records = [r for _, _, r in items]
        idempotent = self.operation != "create"
        attempt = 0
        while True:
            try:
                if self.limiter:
                    self.limiter.acquire()
                return self.client.write_records(self.target_object, records, self.operation, self.id_param)
            except ConnectorError as exc:
                status = getattr(exc, "status", None)
                rejected = status is not None and 400 <= status < 500 and status != 429
                if idempotent and not rejected and attempt < self.retry_attempts:
                    attempt += 1     # transient (5xx / network): the same request, after a pause
                    wait = self.retry_wait * (2 ** (attempt - 1))
                    log.warning("[%s] batch failed (%s) - retry %d/%d in %.0fs", self.object_name, exc,
                                attempt, self.retry_attempts, wait)
                    time.sleep(wait)
                    continue
                if len(items) > 1 and (idempotent or rejected) and budget[0] > 0:
                    budget[0] -= 1
                    mid = len(items) // 2
                    log.warning("[%s] batch of %d failed (%s) - splitting to isolate the bad rows",
                                self.object_name, len(items), exc)
                    return self._send(items[:mid], budget) + self._send(items[mid:], budget)
                log.error("[%s] batch failed: %s", self.object_name, exc)
                return self._fail(items, exc)

    def flush(self) -> None:
        if not self._batch:
            return
        if self.cancelled and self.cancelled():
            raise LoadCancelled(f"[{self.object_name}] cancelled by user")
        batch, self._batch, self._batch_bytes = self._batch, [], 0
        self.batches_sent += 1
        if self.workers <= 1:
            self._record(self.batches_sent, batch, self._send(batch, [self.BISECT_BUDGET]))
            self._check()
            return
        if self._pool is None:
            self._pool = ThreadPoolExecutor(self.workers, thread_name_prefix=f"load-{self.object_name}")
        self._pending.append((self.batches_sent, batch,
                              self._pool.submit(self._send, batch, [self.BISECT_BUDGET])))
        while self._pending and (len(self._pending) >= self.workers * 2 or self._pending[0][2].done()):
            self._reap()

    def _reap(self) -> None:
        """Record the oldest in-flight batch (waiting for it if needed) and apply the stop rules."""
        no, batch, fut = self._pending.popleft()
        self._record(no, batch, fut.result())
        try:
            self._check()
        except LoadAborted:
            self.close()      # let batches already in flight finish and be recorded, then stop
            raise

    def drain(self) -> None:
        """Wait for every in-flight batch; raises LoadAborted like a sequential load would."""
        while self._pending:
            self._reap()

    def _record(self, no: int, batch: list, results: list[dict]) -> None:
        pairs: list[tuple[str, str]] = []
        batch_ok = 0
        lines: list[str] = []
        for (row_no, source_id, record), result in zip(batch, results):
            status = result.get("responseStatus")
            target_id = (result.get("data") or {}).get("id")
            # Keep the target's response verbatim; the reports derive everything from this.
            lines.append(json.dumps({
                "_row": row_no, "_source_id": source_id, "responseStatus": status,
                "data": result.get("data") or {}, "errors": result.get("errors") or [],
            }, default=str))
            if status in ("SUCCESS", "WARNING"):  # WARNING = upsert no-op, record unchanged
                batch_ok += 1
                if target_id:
                    pairs.append((source_id, target_id))
            else:
                errors = result.get("errors") or []
                log.warning("[%s] row %s (%s) rejected by target: %s", self.object_name, row_no,
                            source_id, "; ".join(e.get("message", "") for e in errors) or status)
        self._spool(lines)
        self.succeeded += batch_ok
        self.failed += len(batch) - batch_ok
        if self.record_xref and pairs:
            self.xref.put_many(self.object_name, pairs, self.run_id)

        sent = self.succeeded + self.failed
        elapsed = max(time.time() - self._started, 0.001)
        rate = sent / elapsed
        log.info("[%s] batch %d: %d ok, %d failed (running total %d ok / %d failed, %.0f rows/s)",
                 self.object_name, no, batch_ok, len(batch) - batch_ok,
                 self.succeeded, self.failed, rate)
        if self.progress:
            self.progress({"object": self.object_name, "batches": self.batches_sent, "sent": sent,
                           "ok": self.succeeded, "failed": self.failed, "rows_per_sec": round(rate, 1),
                           "elapsed_sec": round(elapsed, 1)})
        self._batch_ok = batch_ok

    def _check(self) -> None:
        sent = self.succeeded + self.failed
        batch_ok = self._batch_ok
        self._consecutive_failed = self._consecutive_failed + 1 if batch_ok == 0 else 0
        if self.max_failed and self._consecutive_failed >= self.max_failed:
            raise LoadAborted(f"[{self.object_name}] {self._consecutive_failed} consecutive batches "
                              f"failed completely - stopping. See {self.results_path}")
        if self.max_errors and self.failed >= self.max_errors:
            raise LoadAborted(f"[{self.object_name}] {self.failed} rows failed (limit {self.max_errors}) "
                              f"- stopping. See {self.results_path}")
        if (self.max_error_percent and sent >= self.error_check_min_rows
                and self.failed * 100.0 / sent > self.max_error_percent):
            raise LoadAborted(f"[{self.object_name}] {self.failed * 100.0 / sent:.1f}% of rows failed "
                              f"(limit {self.max_error_percent:g}%) - stopping. See {self.results_path}")

    # ------------------------------------------------------------------ persistence
    def _spool(self, lines: list[str]) -> None:
        if self._fh is None:
            self.results_path.parent.mkdir(parents=True, exist_ok=True)
            self._fh = self.results_path.open("a", encoding="utf-8", newline="\n")
        self._fh.write("\n".join(lines) + "\n")
        self._fh.flush()
        os.fsync(self._fh.fileno())   # a killed run keeps every finished batch (the basis of --resume)

    def close(self) -> None:
        """Finish the raw-response file so reports can be rebuilt without re-loading."""
        if self._closed:
            return
        self._closed = True
        while self._pending:     # batches already sent still count: record them, ignore the stop rules
            no, batch, fut = self._pending.popleft()
            if fut.cancel():     # never started (we are stopping): not sent, so not recorded - --resume redoes it
                continue
            try:
                self._record(no, batch, fut.result())
            except Exception as exc:
                log.error("[%s] could not record an in-flight batch: %s", self.object_name, exc)
        if self._pool:
            self._pool.shutdown(wait=True)
            self._pool = None
        if self._fh:
            self._fh.close()
            self._fh = None
