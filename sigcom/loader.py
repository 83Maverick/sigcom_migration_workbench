"""Batches transformed records into target-system writes and captures the target's raw results.

No success/error *reports* are built here. Every response the target returns is written to
``<object>[_deferred]_results.json`` - the target side of the audit trail - and the reports in
:mod:`sigcom.reports` are generated from it (success = read-back from the target,
errors = the target's own ``errors`` array).
"""
from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Optional

from .connectors import TargetConnector
from .errors import ConnectorError
from .xref import XrefStore

log = logging.getLogger(__name__)


class LoadAborted(Exception):
    """Too many consecutive batches failed completely - usually a systemic problem
    (wrong object/field name, missing permission, picklist mismatch on every row)."""


class BatchLoader:
    def __init__(self, client: TargetConnector, xref: XrefStore, *, object_name: str, target_object: str,
                 operation: str, id_param: Optional[str], run_id: str, batch_size: int,
                 max_batch_bytes: int, max_consecutive_failed_batches: int,
                 results_path: Path, record_xref: bool = True):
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
        self.results_path = Path(results_path)
        self.record_xref = record_xref
        self._batch: list[tuple[int, str, dict]] = []
        self._batch_bytes = 0
        self._consecutive_failed = 0
        self._closed = False
        self.batches_sent = 0
        self.succeeded = 0
        self.failed = 0
        # Raw target responses, paired with the source row that produced them.
        self.results: list[dict] = []

    def add(self, row_no: int, source_id: str, record: dict) -> None:
        size = len(json.dumps(record, default=str))
        if self._batch and self._batch_bytes + size > self.max_batch_bytes:
            self.flush()  # stay well under the target's request-size limit
        self._batch.append((row_no, source_id, record))
        self._batch_bytes += size
        if len(self._batch) >= self.batch_size:
            self.flush()

    def flush(self) -> None:
        if not self._batch:
            return
        batch, self._batch, self._batch_bytes = self._batch, [], 0
        self.batches_sent += 1
        try:
            results = self.client.write_records(self.target_object, [r for _, _, r in batch],
                                                self.operation, self.id_param)
        except ConnectorError as exc:
            log.error("[%s] batch %d failed: %s", self.object_name, self.batches_sent, exc)
            results = [{"responseStatus": "FAILURE",
                        "errors": exc.errors or [{"type": "API_ERROR", "message": str(exc)}]}
                       for _ in batch]

        pairs: list[tuple[str, str]] = []
        batch_ok = 0
        for (row_no, source_id, record), result in zip(batch, results):
            status = result.get("responseStatus")
            target_id = (result.get("data") or {}).get("id")
            # Keep the target's response verbatim; the reports derive everything from this.
            self.results.append({
                "_row": row_no,
                "_source_id": source_id,
                "responseStatus": status,
                "data": result.get("data") or {},
                "errors": result.get("errors") or [],
            })
            if status in ("SUCCESS", "WARNING"):  # WARNING = upsert no-op, record unchanged
                batch_ok += 1
                if target_id:
                    pairs.append((source_id, target_id))
            else:
                errors = result.get("errors") or []
                log.warning("[%s] row %s (%s) rejected by target: %s", self.object_name, row_no,
                            source_id, "; ".join(e.get("message", "") for e in errors) or status)
        self.succeeded += batch_ok
        self.failed += len(batch) - batch_ok
        if self.record_xref and pairs:
            self.xref.put_many(self.object_name, pairs, self.run_id)

        log.info("[%s] batch %d: %d ok, %d failed (running total %d ok / %d failed)",
                 self.object_name, self.batches_sent, batch_ok, len(batch) - batch_ok,
                 self.succeeded, self.failed)
        self._consecutive_failed = self._consecutive_failed + 1 if batch_ok == 0 else 0
        if self.max_failed and self._consecutive_failed >= self.max_failed:
            raise LoadAborted(f"[{self.object_name}] {self._consecutive_failed} consecutive batches "
                              f"failed completely - stopping. See {self.results_path}")

    def close(self) -> None:
        """Persist the target's raw responses so reports can be rebuilt without re-loading."""
        if self._closed:
            return
        self._closed = True
        payload = {
            "object": self.object_name,
            "target_object": self.target_object,
            "operation": self.operation,
            "batches": self.batches_sent,
            "results": self.results,
        }
        self.results_path.parent.mkdir(parents=True, exist_ok=True)
        self.results_path.write_text(json.dumps(payload, indent=2, default=str),
                                     encoding="utf-8")
