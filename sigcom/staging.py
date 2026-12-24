"""Database staging support: run SQL on a SQL connection, and publish run results into database tables.

Typical flow (works with any SQLAlchemy database - PostgreSQL, MySQL, SQL Server, Oracle, SQLite):

1. *Extract*   mapping  source system -> staging table in the database (SQL connection as target).
2. *Transform* SQL      create tables / run queries / call procedures in the database (``run_sql``).
3. *Load*      mapping  load-ready table (SQL connection as source) -> target system.
4. *Results*   after a run, ``publish_results`` writes three tables per mapping into the database:

   ``<mapping>_load_ready``    every record that was sent (or would be sent) to the target
   ``<mapping>_load_success``  source id -> target id for records the target accepted
   ``<mapping>_load_errors``   rows rejected locally or by the target, with the error message
"""
from __future__ import annotations

import csv
import logging
import re
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Iterator, Optional

from .connectors.sql import SqlConnector, _sa, _to_text
from .errors import ConnectorError
from .incremental import is_newer
from .reports import SUCCESS_STATUSES, _flat_errors, iter_results

log = logging.getLogger(__name__)

MAX_ROWS = 500
ERROR_COLUMNS = ["_run_id", "_stage", "_row", "_source_id", "_error_type", "_error_field", "_error_message"]
SUCCESS_COLUMNS = ["_run_id", "_source_id", "target_id", "response_status"]


# --------------------------------------------------------------------------- running SQL

def split_statements(script: str) -> list[str]:
    """Split a script on ';' outside quotes, comments and $$ blocks (so procedures stay in one piece)."""
    out, buf, i, n = [], [], 0, len(script)
    while i < n:
        c = script[i]
        if c in ("'", '"'):                                   # quoted string / identifier ('' escapes)
            j = i + 1
            while j < n:
                if script[j] == c:
                    if j + 1 < n and script[j + 1] == c:
                        j += 2
                        continue
                    break
                j += 1
            buf.append(script[i:j + 1]); i = j + 1
        elif script.startswith("--", i):                      # line comment
            j = script.find("\n", i); j = n if j < 0 else j
            buf.append(script[i:j]); i = j
        elif script.startswith("/*", i):                      # block comment
            j = script.find("*/", i + 2); j = n if j < 0 else j + 2
            buf.append(script[i:j]); i = j
        elif c == "$" and (m := re.match(r"\$[A-Za-z_]*\$", script[i:])):   # $$ ... $$ / $tag$ ... $tag$
            tag = m.group(0)
            j = script.find(tag, i + len(tag)); j = n if j < 0 else j + len(tag)
            buf.append(script[i:j]); i = j
        elif c == ";":
            stmt = "".join(buf).strip()
            if stmt:
                out.append(stmt)
            buf, i = [], i + 1
        else:
            buf.append(c); i += 1
    tail = "".join(buf).strip()
    if tail and re.sub(r"(--[^\n]*|/\*.*?\*/)", "", tail, flags=re.S).strip():
        out.append(tail)
    return out


def _sql_connector(conn) -> SqlConnector:
    if not isinstance(conn, SqlConnector):
        raise ConnectorError(f"'{conn.name}' is a {conn.type} connection; SQL can only run on a SQL database connection")
    return conn


def run_sql(conn, script: str, max_rows: int = MAX_ROWS) -> dict:
    """Run one or more statements in a single transaction (committed only if all succeed).

    Returns the rows of the last statement that produced any, plus a per-statement log."""
    sql = _sql_connector(conn)
    statements = split_statements(script)
    if not statements:
        raise ConnectorError("Nothing to run: the SQL is empty")
    columns: list[str] = []
    rows: list[list] = []
    truncated = False
    steps: list[dict] = []
    try:
        with sql.engine.begin() as db:
            for stmt in statements:
                res = db.exec_driver_sql(stmt)
                if res.returns_rows:
                    columns = [str(k) for k in res.keys()]
                    fetched = res.fetchmany(max_rows + 1)
                    truncated = len(fetched) > max_rows
                    rows = [[_to_text(v) for v in r] for r in fetched[:max_rows]]
                    steps.append({"statement": stmt[:120], "rows": len(rows)})
                else:
                    steps.append({"statement": stmt[:120], "rowcount": max(res.rowcount, 0)})
    except Exception as exc:
        done = len(steps)
        raise ConnectorError(f"Statement {done + 1} of {len(statements)} failed (nothing was committed): "
                             f"{getattr(exc, 'orig', exc)}") from None
    return {"columns": columns, "rows": rows, "truncated": truncated, "statements": len(statements), "steps": steps}


# --------------------------------------------------------------------------- writing tables

def _safe(name: str) -> str:
    return re.sub(r"[^A-Za-z0-9_]", "_", name)


def write_rows(conn: SqlConnector, table_name: str, columns: list[str], rows: list[dict]) -> int:
    """Append rows to a table, creating it (TEXT columns) or adding missing columns as needed."""
    if not rows:
        return 0
    sa = _sa()
    engine, schema = conn.engine, conn.schema
    insp = sa.inspect(engine)
    existing = {c["name"].lower(): c["name"] for c in insp.get_columns(table_name, schema=schema)} \
        if insp.has_table(table_name, schema=schema) else None
    quote = engine.dialect.identifier_preparer.quote
    qualified = f"{quote(schema)}.{quote(table_name)}" if schema else quote(table_name)
    if existing is None:
        meta = sa.MetaData()
        sa.Table(table_name, meta, *[sa.Column(c, sa.Text) for c in columns], schema=schema)
        meta.create_all(engine)
        existing = {c.lower(): c for c in columns}
    else:
        missing = [c for c in columns if c.lower() not in existing]
        if missing:
            with engine.begin() as db:
                for c in missing:
                    db.exec_driver_sql(f"ALTER TABLE {qualified} ADD COLUMN {quote(c)} TEXT")
            existing.update({c.lower(): c for c in missing})
    table = sa.Table(table_name, sa.MetaData(), schema=schema, autoload_with=engine)
    # every row gets every column, otherwise a bulk insert keeps only the first row's keys
    payload = [{existing[c.lower()]: (None if r.get(c) in ("", None) else str(r.get(c))) for c in columns}
               for r in rows]
    with engine.begin() as db:
        db.execute(sa.insert(table), payload)
    return len(payload)


def _read_csv(path: Path) -> tuple[list[str], list[dict]]:
    if not path.is_file():
        return [], []
    with path.open(newline="", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        return list(reader.fieldnames or []), list(reader)


CHUNK = 5000   # rows per database write when publishing results


def _csv_header(path: Path) -> list[str]:
    if not path.is_file():
        return []
    with path.open(newline="", encoding="utf-8") as fh:
        return list(csv.DictReader(fh).fieldnames or [])


def _iter_csv(path: Path) -> Iterator[dict]:
    if path.is_file():
        with path.open(newline="", encoding="utf-8") as fh:
            yield from csv.DictReader(fh)


def write_stream(conn: SqlConnector, table_name: str, columns: list[str], rows: Iterable[dict],
                 chunk: int = CHUNK) -> int:
    """Like :func:`write_rows`, but pulls from an iterator and inserts ``chunk`` rows at a time."""
    total, buf = 0, []
    for row in rows:
        buf.append(row)
        if len(buf) >= chunk:
            total += write_rows(conn, table_name, columns, buf)
            buf = []
    return total + write_rows(conn, table_name, columns, buf)


def iter_successes(obj, out_dir: Path, run_id: str) -> Iterator[dict]:
    """Rows the target accepted (never for a dry run)."""
    if run_id.endswith("_dryrun"):
        return
    for r in iter_results(Path(out_dir) / f"{obj.name}_results.json"):
        if r.get("responseStatus") in SUCCESS_STATUSES:
            yield {"_run_id": run_id, "_source_id": r.get("_source_id"),
                   "target_id": (r.get("data") or {}).get("id"),
                   "response_status": r.get("responseStatus")}


def iter_errors(obj, out_dir: Path, run_id: str) -> Iterator[dict]:
    """Rows rejected locally (validation / transform) and by the target, streamed from disk."""
    out_dir = Path(out_dir)
    for suffix, stage in (("", "TRANSFORM"), ("_deferred", "DEFERRED_TRANSFORM")):
        for r in _iter_csv(out_dir / f"{obj.name}{suffix}_rejected.csv"):
            yield {"_run_id": run_id, "_stage": stage, "_row": r.get("_row"),
                   "_source_id": r.get(obj.source_key) or r.get(obj.source_key.lower()),
                   "_error_message": r.get("_errors")}
    for suffix in ("", "_deferred"):
        for r in iter_results(out_dir / f"{obj.name}{suffix}_results.json"):
            if r.get("responseStatus") in SUCCESS_STATUSES:
                continue
            etype, efield, emsg = _flat_errors(r.get("errors") or [])
            yield {"_run_id": run_id, "_stage": "TARGET" if not suffix else "DEFERRED_TARGET",
                   "_row": r.get("_row"), "_source_id": r.get("_source_id"),
                   "_error_type": etype, "_error_field": efield, "_error_message": emsg}


def load_outcomes(obj, out_dir: Path, run_id: str) -> tuple[list[dict], list[dict]]:
    """What happened to each source row of one mapping in a finished run: (successes, errors).
    Lists, for small runs and callers that need both; the publishers below stream instead."""
    return list(iter_successes(obj, out_dir, run_id)), list(iter_errors(obj, out_dir, run_id))


LOAD_STATUS, TARGET_ID, LOAD_ERROR, LOAD_RUN, LOADED_AT = "_load_status", "_target_id", "_load_error", "_load_run_id", "_loaded_at"


def write_back_status(conn, obj, out_dir: Path, run_id: str) -> int:
    """After a live load, record each row's outcome on the Load table it came from (matched on the source key):
    ``_load_status`` (success / failed), ``_target_id``, ``_load_error``, ``_load_run_id``, ``_loaded_at``.
    Rows the run did not touch keep whatever they had. Returns the number of rows updated."""
    if run_id.endswith("_dryrun") or not isinstance(conn, SqlConnector):
        return 0
    sa = _sa()
    engine, schema = conn.engine, conn.schema
    insp = sa.inspect(engine)
    table = obj.source_object
    if not insp.has_table(table, schema=schema):
        return 0
    have = {c["name"].lower(): c["name"] for c in insp.get_columns(table, schema=schema)}
    key = have.get(obj.source_key.lower())
    if not key:
        return 0
    stamp = datetime.now(timezone.utc).isoformat(timespec="seconds")
    quote = engine.dialect.identifier_preparer.quote
    qualified = f"{quote(schema) + '.' if schema else ''}{quote(table)}"
    # a row can fail locally and never reach the target; keep the first reason, but a success wins
    outcome: dict[str, tuple] = {}
    for r in iter_errors(obj, out_dir, run_id):
        if r.get("_source_id") not in (None, ""):
            outcome.setdefault(str(r["_source_id"]), ("failed", None, str(r.get("_error_message") or "")[:1000]))
    for r in iter_successes(obj, out_dir, run_id):
        if r.get("_source_id") not in (None, ""):
            outcome[str(r["_source_id"])] = ("success", None if r.get("target_id") is None else str(r["target_id"]), None)
    if not outcome:
        return 0
    with engine.begin() as db:
        for c in (LOAD_STATUS, TARGET_ID, LOAD_ERROR, LOAD_RUN, LOADED_AT):
            if c.lower() not in have:
                db.exec_driver_sql(f"ALTER TABLE {qualified} ADD COLUMN {quote(c)} TEXT")
                have[c.lower()] = c
    _ensure_key_index(engine, schema, qualified, table, key, quote)
    stmt = sa.text(f"UPDATE {qualified} SET {quote(have[LOAD_STATUS])} = :s, {quote(have[TARGET_ID])} = :t, "
                   f"{quote(have[LOAD_ERROR])} = :e, {quote(have[LOAD_RUN])} = :r, {quote(have[LOADED_AT])} = :a "
                   f"WHERE {quote(key)} = :k")
    items = list(outcome.items())
    for i in range(0, len(items), CHUNK):       # one short transaction per chunk, not one huge one
        with engine.begin() as db:
            db.execute(stmt, [{"s": v[0], "t": v[1], "e": v[2], "r": run_id, "a": stamp, "k": k}
                              for k, v in items[i:i + CHUNK]])
    return len(outcome)


def _ensure_key_index(engine, schema, qualified: str, table: str, key: str, quote) -> None:
    """The write-back matches rows on the key column; without an index that is one full table scan per row."""
    sa = _sa()
    try:
        insp = sa.inspect(engine)
        for ix in insp.get_indexes(table, schema=schema):
            if ix.get("column_names") and ix["column_names"][0].lower() == key.lower():
                return
    except Exception:
        pass
    name = re.sub(r"[^A-Za-z0-9_]", "_", f"ix_smw_{table}_{key}")[:60]
    try:
        with engine.begin() as db:
            db.exec_driver_sql(f"CREATE INDEX {quote(name)} ON {qualified} ({quote(key)})")
        log.info("Created index %s on %s(%s) to speed up the status write-back", name, table, key)
    except Exception as exc:     # already exists, or no permission: the update still works, only slower
        log.debug("Could not create index on %s(%s): %s", table, key, exc)


def publish_results(conn, objects: list, out_dir: Path, run_id: str, prefix: str = "") -> dict[str, int]:
    """Write load-ready / success / error tables for each mapping of a finished run. Returns rows per table."""
    sql = _sql_connector(conn)
    out_dir, written = Path(out_dir), {}
    dry = run_id.endswith("_dryrun")
    for obj in objects:
        base = f"{prefix}{_safe(obj.name)}"

        # 1. load-ready: exactly what was (or, for a dry run, would be) sent to the target
        cols = _csv_header(out_dir / f"{obj.name}_transformed.csv")
        if cols:
            n = write_stream(sql, f"{base}_load_ready", ["_run_id"] + cols,
                             ({"_run_id": run_id, **r} for r in _iter_csv(out_dir / f"{obj.name}_transformed.csv")))
            if n:
                written[f"{base}_load_ready"] = n

        # 2. success: source id -> target id (live runs only)
        n = write_stream(sql, f"{base}_load_success", SUCCESS_COLUMNS, iter_successes(obj, out_dir, run_id))
        if n:
            written[f"{base}_load_success"] = n

        # 3. errors: local rejects (validation/transform) and the target's own error messages
        n = write_stream(sql, f"{base}_load_errors", ERROR_COLUMNS, iter_errors(obj, out_dir, run_id))
        if n:
            written[f"{base}_load_errors"] = n

    for table, n in written.items():
        log.info("Results written to %s: %s (%d row(s))", conn.name, table, n)
    if not written:
        log.info("No results to write to %s", conn.name)
    return written


# --------------------------------------------------------------------------- extract

TABLE_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")
EXTRACT_MARK = "_extracted_at"      # marks a table this tool created, so "replace" never drops anything else
ROW_ID, EXTRACT_STATUS, EXTRACT_ERROR = "_row_id", "_extract_status", "_extract_error"   # per-row audit columns


def column_names(headers: list[str]) -> list[str]:
    """Database-safe, unique, lower-case column names for the source columns (order preserved)."""
    used, out = {EXTRACT_MARK, ROW_ID, EXTRACT_STATUS, EXTRACT_ERROR}, []
    for h in headers:
        name = re.sub(r"[^a-z0-9_]", "_", str(h).strip().lower()) or "col"
        if name[0].isdigit():
            name = "c_" + name
        name, i = name[:60], 2
        base = name
        while name in used:
            name, i = f"{base}_{i}", i + 1
        used.add(name)
        out.append(name)
    return out


def clean_filters(filters: Optional[list]) -> list[dict]:
    """Extraction filters as [{field, op, values}]; refuses unknown operators so a typo cannot extract everything."""
    from .transformer import FILTER_OPS
    out = []
    for f in filters or []:
        field, op = str(f.get("field") or "").strip(), str(f.get("op") or "equals").strip()
        if not field:
            continue
        if op not in FILTER_OPS:
            raise ConnectorError(f"Unknown filter operator '{op}'. Use one of: {', '.join(FILTER_OPS)}")
        raw = f.get("values") if f.get("values") is not None else f.get("value", "")
        vals = [str(v).strip() for v in (raw if isinstance(raw, list) else str(raw).split(","))]
        vals = [v for v in vals if v != ""]
        vals = [] if op in ("is_blank", "not_blank") else vals if op in ("in", "not_in") else vals[:1]
        if op not in ("is_blank", "not_blank") and not vals:
            raise ConnectorError(f"Filter on '{field}' needs a value")
        out.append({"field": field, "op": op, "values": vals})
    return out


def open_extract_reader(src, source_object: str, columns: Optional[list[str]] = None,
                        filters: Optional[list] = None):
    """Open a source for extraction with the user's field choice and row filters pushed as close to the source
    as that source allows. Returns (reader, filters_still_to_apply_while_reading)."""
    import inspect
    flt = clean_filters(filters)
    cols = list(columns) if columns else None
    extra = [f["field"] for f in flt if cols and f["field"].lower() not in {c.lower() for c in cols}]
    if cols and "columns" in inspect.signature(src.open).parameters:
        reader = src.open(str(source_object), columns=cols + extra)      # e.g. Salesforce / Vault: select only these
    else:
        reader = src.open(str(source_object))
    known = {h.lower() for h in reader.headers}
    for f in flt:
        if f["field"].lower() not in known:
            raise ConnectorError(f"Filter column '{f['field']}' is not in {getattr(reader, 'label', 'the source')}. "
                                 f"Columns: {', '.join(reader.headers[:30])}")
    left = reader.apply_filters(flt) if flt else []
    if cols:
        reader.restrict_columns(cols + extra)       # SQL: the database returns only these columns
    return reader, left


def extract_to_table(reader, conn, table: str, *, columns: Optional[list[str]] = None, mode: str = "replace",
                     limit: Optional[int] = None, batch_size: int = 1000,
                     since_column: Optional[str] = None, since: Optional[str] = None,
                     filters: Optional[list] = None) -> dict:
    """Copy every row of a source reader into a (new) table of a SQL connection.

    mode "replace": drop and re-create the table - only if this tool created it earlier.
    mode "append" : add rows to the table, creating it or adding missing columns as needed.
    All columns are TEXT (exactly what the source returned) plus audit columns: ``_row_id`` (row number in the
    source), ``_extract_status`` (success / failed), ``_extract_error`` (why a row failed) and ``_extracted_at``.
    """
    from .transformer import passes_filters
    sql = _sql_connector(conn)
    row_filters = clean_filters(filters)            # filters the source could not apply itself (see open_extract_reader)
    if not TABLE_NAME.match(table or ""):
        raise ConnectorError("Table name must start with a letter or _ and use only letters, digits and _ (max 63 characters)")
    if mode not in ("replace", "append"):
        raise ConnectorError(f"Unknown extract mode '{mode}'")
    headers = [h for h in reader.headers if not columns or h in columns]
    if not headers:
        raise ConnectorError("No columns selected to extract")
    names = column_names(headers)
    pairs = [(h.lower(), n) for h, n in zip(headers, names)]

    sa = _sa()
    insp = sa.inspect(sql.engine)
    exists = insp.has_table(table, schema=sql.schema)
    skip_older = None          # client-side watermark filter, used when the source cannot filter itself
    if since_column:
        if mode != "append":
            raise ConnectorError("Extracting only changed rows needs the Append mode (it adds to the existing table)")
        col = next(((h, n) for h, n in zip(headers, names) if h.lower() == since_column.strip().lower()), None)
        if col is None:
            raise ConnectorError(f"Changed-since column '{since_column}' is not among the extracted columns")
        if not since and exists:       # default: continue from the newest value already in the table
            since = _newest(sql, table, col[1])
        if since:
            if reader.filter_since(col[0], since):
                log.info("Only rows where %s is after %s (filtered by the source)", col[0], since)
            else:
                skip_older = (col[0].lower(), since)
                log.info("Only rows where %s is after %s (filtered while reading)", col[0], since)
        else:
            log.info("No earlier extract to continue from - extracting every row")
    if exists and mode == "replace":
        have = {c["name"] for c in insp.get_columns(table, schema=sql.schema)}
        if EXTRACT_MARK not in have:
            raise ConnectorError(f"Table '{table}' already exists and was not created by an extract, so it will not be "
                                 f"replaced. Choose another table name (or drop it yourself in the Database page).")
        quote = sql.engine.dialect.identifier_preparer.quote
        with sql.engine.begin() as db:
            db.exec_driver_sql(f"DROP TABLE {quote(sql.schema) + '.' if sql.schema else ''}{quote(table)}")
        log.info("Dropped previous extract table %s", table)

    cols = [ROW_ID, EXTRACT_STATUS] + names + [EXTRACT_ERROR, EXTRACT_MARK]
    stamp = datetime.now(timezone.utc).isoformat(timespec="seconds")
    started, total, failed, batch, filtered = time.time(), 0, 0, [], 0
    if row_filters:
        log.info("Filtering rows while reading: %s", "; ".join(f"{f['field']} {f['op']} {','.join(f['values'])}" for f in row_filters))
    log.info("Extracting %d column(s) from %s into %s.%s (%s)", len(names), getattr(reader, "label", reader.name),
             conn.name, table, "replace" if mode == "replace" else "append")
    if not exists or mode == "replace":   # create the table up front so an empty source still yields a table
        meta = sa.MetaData()
        sa.Table(table, meta, *[sa.Column(c, sa.Text) for c in cols], schema=sql.schema)
        meta.create_all(sql.engine)
    for row_no, row, parse_error in reader.rows():
        if skip_older and not parse_error and not is_newer(row.get(skip_older[0]), skip_older[1]):
            continue
        if row_filters and not parse_error and not passes_filters(row, row_filters):
            filtered += 1
            continue
        if parse_error:      # keep the bad row visible instead of silently dropping it
            batch.append({ROW_ID: row_no, EXTRACT_STATUS: "failed", EXTRACT_ERROR: parse_error, EXTRACT_MARK: stamp})
            failed += 1
            continue
        batch.append({ROW_ID: row_no, EXTRACT_STATUS: "success", **{n: row.get(k) for k, n in pairs}, EXTRACT_MARK: stamp})
        total += 1
        if len(batch) >= batch_size:
            write_rows(sql, table, cols, batch)
            batch = []
            log.info("  %d row(s) extracted…", total)
        if limit and total >= limit:
            break
    if batch:
        write_rows(sql, table, cols, batch)
    seconds = round(time.time() - started, 1)
    log.info("Done: %d row(s) written to %s.%s in %.1fs%s", total, conn.name, table, seconds,
             f" ({failed} row(s) could not be read and are marked failed)" if failed else "")
    return {"table": table, "rows": total, "failed": failed, "columns": names, "seconds": seconds, "mode": mode,
            "since": since or None, "filtered_out": filtered}


def _newest(sql: SqlConnector, table: str, column: str) -> Optional[str]:
    """Largest value already stored in ``column`` of an extract table (None when empty or missing)."""
    from .incremental import sort_key
    quote = sql.engine.dialect.identifier_preparer.quote
    qualified = f"{quote(sql.schema) + '.' if sql.schema else ''}{quote(table)}"
    insp = _sa().inspect(sql.engine)
    if column.lower() not in {c["name"].lower() for c in insp.get_columns(table, schema=sql.schema)}:
        return None
    best = None
    with sql.engine.connect().execution_options(stream_results=True) as db:
        for (v,) in db.exec_driver_sql(f"SELECT DISTINCT {quote(column)} FROM {qualified} "
                                       f"WHERE {quote(column)} IS NOT NULL AND {quote(EXTRACT_STATUS)} = 'success'"):
            if v not in (None, "") and (best is None or sort_key(v) > sort_key(best)):
                best = v
    return best


# --------------------------------------------------------------------------- transform (visual rules -> load table)

BUILD_MARK = "_built_at"          # marks a load table this tool built, so "rebuild" never drops anything else


def _cell_text(value: Any) -> Optional[str]:
    """Transformed values can be bools / lists (multi-select picklists) / dicts; store them as readable text."""
    if value is None:
        return None
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (list, tuple)):
        return ";".join(str(v) for v in value)
    if isinstance(value, dict):
        import json
        return json.dumps(value, default=str)
    return str(value)


def _drop_if_built(sql: SqlConnector, table: str, mark: str, what: str) -> None:
    """Drop a table only if this tool created it earlier (it carries the marker column)."""
    sa = _sa()
    insp = sa.inspect(sql.engine)
    if not insp.has_table(table, schema=sql.schema):
        return
    if mark not in {c["name"] for c in insp.get_columns(table, schema=sql.schema)}:
        raise ConnectorError(f"Table '{table}' already exists and was not created by {what}, so it will not be "
                             f"replaced. Choose another name (or drop it yourself in the SQL workbench).")
    quote = sql.engine.dialect.identifier_preparer.quote
    with sql.engine.begin() as db:
        db.exec_driver_sql(f"DROP TABLE {quote(sql.schema) + '.' if sql.schema else ''}{quote(table)}")


def _create_text_table(sql: SqlConnector, table: str, columns: list[str]) -> None:
    sa = _sa()
    meta = sa.MetaData()
    sa.Table(table, meta, *[sa.Column(c, sa.Text) for c in columns], schema=sql.schema)
    meta.create_all(sql.engine)


def transform_to_table(settings, hub, obj, conn, table: str, *, limit: Optional[int] = None,
                       batch_size: int = 1000) -> dict:
    """Apply a mapping's field rules (transforms, constants, defaults, validation) to every row of its
    source table and write the *transformed* values into the load table ``table``.

    Rows that fail a rule go to ``<table>_rejects`` with the reason. The load table has one column per
    target field plus ``_source_id`` (the source key). Rebuilding replaces tables this tool built earlier.
    """
    from .ids import normalize_key
    from .pipeline import check_headers
    from .transformer import RecordTransformer, passes_filters
    from .xref import XrefStore

    sql = _sql_connector(conn)
    if not TABLE_NAME.match(table or "") or len(table) > 55:
        raise ConnectorError("Load table name must start with a letter or _ and use only letters, digits and _ (max 55 characters)")
    rejects = f"{table}_rejects"
    src = hub.source_for(obj).open(obj.source_object)
    check_headers(obj, src)
    targets = list(dict.fromkeys(f.target for f in obj.primary_fields))
    if not targets:
        raise ConnectorError("No fields to build: map at least one field")
    cols = ["_source_id"] + [t for t in targets if t != "_source_id"] + [BUILD_MARK]
    rcols = ["_row", "_source_id", "_error_message", BUILD_MARK]
    _drop_if_built(sql, table, BUILD_MARK, "a transform")
    _drop_if_built(sql, rejects, BUILD_MARK, "a transform")
    _create_text_table(sql, table, cols)
    _create_text_table(sql, rejects, rcols)

    xref = XrefStore.in_memory_copy(settings.run.xref_db)
    transformer = RecordTransformer(obj, xref, settings.run, phase="primary", normalize_ids=src.normalize_ids)
    stamp = datetime.now(timezone.utc).isoformat(timespec="seconds")
    counts = {"source_rows": 0, "filtered_out": 0, "duplicates": 0, "rejected": 0, "ready": 0}
    good: list[dict] = []
    bad: list[dict] = []
    seen: set[str] = set()
    key_col = obj.source_key.lower()
    started = time.time()
    log.info("Building load table %s.%s from %s (%d field rule(s))", conn.name, table, obj.source_object, len(targets))

    def flush() -> None:
        if good:
            write_rows(sql, table, cols, good); good.clear()
        if bad:
            write_rows(sql, rejects, rcols, bad); bad.clear()

    try:
        for row_no, row, parse_error in src.rows():
            counts["source_rows"] += 1
            if limit and counts["source_rows"] > limit:
                counts["source_rows"] -= 1
                break
            if parse_error:
                counts["rejected"] += 1
                bad.append({"_row": row_no, "_error_message": parse_error, BUILD_MARK: stamp})
                continue
            if not passes_filters(row, obj.filters):
                counts["filtered_out"] += 1
                continue
            try:
                source_id, key_error = normalize_key(row.get(key_col), src.normalize_ids), f"source key {obj.source_key} is blank"
            except ValueError as exc:
                source_id, key_error = None, str(exc)
            if not source_id:
                counts["rejected"] += 1
                bad.append({"_row": row_no, "_error_message": key_error, BUILD_MARK: stamp})
                continue
            if source_id in seen:
                counts["duplicates"] += 1
                bad.append({"_row": row_no, "_source_id": source_id, "_error_message": f"duplicate source key {source_id}", BUILD_MARK: stamp})
                continue
            seen.add(source_id)
            record, errors = transformer.transform(row)
            if errors:
                counts["rejected"] += 1
                bad.append({"_row": row_no, "_source_id": source_id, "_error_message": "; ".join(errors), BUILD_MARK: stamp})
                continue
            counts["ready"] += 1
            good.append({"_source_id": source_id, BUILD_MARK: stamp, **{k: _cell_text(v) for k, v in record.items()}})
            if len(good) >= batch_size or len(bad) >= batch_size:
                flush()
                log.info("  %d row(s) processed…", counts["source_rows"])
        flush()
    finally:
        xref.close()
    seconds = round(time.time() - started, 1)
    log.info("Done: %d ready, %d rejected, %d duplicate(s), %d filtered in %.1fs -> %s",
             counts["ready"], counts["rejected"], counts["duplicates"], counts["filtered_out"], seconds, table)
    return {"table": table, "rejects_table": rejects, "columns": cols[:-1], "seconds": seconds, **counts}


# --------------------------------------------------------------------------- reports (read from the staging tables)

def report_rows(conn, kind: str) -> tuple[list[str], list[dict]]:
    """Extract report: every table an extract created.  Load report: one row per run found in the
    ``*_load_ready`` / ``*_load_success`` / ``*_load_errors`` result tables."""
    sql = _sql_connector(conn)
    sa = _sa()
    insp = sa.inspect(sql.engine)
    quote = sql.engine.dialect.identifier_preparer.quote
    tables = insp.get_table_names(schema=sql.schema)

    def q(t: str) -> str:
        return f"{quote(sql.schema) + '.' if sql.schema else ''}{quote(t)}"

    def fetch(stmt: str) -> list:
        with sql.engine.connect() as db:
            return [tuple(r) for r in db.exec_driver_sql(stmt).fetchall()]

    if kind == "extract":
        out = []
        for t in sorted(tables):
            cols = [c["name"] for c in insp.get_columns(t, schema=sql.schema)]
            if EXTRACT_MARK not in cols or BUILD_MARK in cols:   # load tables are not extracts
                continue
            n, first, last = fetch(f'SELECT COUNT(*), MIN({quote(EXTRACT_MARK)}), MAX({quote(EXTRACT_MARK)}) FROM {q(t)}')[0]
            row = {"extracted_at": (last or "")[:19].replace("T", " "), "table": t, "rows": n}
            if EXTRACT_STATUS in cols:
                bad = fetch(f'SELECT COUNT(*) FROM {q(t)} WHERE {quote(EXTRACT_STATUS)} = \'failed\'')[0][0]
                row.update({"success": n - bad, "failed": bad, "status": "failed" if bad else "ok"})
            else:
                row.update({"success": n, "failed": 0, "status": "ok"})
            row["columns"] = len(cols) - 1
            out.append(row)
        return ["extracted_at", "table", "rows", "success", "failed", "status", "columns"], out

    runs: dict[tuple[str, str], dict] = {}
    for suffix, field in (("_load_ready", "sent"), ("_load_success", "loaded"), ("_load_errors", "failed")):
        for t in tables:
            if not t.endswith(suffix):
                continue
            if "_run_id" not in {c["name"] for c in insp.get_columns(t, schema=sql.schema)}:
                continue
            base = t[: -len(suffix)]
            for run_id, n in fetch(f'SELECT {quote("_run_id")}, COUNT(*) FROM {q(t)} GROUP BY {quote("_run_id")}'):
                row = runs.setdefault((base, str(run_id)), {"sent": 0, "loaded": 0, "failed": 0})
                row[field] = n
    out = []
    for (base, run_id), v in runs.items():
        m = re.match(r"^(\d{4})(\d{2})(\d{2})_(\d{2})(\d{2})(\d{2})", run_id)
        out.append({"run_at": f"{m[1]}-{m[2]}-{m[3]} {m[4]}:{m[5]}:{m[6]}" if m else "", "run_id": run_id,
                    "type": "dry run" if run_id.endswith("_dryrun") else "live", "object": base, **v,
                    "status": "failed" if v["failed"] else "ok"})
    # the load tables themselves: every live load writes _load_status / _target_id / ... onto the table it read
    for t in tables:
        have = {c["name"] for c in insp.get_columns(t, schema=sql.schema)}
        if not {LOAD_RUN, LOAD_STATUS} <= have:
            continue
        run_col, st_col, at_col = quote(LOAD_RUN), quote(LOAD_STATUS), quote(LOADED_AT) if LOADED_AT in have else "NULL"
        for run_id, n, ok, bad, at in fetch(
                f"SELECT {run_col}, COUNT(*), SUM(CASE WHEN {st_col} = 'success' THEN 1 ELSE 0 END), "
                f"SUM(CASE WHEN {st_col} = 'failed' THEN 1 ELSE 0 END), MAX({at_col}) FROM {q(t)} "
                f"WHERE {run_col} IS NOT NULL GROUP BY {run_col}"):
            m = re.match(r"^(\d{4})(\d{2})(\d{2})_(\d{2})(\d{2})(\d{2})", str(run_id))
            when = f"{m[1]}-{m[2]}-{m[3]} {m[4]}:{m[5]}:{m[6]}" if m else str(at or "")[:19].replace("T", " ")
            out.append({"run_at": when, "run_id": str(run_id), "type": "live", "object": t, "sent": int(n or 0),
                        "loaded": int(ok or 0), "failed": int(bad or 0), "status": "failed" if bad else "ok"})
    return ["run_at", "run_id", "type", "object", "sent", "loaded", "failed", "status"], out


def extract_tables(conn) -> list[str]:
    """Names of the tables an extract created (the ones carrying the ``_extracted_at`` marker)."""
    sql = _sql_connector(conn)
    insp = _sa().inspect(sql.engine)
    return sorted(t for t in insp.get_table_names(schema=sql.schema)
                  if (lambda cs: EXTRACT_MARK in cs and BUILD_MARK not in cs)(
                      {c["name"] for c in insp.get_columns(t, schema=sql.schema)}))


def table_rows(conn, table: str, max_rows: int = 200000) -> tuple[list[str], list[dict]]:
    """The actual rows of one extracted table (audit columns first, then the data)."""
    sql = _sql_connector(conn)
    if table not in extract_tables(conn):
        raise ConnectorError(f"'{table}' is not a table created by an extract")
    sa = _sa()
    quote = sql.engine.dialect.identifier_preparer.quote
    have = [c["name"] for c in sa.inspect(sql.engine).get_columns(table, schema=sql.schema)]
    tail = [c for c in (EXTRACT_ERROR, EXTRACT_MARK) if c in have]
    middle = [c for c in have if c not in (ROW_ID, EXTRACT_STATUS) and c not in tail]
    with sql.engine.connect() as db:
        res = db.exec_driver_sql(f"SELECT {', '.join(quote(c) for c in have)} FROM "
                                 f"{quote(sql.schema) + '.' if sql.schema else ''}{quote(table)}")
        data = [dict(zip(have, ("" if v is None else str(v) for v in r))) for r in res.fetchmany(max_rows)]
    for n, r in enumerate(data, 1):      # tables extracted before the audit columns existed: derive them
        r.setdefault(ROW_ID, str(n))
        r.setdefault(EXTRACT_STATUS, "success")
        r.setdefault(EXTRACT_ERROR, "")
    order = [ROW_ID, EXTRACT_STATUS] + middle + [EXTRACT_ERROR] + ([EXTRACT_MARK] if EXTRACT_MARK in have else [])
    return order, data


def drop_table(conn, table: str) -> None:
    """Delete one table from a SQL connection (the Database page's delete button)."""
    sql = _sql_connector(conn)
    if not _sa().inspect(sql.engine).has_table(table, schema=sql.schema):
        raise ConnectorError(f"Table '{table}' does not exist in {conn.name}")
    quote = sql.engine.dialect.identifier_preparer.quote
    with sql.engine.begin() as db:
        db.exec_driver_sql(f"DROP TABLE {quote(sql.schema) + '.' if sql.schema else ''}{quote(table)}")
    log.info("Dropped table %s in %s", table, conn.name)


def sample_rows(conn, table: str, q: str = "", limit: int = 15) -> dict:
    """A few real rows of a table (optionally those containing ``q`` in any column), for testing transformations.
    Audit columns come first, then the data."""
    sql = _sql_connector(conn)
    sa = _sa()
    if not sa.inspect(sql.engine).has_table(table, schema=sql.schema):
        raise ConnectorError(f"Table '{table}' does not exist in {conn.name}")
    t = sa.Table(table, sa.MetaData(), schema=sql.schema, autoload_with=sql.engine)
    stmt = sa.select(t)
    q = (q or "").strip()
    if q:
        stmt = stmt.where(sa.or_(*[sa.cast(c, sa.String).ilike(f"%{q}%") for c in t.columns]))
    names = [c.name for c in t.columns]
    with sql.engine.connect() as db:
        rows = [dict(zip(names, ("" if v is None else str(v) for v in r))) for r in db.execute(stmt.limit(max(1, min(limit, 100)))).fetchall()]
    first = [c for c in (ROW_ID, EXTRACT_STATUS) if c in names]
    last = [c for c in (EXTRACT_ERROR, EXTRACT_MARK) if c in names]
    return {"columns": first + [c for c in names if c not in first and c not in last] + last, "rows": rows}


def table_kinds(conn) -> dict[str, str]:
    """Which tables are extracts ("ext") or load tables ("load"). The name prefix decides (``stg_`` = extract,
    ``inj_`` = load); a table with neither prefix is judged by its marker column instead."""
    sql = _sql_connector(conn)
    insp = _sa().inspect(sql.engine)
    out = {}
    for t in insp.get_table_names(schema=sql.schema):
        low = t.lower()
        if low.startswith("stg_"):
            out[t] = "ext"
        elif low.startswith(("inj_", "rdy_")):
            out[t] = "load"
        else:
            cols = {c["name"] for c in insp.get_columns(t, schema=sql.schema)}
            if BUILD_MARK in cols:
                if not t.endswith("_rejects"):
                    out[t] = "load"
            elif EXTRACT_MARK in cols:
                out[t] = "ext"
    return out
