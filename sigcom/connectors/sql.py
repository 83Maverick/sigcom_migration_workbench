"""SQL connector: any database SQLAlchemy supports (PostgreSQL, MySQL, SQL Server, Oracle, SQLite...).

Install the driver for your database (for example ``pip install psycopg2-binary`` for PostgreSQL,
``pymysql`` for MySQL, ``pyodbc`` for SQL Server, ``oracledb`` for Oracle). SQLite needs nothing.

Source: ``source_object`` is a table/view name or a full ``SELECT`` statement.
Target: records are inserted/updated into a table. A table that does not exist yet is created on the first
create / upsert load (text columns, an ``id`` primary key). The target record id is the table's primary key value (read from the table itself).
"""
from __future__ import annotations

import datetime as dt
import logging
import decimal
import re
from typing import Any, Iterator, Optional

from ..errors import ConnectorError
from . import register_connector
from .base import SourceConnector, SourceReader, TargetConnector, failure, param

_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]*$")
_QUERY = re.compile(r"^\s*(select|with)\b", re.I)


def _sa():
    try:
        import sqlalchemy
    except ImportError:
        raise ConnectorError("The SQL connector needs SQLAlchemy: pip install sqlalchemy") from None
    return sqlalchemy


def _text(statement: str):
    """sa.text() treats ':name' as a bind parameter; user SELECTs may contain casts/time literals."""
    return _sa().text(statement.replace(":", r"\:"))


def _to_text(value: Any) -> Optional[str]:
    """Source rows are string-typed (like CSV) so the same transforms work on every source."""
    if value is None:
        return None
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (dt.datetime, dt.date, dt.time)):
        return value.isoformat()
    if isinstance(value, decimal.Decimal):
        return format(value, "f")
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value).hex()
    return str(value)


log = logging.getLogger(__name__)

_PARAMS = [
    param("url", "Database URL", "password", required=True,
          help="SQLAlchemy URL, e.g. postgresql+psycopg2://user:pass@host:5432/db  or  sqlite:///./data.db"),
    param("schema", "Schema", help="Optional default schema"),
]


_LITERALS = re.compile(r"'(?:[^']|'')*'|\"(?:[^\"]|\"\")*\"|--[^\n]*|/\*.*?\*/", re.S)


def clean_query(text: str) -> str:
    """A pasted query as one statement: trailing ';' removed, several statements refused (a source query only reads)."""
    statement = text.strip()
    while statement.endswith(";"):
        statement = statement[:-1].rstrip()
    if ";" in _LITERALS.sub(" ", statement):
        raise ConnectorError("Use one SELECT statement - several statements separated by ';' are not allowed in an extract query")
    return statement


class SqlReader(SourceReader):
    """Rows of a table, view or SELECT. Chosen columns and row filters are pushed into the query that reads
    the source (``SELECT cols FROM (<your query>) WHERE ...``), so unwanted data never leaves the database."""

    def __init__(self, engine, statement: str, label: str, normalize_ids: bool):
        self.engine, self.statement, self.label = engine, statement, label
        self.normalize_ids = normalize_ids
        self.params: dict = {}
        self._since_column: Optional[str] = None
        self._select: Optional[list[str]] = None        # real column names to read (None = all)
        self._where: list[str] = []                     # extra WHERE conditions, with named binds
        self._text_cols: Optional[set[str]] = None
        with engine.connect() as conn:
            probe = conn.execute(_text(f"SELECT * FROM ({statement}) AS _sigcom_probe WHERE 1 = 0"))
            self.headers = [str(c) for c in probe.keys()]
        self.all_headers = list(self.headers)

    def _quote(self, name: str) -> str:
        return self.engine.dialect.identifier_preparer.quote(name)

    def _real(self, column: str) -> Optional[str]:
        return next((h for h in self.all_headers if h.lower() == column.lower()), None)

    def filter_since(self, column: str, since: str) -> bool:
        real = self._real(column)
        if real is None:
            return False
        self._since_column, self.params["since"] = self._quote(real), since
        return True

    def restrict_columns(self, columns: list[str]) -> bool:
        """Read only these columns from the database."""
        wanted = {c.lower() for c in columns}
        keep = [h for h in self.all_headers if h.lower() in wanted]
        if not keep:
            return False
        self._select, self.headers = keep, keep
        return True

    def _text_columns(self) -> set[str]:
        """Columns whose values come back as text (looked at on the first row). Only those are filtered in SQL:
        for numbers and dates the database and Python would write the same value differently ('1.50' vs '1.5')."""
        if self._text_cols is None:
            found: set[str] = set()
            with self.engine.connect().execution_options(stream_results=True) as conn:
                result = conn.execute(_text(self.statement))
                names = [str(k) for k in result.keys()]
                first = result.fetchone()
                result.close()
            for n, v in zip(names, first or [None] * len(names)):
                if v is None or isinstance(v, str):
                    found.add(n.lower())
            self._text_cols = found
        return self._text_cols

    def apply_filters(self, filters: list[dict]) -> list[dict]:
        """Push what can be pushed into the query; return the filters the caller still has to apply while reading."""
        sa = _sa()
        left = []
        for i, flt in enumerate(filters):
            real = self._real(str(flt.get("field", "")))
            op = flt.get("op", "equals")
            raw = flt.get("values", [flt["value"]] if "value" in flt else [])
            vals = [str(x).strip().lower() for x in raw]
            if real is None or real.lower() not in self._text_columns() or op not in _SQL_OPS or (not vals and op not in ("is_blank", "not_blank")):
                left.append(flt)
                continue
            cast = str(sa.cast(sa.literal_column(self._quote(real)), sa.String(4000)).compile(dialect=self.engine.dialect))
            expr = f"COALESCE(LOWER(TRIM({cast})), '')"
            names = []
            for j, v in enumerate(vals):
                key = f"f{i}_{j}"
                names.append(f":{key}")
                self.params[key] = (_like(v, op) if op in _LIKE_OPS else v)
            if op in ("equals", "in"):
                cond = f"{expr} IN ({', '.join(names)})"
            elif op in ("not_equals", "not_in"):
                cond = f"{expr} NOT IN ({', '.join(names)})"
            elif op == "is_blank":
                cond = f"{expr} = ''"
            elif op == "not_blank":
                cond = f"{expr} <> ''"
            elif op in ("contains", "starts_with", "ends_with"):
                cond = "(" + " OR ".join(f"{expr} LIKE {n} ESCAPE '\\'" for n in names) + ")"
            else:   # not_contains
                cond = "(" + " AND ".join(f"{expr} NOT LIKE {n} ESCAPE '\\'" for n in names) + ")"
            self._where.append(cond)
        return left

    def _query(self):
        """(statement, binds). The user's own SQL has its ':' escaped; only our parameters are real binds."""
        sa = _sa()
        if not (self.params or self._select or self._where):
            return _text(self.statement), {}
        cols = ", ".join(self._quote(c) for c in self._select) if self._select else "*"
        where = list(self._where)
        if self._since_column:
            where.append(f"{self._since_column} > :since")
        sql = f"SELECT {cols} FROM ({self.statement.replace(':', chr(92) + ':')}) AS _sigcom_src"
        if where:
            sql += " WHERE " + " AND ".join(where)
        return sa.text(sql), dict(self.params)

    def rows(self) -> Iterator[tuple[int, dict, Optional[str]]]:
        with self.engine.connect().execution_options(stream_results=True) as conn:
            stmt, binds = self._query()
            result = conn.execute(stmt, binds) if binds else conn.execute(stmt)
            keys = [str(k).lower() for k in result.keys()]
            for row_no, values in enumerate(result, start=1):
                yield row_no, {k: _to_text(v) for k, v in zip(keys, values)}, None


_SQL_OPS = {"equals", "in", "not_equals", "not_in", "is_blank", "not_blank", "contains", "not_contains", "starts_with", "ends_with"}
_LIKE_OPS = {"contains", "not_contains", "starts_with", "ends_with"}


def _like(value: str, op: str) -> str:
    esc = value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    return {"contains": f"%{esc}%", "not_contains": f"%{esc}%", "starts_with": f"{esc}%", "ends_with": f"%{esc}"}[op]


@register_connector
class SqlConnector(SourceConnector, TargetConnector):
    type = "sql"
    label = "SQL Database"
    category = "databases"
    description = "Any SQLAlchemy database: PostgreSQL, MySQL, SQL Server, Oracle, SQLite ..."
    kinds = ("source", "target")
    params = _PARAMS
    driver_hint = ""

    def __init__(self, name: str, config: dict):
        TargetConnector.__init__(self, name, config)
        self._engine = None
        self._tables: dict[str, Any] = {}

    # ------------------------------------------------------------------ plumbing
    def _url(self) -> str:
        return str(self.get("url"))

    @property
    def engine(self):
        if self._engine is None:
            sa = _sa()
            try:
                self._engine = sa.create_engine(self._url(), future=True, pool_pre_ping=True)
            except Exception as exc:  # bad URL / missing driver
                raise ConnectorError(f"Cannot create database engine: {exc}"
                                 + (f" - install the driver: {self.driver_hint}" if self.driver_hint else "")) from None
        return self._engine

    def close(self) -> None:
        if self._engine is not None:
            self._engine.dispose()
            self._engine = None

    @property
    def schema(self) -> Optional[str]:
        name = self.get("schema")
        if not name:
            return None
        name = str(name).strip()
        if not name:
            return None
        cached = getattr(self, "_schema_resolved", None)
        if cached is not None and cached[0] == name:
            return cached[1]
        resolved = name
        try:
            sa = _sa()
            names = sa.inspect(self.engine).get_schema_names()
            if name not in names:
                match = [n for n in names if n.lower() == name.lower()]
                if len(match) == 1:
                    resolved = match[0]
        except Exception:
            pass
        self._schema_resolved = (name, resolved)
        return resolved

    def test(self) -> str:
        sa = _sa()
        try:
            with self.engine.connect() as conn:
                conn.execute(sa.text("SELECT 1"))
        except Exception as exc:
            raise ConnectorError(f"Cannot connect: {exc}") from None
        return f"Connected ({self.engine.dialect.name}), {len(self.list_objects())} table(s)/view(s)"

    def list_objects(self) -> list[str]:
        sa = _sa()
        try:
            insp = sa.inspect(self.engine)
            return sorted(set(insp.get_table_names(schema=self.schema))
                          | set(insp.get_view_names(schema=self.schema)))
        except Exception as exc:
            raise ConnectorError(f"Cannot list tables: {exc}") from None

    def _qualified(self, object_name: str) -> str:
        """Validate a table name against the real catalogue before it is put into SQL."""
        if object_name not in self.list_objects():
            raise ConnectorError(f"Table or view '{object_name}' not found in {self.name}")
        quote = self.engine.dialect.identifier_preparer.quote
        return f"{quote(self.schema)}.{quote(object_name)}" if self.schema else quote(object_name)

    # ------------------------------------------------------------------ source
    def open(self, object_name: str) -> SqlReader:
        is_query = bool(_QUERY.match(object_name))
        statement = clean_query(object_name) if is_query else f"SELECT * FROM {self._qualified(object_name)}"
        return SqlReader(self.engine, statement, "query" if is_query else object_name, False)

    # ------------------------------------------------------------------ metadata
    def _columns(self, object_name: str) -> list[dict]:
        sa = _sa()
        insp = sa.inspect(self.engine)
        try:
            cols = insp.get_columns(object_name, schema=self.schema)
            pk = set(insp.get_pk_constraint(object_name, schema=self.schema).get("constrained_columns") or [])
            unique = {c for u in insp.get_unique_constraints(object_name, schema=self.schema)
                      for c in (u.get("column_names") or []) if len(u.get("column_names") or []) == 1}
            unique |= {i["column_names"][0] for i in insp.get_indexes(object_name, schema=self.schema)
                       if i.get("unique") and len(i.get("column_names") or []) == 1}
        except Exception as exc:
            raise ConnectorError(f"Cannot read columns of '{object_name}': {exc}") from None
        out = []
        for c in cols:
            length = getattr(c["type"], "length", None)
            out.append({"name": c["name"], "type": str(c["type"]), "label": "",
                        "required": not c.get("nullable", True) and c.get("default") is None
                        and not c.get("autoincrement") and c["name"] not in pk,
                        "editable": True, "unique": c["name"] in pk or c["name"] in unique,
                        "max_length": length})
        return out

    def describe_object(self, object_name: str) -> list[dict]:
        if _QUERY.match(object_name):
            return [{"name": h, "type": "text", "required": False, "label": ""}
                    for h in self.open(object_name).headers]
        if object_name not in self.list_objects():
            return []                  # a new table: created by the first load, so no fields to check against yet
        return [{k: f[k] for k in ("name", "type", "required", "label")} for f in self._columns(object_name)]

    def get_object_metadata(self, object_name: str) -> dict:
        if object_name not in self.list_objects():
            return {"fields": []}
        return {"fields": self._columns(object_name)}

    # ------------------------------------------------------------------ target
    def _id_col(self, table=None) -> str:
        """Column that identifies a record in a target table. Read from the table's own primary key, so
        nobody has to type it in; an ``id_column`` left in an older saved connection still wins."""
        explicit = self.get("id_column")
        if explicit:
            return str(explicit)
        if table is not None:
            pk = [c.name for c in table.primary_key.columns]
            if len(pk) == 1:
                return pk[0]
        return "id"

    def _table(self, object_name: str, sample: Optional[dict] = None):
        sa = _sa()
        if object_name in self._tables:
            return self._tables[object_name]
        if not _IDENT.match(object_name):
            raise ConnectorError(f"Invalid table name '{object_name}'")
        meta = sa.MetaData()
        if object_name not in self.list_objects():
            if not sample:
                raise ConnectorError(f"Table '{object_name}' does not exist in {self.name}. It is created "
                                     f"automatically by a 'create' or 'upsert' load")
            id_col = self._id_col()
            columns = [sa.Column(id_col, sa.String(64), primary_key=True)] + [
                sa.Column(k, sa.Text) for k in sample if k != id_col and _IDENT.match(k)]
            sa.Table(object_name, meta, *columns, schema=self.schema)
            meta.create_all(self.engine)
            log.info("Created table %s in %s (it did not exist): %d text columns, primary key %s",
                     object_name, self.name, len(columns), id_col)
        table = sa.Table(object_name, meta, schema=self.schema, autoload_with=self.engine)
        self._tables[object_name] = table
        return table

    def write_records(self, object_name: str, records: list[dict], operation: str,
                      id_param: Optional[str] = None) -> list[dict]:
        sa = _sa()
        table = self._table(object_name, records[0] if records and operation != "update" else None)
        id_col = self._id_col(table)
        known = set(table.c.keys())
        results = []
        for rec in records:
            self.calls_made += 1
            values = {k: v for k, v in rec.items() if k in known}
            unknown = sorted(set(rec) - known - {"id"})
            if unknown:
                results.append(failure(f"unknown column(s) {unknown} on {object_name}",
                                       "INVALID_FIELD", unknown[0]))
                continue
            try:
                with self.engine.begin() as conn:
                    results.append(self._write_one(conn, table, values, rec, operation, id_param, id_col))
            except Exception as exc:
                results.append(failure(str(getattr(exc, "orig", exc)), "DB_ERROR"))
        return results

    def _write_one(self, conn, table, values: dict, rec: dict, operation: str,
                   id_param: Optional[str], id_col: str) -> dict:
        sa = _sa()
        pk_col = table.c[id_col] if id_col in table.c else None
        if operation == "update":
            rid = rec.get("id", rec.get(id_col))
            if pk_col is None or rid in (None, ""):
                return failure("update needs a record id", "MISSING_ID")
            changes = {k: v for k, v in values.items() if k != id_col}
            res = conn.execute(sa.update(table).where(pk_col == rid).values(**changes)) if changes else None
            if res is not None and res.rowcount == 0:
                return failure(f"no row with {id_col} = {rid}", "NOT_FOUND")
            return {"responseStatus": "SUCCESS", "data": {"id": str(rid)}}
        if operation == "upsert" and id_param and id_param in table.c:
            found = conn.execute(sa.select(pk_col if pk_col is not None else table.c[id_param])
                                 .where(table.c[id_param] == values.get(id_param))).first()
            if found is not None:
                changes = {k: v for k, v in values.items() if k != id_param}
                if changes:
                    conn.execute(sa.update(table).where(table.c[id_param] == values.get(id_param))
                                 .values(**changes))
                return {"responseStatus": "SUCCESS", "data": {"id": str(found[0])}}
        res = conn.execute(sa.insert(table).values(**values))
        pk = res.inserted_primary_key[0] if res.inserted_primary_key else None
        rid = pk if pk is not None else values.get(id_param or id_col)
        return {"responseStatus": "SUCCESS", "data": {"id": "" if rid is None else str(rid)}}

    def get_record(self, object_name: str, record_id: str) -> dict:
        sa = _sa()
        table = self._table(object_name)
        id_col = self._id_col(table)
        with self.engine.connect() as conn:
            row = conn.execute(sa.select(table).where(table.c[id_col] == record_id)).mappings().first()
        return {k: v for k, v in (row or {}).items()}

    def count_records(self, object_name: str) -> Optional[int]:
        sa = _sa()
        with self.engine.connect() as conn:
            return int(conn.execute(sa.select(sa.func.count()).select_from(self._table(object_name))).scalar() or 0)


def _quote_part(value: Any) -> str:
    from urllib.parse import quote
    return quote(str(value), safe="")


@register_connector
class SnowflakeConnector(SqlConnector):
    type = "snowflake"
    driver_hint = "pip install snowflake-sqlalchemy"
    label = "Snowflake"
    category = "databases"
    description = "Snowflake tables and views (source, target, staging). Needs: pip install snowflake-sqlalchemy"
    kinds = ("source", "target")
    params = [
        param("account", "Account Identifier", required=True, help="e.g. xy12345.eu-west-1  (orgname-account also works)"),
        param("user", "User", required=True),
        param("password", "Password", "password", required=True),
        param("warehouse", "Warehouse", required=True),
        param("database", "Database", required=True),
        param("schema", "Schema", default="PUBLIC"),
        param("role", "Role", help="Optional"),
    ]

    def _url(self) -> str:
        q = f"?warehouse={_quote_part(self.get('warehouse'))}"
        if self.get("role"):
            q += f"&role={_quote_part(self.get('role'))}"
        return (f"snowflake://{_quote_part(self.get('user'))}:{_quote_part(self.get('password'))}"
                f"@{_quote_part(self.get('account'))}/{_quote_part(self.get('database'))}"
                f"/{_quote_part(self.get('schema', 'PUBLIC'))}{q}")


@register_connector
class DatabricksConnector(SqlConnector):
    type = "databricks"
    driver_hint = "pip install databricks-sql-connector"
    label = "Databricks"
    category = "databases"
    description = "Databricks SQL warehouse tables (source, target, staging). Needs: pip install databricks-sql-connector"
    kinds = ("source", "target")
    params = [
        param("host", "Server Hostname", required=True, help="e.g. adb-1234567890.12.azuredatabricks.net"),
        param("http_path", "HTTP Path", required=True, help="SQL warehouse > Connection details > HTTP path"),
        param("token", "Personal Access Token", "password", required=True),
        param("catalog", "Catalog", default="main"),
        param("schema", "Schema", default="default"),
    ]

    def _url(self) -> str:
        host = re.sub(r"^https?://", "", str(self.get("host"))).strip("/")
        return (f"databricks://token:{_quote_part(self.get('token'))}@{host}"
                f"?http_path={_quote_part(self.get('http_path'))}&catalog={_quote_part(self.get('catalog', 'main'))}"
                f"&schema={_quote_part(self.get('schema', 'default'))}")
