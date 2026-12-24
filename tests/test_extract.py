"""Flat-file connector, query extraction, field selection and extraction filters (SQLite, no network)."""
import gzip
import os
import sqlite3
import tempfile
import unittest
from pathlib import Path

from sigcom.connectors import build_connector
from sigcom.connectors.sql import clean_query
from sigcom.errors import ConfigError, ConnectorError
from sigcom.staging import extract_to_table, open_extract_reader


def rows_of(reader):
    return [r for _, r, _ in reader.rows()]


class FlatFiles(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def conn(self, **cfg):
        return build_connector("ff", "flatfile", {"path": str(self.dir), **cfg})

    def test_pipe_delimited_txt_autodetected(self):
        (self.dir / "cust.txt").write_text("id|name|city\n1|Ann|Paris\n2|Bob|Rome\n")
        c = self.conn()
        self.assertEqual(c.list_objects(), ["@files", "cust.txt"])
        r = c.open("cust.txt")
        self.assertEqual(r.headers, ["id", "name", "city"])
        self.assertEqual(rows_of(r)[1], {"id": "2", "name": "Bob", "city": "Rome"})

    def test_each_delimiter_autodetected(self):
        for ext, d in (("csv", ","), ("tsv", "\t"), ("dat", ";"), ("psv", "|")):
            (self.dir / f"f.{ext}").write_text(f"a{d}b{d}c\n1{d}2{d}3\n")
            self.assertEqual(rows_of(self.conn().open(f"f.{ext}")), [{"a": "1", "b": "2", "c": "3"}], ext)

    def test_commas_inside_quotes_do_not_confuse_detection(self):
        (self.dir / "q.txt").write_text('id|note\n1|"a, b, c"\n2|"x, y"\n')
        self.assertEqual(rows_of(self.conn().open("q.txt"))[0]["note"], "a, b, c")

    def test_no_header_banner_and_comments(self):
        (self.dir / "n.dat").write_text("EXPORT 2026-12-24\n# comment\n1;Ann\n2;Bob\n")
        r = self.conn(has_header=False, skip_rows=1, comment_prefix="#", column_names="id,name").open("n.dat")
        self.assertEqual(r.headers, ["id", "name"])
        self.assertEqual([x["name"] for x in rows_of(r)], ["Ann", "Bob"])

    def test_no_header_default_names(self):
        (self.dir / "n.txt").write_text("1,Ann\n2,Bob\n")
        self.assertEqual(self.conn(has_header=False).open("n.txt").headers, ["col1", "col2"])

    def test_fixed_width(self):
        (self.dir / "fw.txt").write_text("000001Ann Lee   Paris     \n000002Bob Ray   Rome      \n")
        r = self.conn(fixed_width="id:1-6, name:7-16, city:17-26", has_header=False).open("fw.txt")
        self.assertEqual(rows_of(r)[1], {"id": "000002", "name": "Bob Ray", "city": "Rome"})
        r2 = self.conn(fixed_width="id:6, name:10, city:10", has_header=False).open("fw.txt")
        self.assertEqual(rows_of(r2)[0]["city"], "Paris")

    def test_bad_fixed_width_spec_is_refused_when_saving(self):
        with self.assertRaises(ConfigError):
            self.conn(fixed_width="id=1-6")

    def test_gzip(self):
        with gzip.open(self.dir / "z.csv.gz", "wt") as f:
            f.write("a,b\n1,2\n")
        c = self.conn()
        self.assertIn("z.csv.gz", c.list_objects())
        self.assertEqual(rows_of(c.open("z.csv.gz")), [{"a": "1", "b": "2"}])

    def test_duplicate_and_blank_headers_are_made_unique(self):
        (self.dir / "d.csv").write_text("a,a,,b\n1,2,3,4\n")
        self.assertEqual(self.conn().open("d.csv").headers, ["a", "a_2", "col3", "b"])

    def test_long_rows_are_reported_short_rows_padded(self):
        (self.dir / "r.csv").write_text("a,b\n1,2,3\n4\n")
        out = list(self.conn().open("r.csv").rows())
        self.assertIsNotNone(out[0][2])
        self.assertEqual(out[1][1], {"a": "4", "b": None})

    def test_wrong_encoding_gives_a_helpful_message(self):
        (self.dir / "e.txt").write_bytes("a,b\n\xe9,2\n".encode("latin-1"))
        with self.assertRaises(ConnectorError) as cm:
            list(self.conn(encoding="utf-8").open("e.txt").rows())
        self.assertIn("Encoding", str(cm.exception))

    def test_path_traversal_is_refused(self):
        with self.assertRaises(Exception):
            self.conn().open("../outside.txt")

    def test_only_listed_extensions(self):
        (self.dir / "a.csv").write_text("x\n1\n"); (self.dir / "b.exe").write_text("x")
        self.assertEqual(self.conn().list_objects(), ["@files", "a.csv"])


class FilesAsTarget(unittest.TestCase):
    """The one file connection type also writes result files (what the old CSV type did)."""
    def test_write_then_read_back(self):
        with tempfile.TemporaryDirectory() as d:
            c = build_connector("f", "flatfile", {"path": d})
            self.assertIn("target", c.kinds)
            res = c.write_records("account", [{"id": "1", "name": "Acme"}, {"id": "2", "name": "Beta"}], "create")
            self.assertEqual([r["responseStatus"] for r in res], ["SUCCESS", "SUCCESS"])
            self.assertTrue((Path(d) / "account.csv").is_file())
            c.write_records("account", [{"id": "2", "name": "Beta 2"}], "update")
            again = build_connector("f2", "flatfile", {"path": d})
            self.assertEqual(rows_of(again.open("account.csv"))[1]["name"], "Beta 2")
            self.assertEqual(again.count_records("account"), 2)
            with self.assertRaises(ConnectorError):
                c._file("../escape.csv", must_exist=False)

    def test_old_csv_connections_still_work_but_are_not_offered(self):
        from sigcom.connectors import connector_catalog
        cat = {c["type"]: c for c in connector_catalog()}
        self.assertTrue(cat["csv"]["hidden"])
        self.assertFalse(cat["flatfile"]["hidden"])
        with tempfile.TemporaryDirectory() as d:
            build_connector("c", "csv", {"path": d}).write_records("x", [{"id": "1"}], "create")


class ExtractFilters(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        d = Path(self.tmp.name)
        self.src = str(d / "src.db")
        db = sqlite3.connect(self.src)
        db.execute("CREATE TABLE acct(id INTEGER, name TEXT, country TEXT, revenue REAL, note TEXT)")
        db.executemany("INSERT INTO acct VALUES(?,?,?,?,?)", [
            (1, "Acme", "US", 100.5, "vip"), (2, "Globex", "UK", 50, None), (3, "Initech", "us", 75, "50%_off"),
            (4, "Umbrella", "DE", 9000, ""), (5, " Hooli ", "US", 10, "x")])
        db.commit(); db.close()
        self.stg = str(d / "stg.db")
        self.s = build_connector("s", "sql", {"url": f"sqlite:///{self.src}"})
        self.t = build_connector("t", "sql", {"url": f"sqlite:///{self.stg}"})

    def tearDown(self):
        self.s.close(); self.t.close(); self.tmp.cleanup()

    def extract(self, obj, columns=None, filters=None, **kw):
        reader, left = open_extract_reader(self.s, obj, columns, filters)
        res = extract_to_table(reader, self.t, "stg_t", columns=columns, filters=left, **kw)
        db = sqlite3.connect(self.stg)
        cols = [c[1] for c in db.execute("pragma table_info(stg_t)")]
        data = db.execute("select * from stg_t order by _row_id").fetchall()
        db.close()
        return res, cols, data, left

    def test_fields_only_extracts_only_those_columns(self):
        res, cols, data, _ = self.extract("acct", columns=["id", "name"])
        self.assertEqual(res["columns"], ["id", "name"])
        self.assertNotIn("country", cols)
        self.assertEqual(res["rows"], 5)

    def test_columns_are_pushed_into_the_source_query(self):
        reader, _ = open_extract_reader(self.s, "acct", ["id", "name"], None)
        stmt, _b = reader._query()
        self.assertIn("SELECT id, name FROM", str(stmt)); self.assertNotIn("revenue", str(stmt))
        self.assertEqual(set(rows_of(reader)[0]), {"id", "name"})

    def test_filter_is_pushed_down_to_the_database(self):
        reader, left = open_extract_reader(self.s, "acct", None, [{"field": "country", "op": "equals", "value": "us"}])
        self.assertEqual(left, [])                              # nothing left to filter in Python
        self.assertEqual([r["name"] for r in rows_of(reader)], ["Acme", "Initech", " Hooli "])   # case-insensitive, like mappings

    def test_pushdown_and_client_side_give_identical_results(self):
        from sigcom.transformer import passes_filters
        allrows = rows_of(self.s.open("acct"))
        cases = [{"field": "country", "op": "in", "values": ["us", "de"]}, {"field": "country", "op": "not_equals", "value": "US"},
                 {"field": "note", "op": "is_blank"}, {"field": "note", "op": "not_blank"},
                 {"field": "name", "op": "contains", "value": "ho"}, {"field": "name", "op": "starts_with", "value": "ac"},
                 {"field": "name", "op": "ends_with", "value": "ex"}, {"field": "name", "op": "not_contains", "value": "e"},
                 {"field": "note", "op": "contains", "value": "%_"}]          # LIKE wildcards are matched literally
        for f in cases:
            reader, left = open_extract_reader(self.s, "acct", None, [f])
            self.assertEqual(left, [], f)
            pushed = [r["id"] for r in rows_of(reader)]
            local = [r["id"] for r in allrows if passes_filters(r, [f])]
            self.assertEqual(pushed, local, f)

    def test_numeric_columns_are_filtered_while_reading_not_in_sql(self):
        reader, left = open_extract_reader(self.s, "acct", None, [{"field": "revenue", "op": "gt", "value": "60"}])
        self.assertEqual(len(left), 1)
        res, _, data, _ = self.extract("acct", filters=[{"field": "revenue", "op": "gt", "value": "60"}])
        self.assertEqual(res["rows"], 3); self.assertEqual(res["filtered_out"], 2)

    def test_filter_on_a_column_that_is_not_extracted_still_works(self):
        res, cols, data, _ = self.extract("acct", columns=["id", "name"], filters=[{"field": "revenue", "op": "gt", "value": "60"}])
        self.assertEqual(res["columns"], ["id", "name"]); self.assertEqual(res["rows"], 3)

    def test_custom_query_with_trailing_semicolon_and_filter(self):
        q = "SELECT id, name FROM acct WHERE revenue >= 75 ;"
        res, cols, data, _ = self.extract(q, filters=[{"field": "name", "op": "not_equals", "value": "Umbrella"}])
        self.assertEqual([d[3] for d in data], ["Acme", "Initech"])     # _row_id, _extract_status, id, name

    def test_query_with_colons_and_aliases(self):
        res, *_ = self.extract("SELECT id, name, CAST(revenue AS TEXT) AS rev, 'a:b' AS lbl FROM acct", filters=[{"field": "id", "op": "equals", "value": "1"}])
        self.assertEqual(res["rows"], 1)

    def test_several_statements_are_refused(self):
        with self.assertRaises(ConnectorError):
            clean_query("SELECT 1; DROP TABLE acct")
        self.assertEqual(clean_query("SELECT ';' AS x;"), "SELECT ';' AS x")     # a ';' inside a literal is fine
        with self.assertRaises(ConnectorError):
            self.s.open("SELECT 1; DELETE FROM acct")

    def test_unknown_filter_column_and_operator_are_refused(self):
        with self.assertRaises(ConnectorError):
            open_extract_reader(self.s, "acct", None, [{"field": "nope", "op": "equals", "value": "1"}])
        with self.assertRaises(ConnectorError):
            open_extract_reader(self.s, "acct", None, [{"field": "id", "op": "equal", "value": "1"}])

    def test_filter_without_value_is_refused(self):
        with self.assertRaises(ConnectorError):
            open_extract_reader(self.s, "acct", None, [{"field": "id", "op": "equals", "value": ""}])

    def test_flat_file_filters_run_while_reading(self):
        d = Path(self.tmp.name)
        (d / "c.txt").write_text("id|country\n1|US\n2|UK\n3|us\n")
        ff = build_connector("ff", "flatfile", {"path": str(d)})
        reader, left = open_extract_reader(ff, "c.txt", ["id"], [{"field": "country", "op": "equals", "value": "US"}])
        res = extract_to_table(reader, self.t, "stg_ff", columns=["id"], filters=left)
        self.assertEqual((res["rows"], res["filtered_out"]), (2, 1))


if __name__ == "__main__":
    unittest.main()
