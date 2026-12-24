"""Vault connector: file staging + Vault Loader, API-call reduction and burst-limit handling (no network)."""
import json
import threading
import time
import unittest
from unittest import mock

from sigcom.connectors.vault import VaultConnector
from sigcom.errors import ConfigError


class FakeResp:
    def __init__(self, body, status=200, headers=None):
        self._b, self.status_code, self.headers = body, status, headers or {"Content-Type": "application/json"}
        self.text = json.dumps(body)

    def json(self):
        return self._b


class FakeSession:
    def __init__(self, handler):
        self.handler, self.calls, self.lock = handler, [], threading.Lock()

    def request(self, method, url, **kw):
        with self.lock:
            self.calls.append((method, url, kw))
        return self.handler(method, url, kw)

    post = lambda self, url, **kw: self.request("POST", url, **kw)


def make(cfg, handler):
    c = VaultConnector("v", cfg)
    c.http = FakeSession(handler)
    return c


PROD = {"dns": "acme.veevavault.com", "api_token": "prod-token"}
def loader_handler(log_ok=None, log_bad=None, status="SUCCESS"):
    """Fake Vault for the file staging + Loader path."""
    def h(method, url, kw):
        if "/services/file_staging/items" in url:
            return FakeResp({"responseStatus": "SUCCESS"})
        if url.endswith("/services/loader/load"):
            return FakeResp({"responseStatus": "SUCCESS", "job_id": 77, "tasks": [{"task_id": "1"}]})
        if "/services/jobs/77" in url:
            return FakeResp({"responseStatus": "SUCCESS", "data": {"status": status}})
        if url.endswith("/successlog") or url.endswith("/failurelog"):
            text = log_ok if url.endswith("/successlog") else log_bad
            r = FakeResp({}, headers={"Content-Type": "text/csv"}); r.text = text or ""
            return r
        return FakeResp({"responseStatus": "SUCCESS", "data": [{"responseStatus": "SUCCESS", "data": {"id": "X"}}]})
    return h


class LoadMethod(unittest.TestCase):
    def test_file_staging_is_the_default(self):
        c = make(PROD, loader_handler())
        self.assertEqual(c.load_method, "file_staging")
        self.assertTrue(c.bulk_mode)

    def test_old_bulk_checkbox_is_honoured(self):
        self.assertEqual(make({**PROD, "bulk": False}, loader_handler()).load_method, "direct_api")
        self.assertEqual(make({**PROD, "bulk": True}, loader_handler()).load_method, "file_staging")
        self.assertEqual(make({**PROD, "bulk": True, "load_method": "direct_api"}, loader_handler()).load_method, "direct_api")

    def test_unknown_load_method_is_refused(self):
        with self.assertRaises(ConfigError):
            VaultConnector("v", {**PROD, "load_method": "ftp"})

    def test_batch_goes_through_the_staging_server_then_loader(self):
        c = make({**PROD, "no_triggers": True}, loader_handler("rowId,id\n1,V1\n", "rowId,errorMessage\n2,bad name\n"))
        res = c.write_records("product__v", [{"name__v": "a"}, {"name__v": ""}], "create")
        self.assertEqual([r["responseStatus"] for r in res], ["SUCCESS", "FAILURE"])
        self.assertEqual(res[0]["data"]["id"], "V1")
        up = c.http.calls[0]
        self.assertEqual((up[0], up[1].rsplit("/api/v25.3", 1)[1]), ("POST", "/services/file_staging/items"))
        path = up[2]["data"]["path"]
        self.assertTrue(path.startswith("/smw/product__v/") and path.endswith(".csv"))
        self.assertTrue(up[2]["files"]["file"][1].decode().startswith("name__v\na\n"))
        load = next(k for m, u, k in c.http.calls if u.endswith("/services/loader/load"))
        spec = load["json"][0]
        self.assertEqual((spec["file"], spec["object"], spec["action"]), (path, "product__v", "create"))
        self.assertTrue(spec["recordmigrationmode"] and spec["notriggers"])
        self.assertFalse(any(m == "DELETE" for m, *_ in c.http.calls))          # kept as an audit trail by default

    def test_staged_file_removed_when_not_kept(self):
        c = make({**PROD, "keep_staged_files": False, "staging_folder": "migr/run1/"}, loader_handler("rowId,id\n1,V1\n"))
        c.write_records("product__v", [{"name__v": "a"}], "create")
        dels = [u for m, u, k in c.http.calls if m == "DELETE"]
        self.assertEqual(len(dels), 1)
        self.assertIn("/services/file_staging/items/migr/run1/product__v/", dels[0])

    def test_oversized_batch_is_split_into_several_staged_files(self):
        from sigcom.connectors import vault
        c = make(PROD, loader_handler())
        with mock.patch.object(vault, "STAGING_UPLOAD_LIMIT", 20):
            c.write_records("product__v", [{"name__v": f"name {i}"} for i in range(4)], "create")
        self.assertEqual(sum(1 for m, u, k in c.http.calls if u.endswith("/services/file_staging/items")), 4)

    def test_direct_api_skips_the_staging_server(self):
        c = make({**PROD, "load_method": "direct_api"}, loader_handler())
        c.write_records("product__v", [{"name__v": "a"}], "create")
        self.assertFalse(any("file_staging" in u for m, u, k in c.http.calls))

    def test_dns_is_required(self):
        with self.assertRaises(ConfigError):
            VaultConnector("v", {"api_token": "x"})


class FewerCalls(unittest.TestCase):
    def test_readback_batches_ids_into_few_queries(self):
        ids = [f"{i:06d}" for i in range(1, 251)]

        def handler(method, url, kw):
            q = kw["data"]["q"]
            wanted = [x.strip(" '") for x in q.split("IN (")[1].rstrip(")").split(",")]
            return FakeResp({"responseStatus": "SUCCESS", "data": [{"id": i, "name__v": f"n{i}"} for i in wanted],
                             "responseDetails": {}})
        c = make(PROD, handler)
        got = c.get_records("product__v", ids, ["name__v"])
        self.assertEqual(len(got), 250)
        self.assertEqual(got["000042"]["name__v"], "n000042")
        self.assertEqual(len(c.http.calls), 3)                    # 250 ids -> 3 calls instead of 250

    def test_readback_falls_back_to_single_reads_when_a_query_is_refused(self):
        def handler(method, url, kw):
            if url.endswith("/query"):
                return FakeResp({"responseStatus": "FAILURE", "errors": [{"type": "INVALID_DATA", "message": "bad field"}]})
            rid = url.rsplit("/", 1)[1]
            return FakeResp({"responseStatus": "SUCCESS", "data": {"id": rid, "name__v": "x"}})
        c = make(PROD, handler)
        got = c.get_records("product__v", ["a1", "a2"], ["nope__v"])
        self.assertEqual(sorted(got), ["a1", "a2"])

    def test_metadata_is_fetched_once_per_object(self):
        c = make(PROD, lambda *a: FakeResp({"responseStatus": "SUCCESS", "object": {"fields": [{"name": "name__v"}]}}))
        for _ in range(5):
            c.get_object_metadata("product__v")
        self.assertEqual(len(c.http.calls), 1)


class BurstLimit(unittest.TestCase):
    def test_low_burst_budget_pauses_all_workers_once(self):
        low = {"Content-Type": "application/json", "X-VaultAPI-BurstLimitRemaining": "3", "X-VaultAPI-BurstLimitTotal": "2000"}
        ok = {"Content-Type": "application/json", "X-VaultAPI-BurstLimitRemaining": "1900"}
        replies = iter([low])        # the budget is low once; it has recovered by the time the pause ends
        c = make({**PROD, "burst_limit_threshold": 50, "burst_pause_seconds": 1},
                 lambda *a: FakeResp({"responseStatus": "SUCCESS", "data": []}, headers=next(replies, ok)))
        c._request("GET", "/x")                                     # sets the shared pause
        t0 = time.monotonic()
        threads = [threading.Thread(target=c._request, args=("GET", "/x")) for _ in range(4)]
        [t.start() for t in threads]; [t.join() for t in threads]
        took = time.monotonic() - t0
        # all four workers waited for the SAME ~1s pause; they did not each sleep a full pause
        self.assertGreaterEqual(took, 0.8)
        self.assertLess(took, 2.0)

    def test_replies_in_flight_do_not_extend_a_running_pause(self):
        c = make({**PROD, "burst_pause_seconds": 2}, lambda *a: FakeResp({"responseStatus": "SUCCESS", "data": []}))
        c._pause_all(2, "first")
        first = c._pause_until
        time.sleep(0.2)
        c._pause_all(2, "late reply")
        self.assertEqual(c._pause_until, first)

    def test_http_429_honours_retry_after(self):
        seq = iter([FakeResp({}, 429, {"Retry-After": "1", "Content-Type": "application/json"}),
                    FakeResp({"responseStatus": "SUCCESS", "data": []})])
        c = make(PROD, lambda *a: next(seq))
        t0 = time.monotonic()
        c._request("GET", "/x")
        self.assertGreaterEqual(time.monotonic() - t0, 0.9)
        self.assertEqual(len(c.http.calls), 2)

    def test_per_second_cap_applies_to_every_call(self):
        c = make({**PROD, "max_calls_per_sec": 10}, lambda *a: FakeResp({"responseStatus": "SUCCESS", "data": []}))
        t0 = time.monotonic()
        for _ in range(6):
            c._request("GET", "/x")
        self.assertGreaterEqual(time.monotonic() - t0, 0.45)       # 6 calls at 10/s need >= ~0.5s


if __name__ == "__main__":
    unittest.main()
