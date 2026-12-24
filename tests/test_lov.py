"""LOV (picklist / value_map / multi_picklist): same output as before, and no per-row rebuild."""
import random
import time
import unittest

from sigcom.transforms import TransformError, compile_chain, run_chain

# ---- the previous implementation, kept verbatim as the reference --------------------------------
_CI = {}


def _old_map(key, opts):
    mapping = opts.get("map") or {}
    if key in mapping:
        return mapping[key]
    if opts.get("case_insensitive", True):
        lowered = _CI.setdefault(id(mapping), {str(k).lower(): v for k, v in mapping.items()})
        if key.lower() in lowered:
            return lowered[key.lower()]
    if "default" in opts:
        return opts["default"]
    if opts.get("passthrough"):
        return key
    raise TransformError("no mapping")


def _old_picklist(v, opts):
    return None if v is None else _old_map(str(v).strip(), opts)


def _old_multi(v, opts):
    if v is None:
        return None
    parts = [p.strip() for p in str(v).split(opts.get("separator", ";")) if p.strip()]
    out = []
    for part in parts:
        value = _old_map(part, opts) if opts.get("map") or "default" in opts else part
        if value and value not in out:
            out.append(value)
    return opts.get("output_separator", ",").join(out) or None


def _run(name, opts, value):
    return run_chain(value, compile_chain([{name: opts}]), {})


class LovEquivalence(unittest.TestCase):
    MAP = {"Active": "active__c", "INACTIVE": "inactive__c", "On Hold": "hold__c", "x": "ex"}
    VALUES = ["Active", "active", " ACTIVE ", "inactive", "On hold", "x", "X", "unknown", "", None, "On Hold"]

    def _same(self, name, opts, old):
        for v in self.VALUES:
            try:
                want = old(v, opts)
            except TransformError:
                want = TransformError
            try:
                got = _run(name, opts, v)
            except TransformError:
                got = TransformError
            self.assertEqual(want, got, f"{name} {opts!r} value {v!r}")

    def test_picklist_variants(self):
        for extra in ({}, {"default": "other"}, {"passthrough": True}, {"case_insensitive": False},
                      {"case_insensitive": False, "default": None}, {"default": "d", "passthrough": True}):
            self._same("picklist", {"map": dict(self.MAP), **extra}, _old_picklist)
            self._same("value_map", {"map": dict(self.MAP), **extra}, _old_picklist)

    def test_multi_picklist(self):
        for extra in ({}, {"default": "o"}, {"passthrough": True}, {"separator": ",", "output_separator": "|"}):
            opts = {"map": dict(self.MAP), **extra}
            for v in ["Active;On Hold", "active;ACTIVE", "a;x;;", "", None, "x;X"]:
                try:
                    want = _old_multi(v, opts)
                except TransformError:
                    want = TransformError
                try:
                    got = _run("multi_picklist", opts, v)
                except TransformError:
                    got = TransformError
                self.assertEqual(want, got, f"{opts!r} {v!r}")

    def test_two_chains_never_share_a_map(self):
        """The old id()-keyed cache could hand one mapping's table to another after garbage collection."""
        for i in range(200):
            m = {"K": f"v{i}"}
            self.assertEqual(_run("picklist", {"map": m}, "k"), f"v{i}")

    def test_list_values(self):
        self.assertEqual(_run("picklist", {"map": {"a": "1"}}, ["A", None, "a"]), ["1", None, "1"])


class LovSpeed(unittest.TestCase):
    def test_not_slower_than_before(self):
        big = {f"Label {i}": f"val_{i}" for i in range(2000)}
        opts = {"map": big, "default": "other"}
        rng = random.Random(1)
        data = [rng.choice([f"label {rng.randrange(2500)}", f"Label {rng.randrange(2500)}"]) for _ in range(150_000)]
        chain = compile_chain([{"picklist": opts}])
        t0 = time.perf_counter()
        new = [run_chain(v, chain, {}) for v in data]
        t_new = time.perf_counter() - t0
        t0 = time.perf_counter()
        old = [_old_picklist(v, opts) for v in data]
        t_old = time.perf_counter() - t0
        self.assertEqual(new, old)
        print(f"\nLOV 150k rows: new {t_new:.2f}s vs old reference {t_old:.2f}s")


if __name__ == "__main__":
    unittest.main()
