"""Tests automatiques de cohérence. Exécution :  python -m unittest discover -s tests -v   (ou : pytest tests)

Un petit jeu de données est généré une fois pour toute la classe (300-800 sessions, quelques secondes).
"""
import hashlib
import json
import random
import shutil
import sys
import tempfile
import unittest
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from src.catalog import Catalog  # noqa: E402
from src.config import load_config  # noqa: E402
from src.event_schema import EVENT_NAMES, FIELD_NAMES  # noqa: E402
from src.generator import generate  # noqa: E402
from src.scenarios import SCENARIO_IDS  # noqa: E402
from src.sinks import pyarrow_available  # noqa: E402
from src.validators import Validator, run_quality_checks  # noqa: E402


def make_dataset(tmp: Path, **over):
    ov = {"n_sessions": 800, "output.parquet": False, "output.validate_after_generation": False}
    ov.update(over)
    cfg = load_config(None, ov)
    generate(cfg, tmp, log=lambda *a: None)
    return cfg


def read_events(tmp: Path):
    with open(tmp / "raw" / "events.jsonl", encoding="utf-8") as fh:
        return [json.loads(l) for l in fh]


class TestGeneratedDataset(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = Path(tempfile.mkdtemp(prefix="synth_ux_"))
        cls.cfg = make_dataset(cls.tmp)
        cls.report = run_quality_checks(cls.tmp)
        cls.events = read_events(cls.tmp)

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def test_quality_report_has_no_accidental_error(self):
        failing = [(c["id"], c.get("examples")) for c in self.report["checks"] if c["accidental_errors"]]
        self.assertEqual(failing, [])
        self.assertEqual(self.report["summary"]["status"], "PASS")

    def test_all_checks_present(self):
        ids = [c["id"] for c in self.report["checks"]]
        self.assertEqual(ids, [f"C{i:02d}" for i in range(1, 18)])

    def test_schema_fields_and_events(self):
        for e in self.events[:2000]:
            self.assertEqual(list(e)[:-1], FIELD_NAMES)
            self.assertIn(e["event_name"], EVENT_NAMES)
        self.assertLessEqual(set(Counter(e["event_name"] for e in self.events)), set(EVENT_NAMES))

    def test_all_scenarios_and_event_types_appear(self):
        truth = (self.tmp / "reference" / "ground_truth_sessions.csv").read_text(encoding="utf-8").splitlines()[1:]
        self.assertEqual({r.split(",")[1] for r in truth}, set(SCENARIO_IDS))
        self.assertEqual(set(Counter(e["event_name"] for e in self.events)), set(EVENT_NAMES))

    def test_no_ground_truth_in_event_stream(self):
        raw = (self.tmp / "raw" / "events.jsonl").read_text(encoding="utf-8")
        for token in ("scenario", "expected_", "primary_issue", "ground_truth", "S2_SEARCH", "issue_stage"):
            self.assertNotIn(token, raw)

    def test_duplicates_are_only_the_declared_ones(self):
        ids = Counter(e["event_id"] for e in self.events)
        dup_ids = {i for i, c in ids.items() if c > 1}
        declared = set()
        with open(self.tmp / "reference" / "delivery_anomalies.csv", encoding="utf-8") as fh:
            for line in fh.read().splitlines()[1:]:
                eid, _sid, kind, _d = line.split(",")
                if kind == "duplicate_retry":
                    declared.add(eid)
        self.assertEqual(dup_ids, declared)

    def test_timestamps_utc_ms_and_collector_after_event(self):
        for e in self.events[:5000]:
            for k in ("event_timestamp", "collector_timestamp"):
                self.assertRegex(e[k], r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$")
            self.assertGreaterEqual(e["collector_timestamp"], e["event_timestamp"])   # ISO UTC : ordre lexical = ordre chronologique

    def test_stream_is_ordered_by_reception_but_has_out_of_order_events(self):
        cts = [e["collector_timestamp"] for e in self.events]
        self.assertEqual(cts, sorted(cts))
        ets = [e["event_timestamp"] for e in self.events]
        self.assertNotEqual(ets, sorted(ets), "le désordre de réception volontaire devrait exister")

    def test_purchase_matches_cart_and_checkout(self):
        by_session = {}
        for e in self.events:
            by_session.setdefault(e["session_id"], {})[e["event_id"]] = e
        n = 0
        for evs in by_session.values():
            seq = sorted(evs.values(), key=lambda e: e["event_index"])
            names = [e["event_name"] for e in seq]
            if "purchase" in names:
                n += 1
                self.assertLess(names.index("begin_checkout"), names.index("add_shipping_info"))
                self.assertLess(names.index("add_shipping_info"), names.index("add_payment_info"))
                self.assertEqual(names[-1], "purchase")
                p = seq[-1]["properties"]
                self.assertEqual(p["total_amount"], p["value"] + p["shipping"])
                self.assertEqual(p["value"], sum(i["price"] * i["quantity"] for i in p["items"]))
        self.assertGreater(n, 100)

    def test_identified_and_anonymous_events_exist(self):
        self.assertTrue(any(e["user_id"] for e in self.events))
        self.assertTrue(any(e["user_id"] is None for e in self.events))
        self.assertTrue(any(not e["consent_analytics"] for e in self.events))

    def test_multi_session_users_and_platform_diversity(self):
        sess = Counter()
        for e in self.events:
            if e["event_name"] == "session_start" and e["consent_analytics"]:
                sess[e["distinct_id"]] += 1
        self.assertTrue(any(c >= 2 for c in sess.values()))
        self.assertEqual({e["platform"] for e in self.events}, {"web", "android", "ios"})

    def test_no_pii_like_values(self):
        raw = (self.tmp / "raw" / "events.jsonl").read_text(encoding="utf-8")
        self.assertNotRegex(raw, r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")


class TestReproducibilityAndConfig(unittest.TestCase):
    def sha(self, **over):
        tmp = Path(tempfile.mkdtemp(prefix="synth_ux_"))
        try:
            make_dataset(tmp, n_sessions=300, **over)
            return hashlib.sha256((tmp / "raw" / "events.jsonl").read_bytes()).hexdigest()
        finally:
            shutil.rmtree(tmp, ignore_errors=True)

    def test_same_seed_same_data_different_seed_different_data(self):
        self.assertEqual(self.sha(seed=5), self.sha(seed=5))
        self.assertNotEqual(self.sha(seed=5), self.sha(seed=6))

    def test_configurable_scenario_mix(self):
        tmp = Path(tempfile.mkdtemp(prefix="synth_ux_"))
        try:
            mix = {s: 0.0 for s in SCENARIO_IDS}
            mix["S4_SLOW_LOADING"], mix["S1_NORMAL"] = 0.7, 0.3
            make_dataset(tmp, n_sessions=400, scenario_mix=mix)
            rows = (tmp / "reference" / "ground_truth_sessions.csv").read_text(encoding="utf-8").splitlines()[1:]
            c = Counter(r.split(",")[1] for r in rows)
            self.assertEqual(set(c), {"S4_SLOW_LOADING", "S1_NORMAL"})
            self.assertGreater(c["S4_SLOW_LOADING"], c["S1_NORMAL"])
        finally:
            shutil.rmtree(tmp, ignore_errors=True)

    def test_yaml_weight_table_replaces_defaults(self):
        tmp = Path(tempfile.mkdtemp(prefix="synth_ux_"))
        try:
            f = tmp / "c.yaml"
            f.write_text("n_sessions: 10\nscenario_mix: {S1_NORMAL: 0.2, S7_PAYMENT_FAILURE: 0.8}\n", encoding="utf-8")
            cfg = load_config(f)
            self.assertEqual({k for k, v in cfg["scenario_mix_normalized"].items() if v > 0}, {"S1_NORMAL", "S7_PAYMENT_FAILURE"})
        finally:
            shutil.rmtree(tmp, ignore_errors=True)

    def test_zero_natural_abandon_gives_only_purchases_in_normal_scenario(self):
        tmp = Path(tempfile.mkdtemp(prefix="synth_ux_"))
        try:
            mix = {s: 0.0 for s in SCENARIO_IDS}
            mix["S1_NORMAL"] = 1.0
            make_dataset(tmp, n_sessions=300, scenario_mix=mix, **{"behavior.natural_abandon_rate": 0.0})
            rows = (tmp / "reference" / "ground_truth_sessions.csv").read_text(encoding="utf-8").splitlines()[1:]
            self.assertTrue(all(r.split(",")[5] == "purchase" for r in rows))
        finally:
            shutil.rmtree(tmp, ignore_errors=True)


class TestValidatorsDetectCorruption(unittest.TestCase):
    """Les contrôles doivent ÉCHOUER sur des données corrompues (sinon ils ne prouvent rien)."""

    @classmethod
    def setUpClass(cls):
        cls.tmp = Path(tempfile.mkdtemp(prefix="synth_ux_"))
        make_dataset(cls.tmp, n_sessions=250)

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def corrupt(self, fn):
        dst = Path(tempfile.mkdtemp(prefix="synth_ux_c_"))
        try:
            shutil.rmtree(dst)
            shutil.copytree(self.tmp, dst)
            recs = read_events(dst)
            recs = fn(recs)
            (dst / "raw" / "events.jsonl").write_text(
                "".join(json.dumps(r, ensure_ascii=False, separators=(",", ":")) + "\n" for r in recs), encoding="utf-8")
            rep = Validator(dst).run()
            return {c["id"] for c in rep["checks"] if c["accidental_errors"]}
        finally:
            shutil.rmtree(dst, ignore_errors=True)

    def test_baseline_is_clean(self):
        self.assertEqual(Validator(self.tmp).run()["summary"]["accidental_errors"], 0)

    def test_detects_wrong_purchase_total(self):
        def f(recs):
            next(r for r in recs if r["event_name"] == "purchase")["properties"]["total_amount"] += 1
            return recs
        self.assertIn("C10", self.corrupt(f))

    def test_detects_undeclared_duplicate(self):
        self.assertIn("C05", self.corrupt(lambda recs: recs + [dict(recs[3])]))

    def test_detects_missing_event(self):
        def f(recs):
            i = next(i for i, r in enumerate(recs) if r["event_name"] == "view_item")
            del recs[i]
            return recs
        self.assertTrue(self.corrupt(f) & {"C07", "C09", "C11"})

    def test_detects_truth_leak(self):
        def f(recs):
            recs[0]["properties"]["scenario_id"] = "S1_NORMAL"
            return recs
        self.assertIn("C16", self.corrupt(f))

    def test_detects_collector_before_event(self):
        def f(recs):
            recs[5]["collector_timestamp"] = "2026-10-01T00:00:00.000Z"
            return recs
        self.assertIn("C04", self.corrupt(f))


class TestSearchEngine(unittest.TestCase):
    def test_typo_and_unavailable_queries_return_zero_results(self):
        cat = Catalog.build(7)
        rng = random.Random(3)
        for _ in range(500):
            target = cat.pick_target(rng, ["telephones"])
            good = cat.make_query(rng, target)
            self.assertTrue(any(p.idx == target.idx for p in cat.search(good)))
            self.assertEqual(cat.search(cat.make_typo_query(rng, good)), [])
            self.assertEqual(cat.search(cat.make_unavailable_query(rng, target)), [])


@unittest.skipUnless(pyarrow_available(), "pyarrow absent")
class TestParquet(unittest.TestCase):
    def test_parquet_matches_jsonl_row_count(self):
        import pyarrow.parquet as pq
        tmp = Path(tempfile.mkdtemp(prefix="synth_ux_"))
        try:
            cfg = load_config(None, {"n_sessions": 200, "output.parquet": True, "output.validate_after_generation": False})
            m = generate(cfg, tmp, log=lambda *a: None)
            t = pq.read_table(tmp / "analytical" / "events.parquet")
            self.assertEqual(t.num_rows, m["volume"]["n_event_lines"])
            self.assertIn("properties", t.column_names)
        finally:
            shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
