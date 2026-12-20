"""Teste l'outil de comparaison Python <-> ClickHouse avec un faux serveur HTTP (aucun ClickHouse nécessaire)."""
import json
import sys
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import numpy as np
import pandas as pd

PYTHON_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PYTHON_DIR))

from pattern_engine import engine  # noqa: E402
from rees46 import compare_with_clickhouse as cmp  # noqa: E402
from tests.test_flink_parity import synthetic_events  # noqa: E402


def python_matches():
    profile = engine.load_toml(PYTHON_DIR / "pattern_engine/profiles/rees46.toml")
    rules = engine.load_toml(PYTHON_DIR / "pattern_engine/rules.toml")["rule"]
    events, _ = engine.build_events(synthetic_events(seed=11, n_sessions=150, probabilities=[0.8, 0.09, 0.03, 0.08]), profile)
    return engine.detect_all(events, rules)


def as_clickhouse_json(matches, run_id="run-1"):
    """Ce que renverrait ClickHouse à la requête de cmp.SELECT (heures en millisecondes, NULL pour les valeurs absentes)."""
    out = []
    for r in matches[matches["pattern_id"].isin(cmp.DEFAULT_PATTERNS)].to_dict("records"):
        def val(x):
            return None if x is None or (isinstance(x, float) and x != x) else (x.item() if hasattr(x, "item") else x)
        out.append(json.dumps({
            "pattern_id": r["pattern_id"], "pattern_type": r["pattern_type"], "user_session": r["case_id"], "product_id": val(r["item_id"]),
            "first_ms": pd.Timestamp(r["first_event_time"]).value // 10**6, "last_ms": pd.Timestamp(r["last_event_time"]).value // 10**6,
            "event_sequence": r["event_sequence"], "event_count": val(r["event_count"]), "time_difference_s": val(r["time_difference_s"]),
            "threshold_used": val(r["threshold_used"]), "category_id": val(r["category_id"]), "price": val(r["price"]),
            "until_observed": None if val(r["until_observed"]) is None else bool(r["until_observed"]),
            "first_source_row": val(r["first_source_row"]), "last_source_row": val(r["last_source_row"])}))
    return out


class FakeClickHouse(BaseHTTPRequestHandler):
    lines, seen = [], {}

    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"])).decode("utf-8")
        FakeClickHouse.seen = {"query": body, "user": self.headers.get("X-ClickHouse-User"), "path": self.path}
        data = ("\n".join(FakeClickHouse.lines) + "\n").encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *args):
        pass


class CompareTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = HTTPServer(("127.0.0.1", 0), FakeClickHouse)
        threading.Thread(target=cls.server.serve_forever, daemon=True).start()
        cls.url = f"http://127.0.0.1:{cls.server.server_port}"
        cls.matches = python_matches()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()

    def run_compare(self, lines):
        FakeClickHouse.lines = lines
        expected = cmp.python_rows(self.matches, cmp.DEFAULT_PATTERNS)
        actual = cmp.clickhouse_rows(cmp.fetch(self.url, "rees46.pattern_matches", "run-1", cmp.DEFAULT_PATTERNS))
        return cmp.compare(expected, actual)

    def test_identical(self):
        lines = as_clickhouse_json(self.matches)
        self.assertGreater(len(lines), 50)
        identical, report = self.run_compare(lines)
        self.assertTrue(identical, report)
        self.assertIn("IDENTIQUE", report)
        self.assertIn("run_id = 'run-1'", FakeClickHouse.seen["query"])
        self.assertEqual(FakeClickHouse.seen["user"], "default")

    def test_detects_a_missing_row(self):
        lines = as_clickhouse_json(self.matches)
        identical, report = self.run_compare(lines[1:])
        self.assertFalse(identical)
        self.assertIn("seulement côté Python", report)

    def test_detects_a_duplicate_row(self):
        lines = as_clickhouse_json(self.matches)
        identical, report = self.run_compare(lines + [lines[0]])
        self.assertFalse(identical)
        self.assertIn("seulement côté ClickHouse", report)

    def test_detects_one_changed_value(self):
        lines = as_clickhouse_json(self.matches)
        for field, change in (("last_ms", lambda v: v + 1), ("event_count", lambda v: v + 1), ("last_source_row", lambda v: v + 1),
                              ("price", lambda v: 1.0 if v is None else v + 0.01), ("first_ms", lambda v: v - 1)):
            row = json.loads(lines[3])
            row[field] = change(row[field])
            identical, _ = self.run_compare(lines[:3] + [json.dumps(row)] + lines[4:])
            self.assertFalse(identical, f"écart sur {field} non détecté")

    def test_float_last_digit_difference(self):
        """Cas observé : le prix 6.69 relu 6.6899999999999995 par ClickHouse. Strict : différent ; --approx : accepté ; autre écart : refusé."""
        lines = as_clickhouse_json(self.matches)
        index = next(i for i, line in enumerate(lines) if json.loads(line)["price"] not in (None, 0.0))
        row = json.loads(lines[index])
        row["price"] = float(np.nextafter(row["price"], np.inf))
        self.assertNotEqual(row["price"], json.loads(lines[index])["price"])
        changed = lines[:index] + [json.dumps(row)] + lines[index + 1:]
        FakeClickHouse.lines = changed
        expected = cmp.python_rows(self.matches, cmp.DEFAULT_PATTERNS)
        actual = cmp.clickhouse_rows(cmp.fetch(self.url, "rees46.pattern_matches", "run-1", cmp.DEFAULT_PATTERNS))
        strict, report = cmp.compare(expected, actual)
        self.assertFalse(strict)
        self.assertIn("12 chiffres significatifs", report)
        approx, _ = cmp.compare(expected, actual, approx=True)
        self.assertTrue(approx)
        row["price"] += 0.01
        FakeClickHouse.lines = lines[:index] + [json.dumps(row)] + lines[index + 1:]
        actual = cmp.clickhouse_rows(cmp.fetch(self.url, "rees46.pattern_matches", "run-1", cmp.DEFAULT_PATTERNS))
        approx, report = cmp.compare(expected, actual, approx=True)
        self.assertFalse(approx)
        self.assertNotIn("12 chiffres significatifs", report)

    def test_rejects_unsafe_run_id(self):
        with self.assertRaises(ValueError):
            cmp.fetch(self.url, "rees46.pattern_matches", "x' OR 1=1 --", cmp.DEFAULT_PATTERNS)


if __name__ == "__main__":
    unittest.main()
