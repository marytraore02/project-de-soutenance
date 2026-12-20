"""Parité Python <-> Java : le code de détection du job Flink doit produire exactement les mêmes lignes que le moteur Python.

Chaîne testée, de bout en bout hors Kafka et hors Flink :
  événements synthétiques -> producteur (build_messages, vrai format de message) -> lecteur JSON Java
  -> logique de motifs Java (même code que le job) -> JSON du puits ClickHouse  ==  moteur Python (engine.detect_all)

Prérequis : javac et java dans le PATH. Sans eux, le test est ignoré (le message dit pourquoi).
Lancement depuis le dossier python/ :   python -m unittest tests.test_flink_parity -v
"""
import json
import shutil
import subprocess
import sys
import tempfile
import unittest
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd

PYTHON_DIR = Path(__file__).resolve().parents[1]
FLINK_DIR = PYTHON_DIR.parent / "flink"
sys.path.insert(0, str(PYTHON_DIR))

from pattern_engine import engine  # noqa: E402

PARITY_IDS = ["repeated_view", "cart_without_observed_purchase", "item_alternation"]
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
SPECIAL_SESSIONS = ['sess "quoted"', "sess\\backslash", "sessé-ünïcode-日本", "sess\ttab"]


def synthetic_events(seed, n_sessions, probabilities, products=14):
    """Événements au format clean_events, triés comme le fichier réel : (horodatage, rang de l'action, source_row).
    Beaucoup d'égalités d'horodatage (pas de 0 à 2 s) pour exercer le départage view < cart < remove < purchase."""
    rng = np.random.default_rng(seed)
    types = np.array(["view", "cart", "remove_from_cart", "purchase"])
    category = {p: 2053013552000000000 + 1000003 * (p % 5) for p in range(products)}
    price = {p: (None if p % 7 == 3 else float(rng.choice([0.0, 12.5, 35.79, 164.9, 1999.99]))) for p in range(products)}
    rows, source_row = [], 0
    base = datetime(2019, 10, 1, tzinfo=timezone.utc)
    for number in range(n_sessions):
        session = SPECIAL_SESSIONS[number] if number < len(SPECIAL_SESSIONS) else f"{number:08x}-aaaa-bbbb-cccc-{seed:012x}"
        moment = base + timedelta(seconds=int(rng.integers(0, 3 * 86400)))
        for _ in range(int(rng.integers(1, 45))):
            moment += timedelta(seconds=int(rng.choice([0, 0, 1, 1, 2, 5, 60])))
            product = int(rng.integers(0, products))
            rows.append({
                "source_row": source_row, "event_time": moment, "event_type": str(rng.choice(types, p=probabilities)),
                "product_id": 1_000_000 + product, "category_id": category[product],
                "category_code": None if product % 4 == 0 else f'cat."{product}" é', "brand": None if product % 3 == 0 else "ünï\\brand",
                "price": price[product], "user_id": 500_000_000 + number, "user_session": session})
            source_row += 1
    df = pd.DataFrame(rows)
    rank = df["event_type"].map({"view": 0, "cart": 1, "remove_from_cart": 2, "purchase": 3})
    df = df.assign(_rank=rank).sort_values(["event_time", "_rank", "source_row"]).drop(columns="_rank").reset_index(drop=True)
    df["event_time"] = pd.to_datetime(df["event_time"], utc=True).astype("datetime64[ms, UTC]")
    df["event_type"] = pd.Categorical(df["event_type"])
    df["category_code"] = pd.Categorical(df["category_code"])
    df["brand"] = pd.Categorical(df["brand"])
    return df


def canonical(row):
    """Forme comparable d'une détection, quelle que soit sa provenance (moteur Python ou JSON Java)."""
    def number(value):
        return None if value is None or (isinstance(value, float) and np.isnan(value)) else value
    def millis(value):
        if isinstance(value, str):
            value = datetime.strptime(value, "%Y-%m-%d %H:%M:%S.%f").replace(tzinfo=timezone.utc)
            return (value - EPOCH) // timedelta(milliseconds=1)
        return int(pd.Timestamp(value).value // 1_000_000)
    until = number(row["until_observed"])
    return (row["pattern_id"], row["pattern_type"], str(row["case_id"]),
            None if number(row["item_id"]) is None else int(row["item_id"]),
            millis(row["first_event_time"]), millis(row["last_event_time"]), row["event_sequence"], int(row["event_count"]),
            float(row["time_difference_s"]), None if number(row["threshold_used"]) is None else float(row["threshold_used"]),
            None if number(row["category_id"]) is None else int(row["category_id"]),
            None if number(row["price"]) is None else float(row["price"]),
            None if until is None else bool(until), int(row["first_source_row"]), int(row["last_source_row"]))


def java_row(line):
    d = json.loads(line)
    return {**d, "case_id": d["user_session"], "item_id": d["product_id"]}


class FlinkParityTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if not (shutil.which("javac") and shutil.which("java")):
            raise unittest.SkipTest("javac/java introuvables : test de parité Java ignoré")
        try:
            from rees46 import producer_rees46_events as producer
        except ImportError as error:
            raise unittest.SkipTest(f"producteur non importable ({error}) : test de parité Java ignoré")
        cls.producer = producer
        cls.tmp = tempfile.TemporaryDirectory()
        sources = [str(FLINK_DIR / "src/main/java/com/demo/flink/rees46" / f"{name}.java") for name in
                   ["RawEvent", "EventJson", "ItemState", "SessionState", "Match", "PatternParams", "SessionPatterns"]]
        sources.append(str(FLINK_DIR / "tools/ParityHarness.java"))
        build = subprocess.run(["javac", "-nowarn", "-d", cls.tmp.name] + sources, capture_output=True, text=True)
        if build.returncode != 0:
            raise AssertionError("compilation Java impossible :\n" + build.stderr)
        profile = engine.load_toml(PYTHON_DIR / "pattern_engine/profiles/rees46.toml")
        rules = engine.load_toml(PYTHON_DIR / "pattern_engine/rules.toml")["rule"]
        engine.check_config(profile, rules)
        cls.profile, cls.rules = profile, rules

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def run_both(self, df, extra_args=()):
        ts = self.producer.validate_events(df)
        messages = Path(self.tmp.name) / "messages.ndjson"
        output = Path(self.tmp.name) / "matches.ndjson"
        with open(messages, "wb") as handle:
            for _key, value in self.producer.build_messages(df, ts):
                handle.write(value + b"\n")
        run = subprocess.run(["java", "-cp", self.tmp.name, "ParityHarness", str(messages), str(output), *extra_args],
                             capture_output=True, text=True)
        self.assertEqual(run.returncode, 0, run.stderr)
        stats = dict(item.split("=") for item in run.stderr.strip().splitlines()[-1].split())
        java = Counter(canonical(java_row(line)) for line in output.read_text(encoding="utf-8").splitlines())

        events, _ = engine.build_events(df, self.profile)
        matches = engine.detect_all(events, self.rules)
        python = Counter(canonical(row) for row in matches.to_dict("records") if row["pattern_id"] in PARITY_IDS)
        return python, java, stats

    def check_parity(self, df, **kwargs):
        python, java, stats = self.run_both(df, **kwargs)
        self.assertEqual(stats["out_of_order"], "0")
        self.assertGreater(sum(python.values()), 0, "jeu de test sans aucune détection : test sans valeur")
        missing, extra = python - java, java - python
        self.assertFalse(missing or extra, f"Python seul : {list(missing)[:3]}\nJava seul : {list(extra)[:3]}")
        return python

    def test_parity_default_mix(self):
        df = synthetic_events(seed=1, n_sessions=500, probabilities=[0.80, 0.09, 0.03, 0.08])
        python = self.check_parity(df)
        ids = Counter(row[0] for row in python.elements())
        for pattern in PARITY_IDS:
            self.assertGreater(ids[pattern], 20, f"{pattern} trop peu exercé : {ids}")

    def test_parity_many_carts_and_purchases(self):
        df = synthetic_events(seed=2, n_sessions=400, probabilities=[0.50, 0.25, 0.05, 0.20], products=6)
        self.check_parity(df)

    def test_parity_almost_only_views(self):
        df = synthetic_events(seed=3, n_sessions=400, probabilities=[0.97, 0.01, 0.0, 0.02], products=5)
        self.check_parity(df)

    def test_events_with_unknown_action_are_ignored_like_python(self):
        df = synthetic_events(seed=4, n_sessions=300, probabilities=[0.80, 0.09, 0.03, 0.08])
        unknown = np.random.default_rng(9).random(len(df)) < 0.08
        df["event_type"] = pd.Categorical(np.where(unknown & (df["event_type"].astype(str) == "view"), "wishlist", df["event_type"].astype(str)))
        python, java, stats = self.run_both(df)
        self.assertGreater(int(stats["ignored"]), 0)
        self.assertGreater(sum(python.values()), 0)
        self.assertEqual(python, java)

    def test_higher_thresholds_match_the_python_rules(self):
        df = synthetic_events(seed=5, n_sessions=400, probabilities=[0.80, 0.09, 0.03, 0.08])
        rules = [dict(rule, min_count=[3]) if rule["id"] == "repeated_view" else dict(rule, min_returns=2) if rule["id"] == "item_alternation" else rule
                 for rule in self.rules]
        saved, self.rules = self.rules, rules
        try:
            python, java, _ = self.run_both(df, extra_args=("3", "2"))
        finally:
            self.rules = saved
        self.assertGreater(sum(python.values()), 0)
        self.assertEqual(python, java)


class JsonParserTest(unittest.TestCase):
    """Le lecteur JSON Java doit accepter tout ce que json.dumps du producteur peut écrire, et refuser le reste."""

    @classmethod
    def setUpClass(cls):
        if not (shutil.which("javac") and shutil.which("java")):
            raise unittest.SkipTest("javac/java introuvables")
        cls.tmp = tempfile.TemporaryDirectory()
        source = Path(cls.tmp.name) / "ParseCheck.java"
        source.write_text("""
import com.demo.flink.rees46.*;
import java.io.*; import java.nio.charset.StandardCharsets; import java.nio.file.*;
public class ParseCheck { public static void main(String[] a) throws Exception {
  for (String line : Files.readAllLines(Paths.get(a[0]), StandardCharsets.UTF_8)) {
    try { RawEvent e = EventJson.parse(line);
      System.out.println("OK\\t" + e.sourceRow + "\\t" + e.tsMs + "\\t" + e.eventType + "\\t" + e.productId + "\\t" + e.categoryId + "\\t" + e.price + "\\t" + e.userSession.replace("\\t", "<TAB>").replace("\\n", "<LF>"));
    } catch (IllegalArgumentException ex) { System.out.println("ERR"); } } } }
""", encoding="utf-8")
        sources = [str(FLINK_DIR / "src/main/java/com/demo/flink/rees46" / f"{n}.java") for n in ["RawEvent", "EventJson"]]
        build = subprocess.run(["javac", "-nowarn", "-d", cls.tmp.name] + sources + [str(source)], capture_output=True, text=True)
        if build.returncode != 0:
            raise AssertionError(build.stderr)

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def parse(self, lines):
        path = Path(self.tmp.name) / "lines.txt"
        path.write_text("\n".join(lines) + "\n", encoding="utf-8")
        run = subprocess.run(["java", "-cp", self.tmp.name, "ParseCheck", str(path)], capture_output=True, text=True, encoding="utf-8")
        self.assertEqual(run.returncode, 0, run.stderr)
        return run.stdout.splitlines()

    def test_valid_messages(self):
        base = {"source_row": 7, "event_ts_ms": 1569888023000, "event_type": "view", "product_id": 6200260,
                "category_id": 2053013552293216471, "category_code": None, "brand": "x", "price": 47.62, "user_id": 5, "user_session": "s"}
        cases = [base, {**base, "price": None, "category_id": None}, {**base, "price": 3.0}, {**base, "price": 0.0},
                 {**base, "price": 1e-07}, {**base, "price": 12345678901234.5},
                 {**base, "user_session": 'a"b\\c/d\n\te\u0001é日本😀', "brand": 'é"\\'}]
        for ensure_ascii in (False, True):
            lines = [json.dumps(c, separators=(",", ":"), ensure_ascii=ensure_ascii) for c in cases]
            out = self.parse(lines)
            self.assertEqual(len(out), len(cases))
            for line, case in zip(out, cases):
                parts = line.split("\t")
                self.assertEqual(parts[0], "OK", line)
                self.assertEqual(int(parts[1]), case["source_row"])
                self.assertEqual(int(parts[2]), case["event_ts_ms"])
                self.assertEqual(parts[5], "null" if case["category_id"] is None else str(case["category_id"]))
                if case["price"] is None:
                    self.assertEqual(parts[6], "null")
                else:
                    self.assertEqual(float(parts[6]), float(case["price"]))
                self.assertEqual(parts[7], case["user_session"].replace("\t", "<TAB>").replace("\n", "<LF>"))

    def test_rejected_messages(self):
        good = '{"source_row":1,"event_ts_ms":2,"event_type":"view","product_id":3,"category_id":4,"price":5.5,"user_session":"s"}'
        bad = ['', '{', good[:-1], good + "x", good.replace('"source_row":1,', ''), good.replace('"product_id":3', '"product_id":"3"'),
               good.replace('"user_session":"s"', '"user_session":""'), good.replace('"event_ts_ms":2', '"event_ts_ms":2.5'),
               good.replace('"s"', '"unterminated'), good.replace('"view"', '"v\\q"'), "[1,2]", '{"a" 1}']
        out = self.parse(["{}"] + bad)[1:]
        self.assertEqual(out, ["ERR"] * len(bad), list(zip(bad, out)))
        self.assertEqual(self.parse([good])[0].split("\t")[:2], ["OK", "1"])


if __name__ == "__main__":
    unittest.main()
