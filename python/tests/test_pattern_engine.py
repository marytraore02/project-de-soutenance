"""Tests du moteur sur des séquences écrites à la main (aucune donnée du jeu d'analyse).

Le jeu de test a un schéma volontairement DIFFÉRENT de REES46 (autres noms de colonnes et d'actions) :
il vérifie que le moteur ne dépend que du profil. Lancer depuis le dossier python/ :
    python -m unittest tests.test_pattern_engine -v
"""
import unittest
from pathlib import Path

import pandas as pd

from pattern_engine import engine

PROFILE = {
    "columns": {"timestamp": "ts", "action": "what", "case": "sid", "item": "sku",
                "category": "cat", "price": "amount", "source_row": "rid"},
    "actions": {"view": "PAGE_VIEW", "add": "ADD_TO_BASKET", "remove": "REMOVE", "complete": "ORDER"},
    "ordering": {"tie_break": ["view", "add", "remove", "complete"]},
}
V, A, R, C = "PAGE_VIEW", "ADD_TO_BASKET", "REMOVE", "ORDER"
BASE = pd.Timestamp("2020-01-01", tz="UTC")
KEY = ["case", "item"]


def make_df(rows):
    """rows : (session, sku, seconde, action). source_row (rid) = position dans la liste."""
    return pd.DataFrame({
        "ts": [BASE + pd.Timedelta(seconds=seconds) for _, _, seconds, _ in rows],
        "what": [action for *_, action in rows], "sid": [row[0] for row in rows], "sku": [row[1] for row in rows],
        "cat": 7, "amount": [10.0 + i for i in range(len(rows))], "rid": range(len(rows)),
    })


def detect(rows, rule):
    events, infos = engine.build_events(make_df(rows), PROFILE)
    matches = engine.detect_all(events, [rule])
    return matches, infos


def pairs(matches):
    return sorted(zip(matches["first_source_row"], matches["last_source_row"]))


class RepetitionTests(unittest.TestCase):
    ROWS = [("S1", "P1", 0, V), ("S1", "P1", 5, V), ("S1", "P1", 10, A),
            ("S1", "P2", 0, V), ("S1", "P2", 5, A), ("S1", "P2", 9, V),      # une seule vue AVANT l'ajout
            ("S2", "P3", 0, V), ("S2", "P3", 1, V), ("S2", "P3", 2, V), ("S2", "P3", 3, V)]
    RULE = {"id": "repeated_view", "type": "repetition", "key": KEY, "action": "view", "until": "add", "min_count": [2, 3, 4]}

    def test_counts_only_views_before_first_add(self):
        matches, _ = detect(self.ROWS, self.RULE)
        self.assertEqual(pairs(matches), [(0, 1), (6, 9)])
        by_item = matches.set_index("item_id")
        self.assertEqual(by_item.loc["P1", "event_count"], 2)
        self.assertEqual(by_item.loc["P3", "event_count"], 4)
        self.assertTrue(by_item.loc["P1", "until_observed"])
        self.assertFalse(by_item.loc["P3", "until_observed"])
        self.assertEqual(by_item.loc["P1", "time_difference_s"], 5.0)

    def test_sensitivity_by_threshold(self):
        matches, _ = detect(self.ROWS, self.RULE)
        summary = engine.summarize(matches, [self.RULE])[0]["by_threshold"]
        self.assertEqual([summary[t]["matches"] for t in (2, 3, 4)], [2, 1, 1])
        self.assertEqual((summary[2]["with_until"], summary[2]["without_until"]), (1, 1))

    def test_without_until_counts_whole_key(self):
        rule = {**self.RULE, "id": "all_views"}
        rule.pop("until")
        matches, _ = detect(self.ROWS, rule)
        self.assertEqual(set(matches["item_id"]), {"P1", "P2", "P3"})   # P2 : 2 vues en tout
        self.assertTrue(matches["until_observed"].isna().all())

    def test_tie_break_orders_view_before_add_at_same_second(self):
        rows = [("S10", "P20", 0, V), ("S10", "P20", 10, A), ("S10", "P20", 10, V)]   # ajout listé avant la vue
        matches, _ = detect(rows, self.RULE)
        self.assertEqual(len(matches), 1)
        self.assertEqual((matches["event_count"][0], matches["first_source_row"][0], matches["last_source_row"][0]), (2, 0, 2))


class CancellationTests(unittest.TestCase):
    ROWS = [("S3", "P4", 0, A), ("S3", "P4", 10, R),
            ("S3", "P5", 0, A), ("S3", "P5", 5, A), ("S3", "P5", 20, R),      # c'est le DEUXIÈME ajout qui est suivi du retrait
            ("S3", "P6", 0, R), ("S3", "P6", 5, A),                           # retrait AVANT l'ajout : pas d'annulation
            ("S3", "P7", 0, A), ("S3", "P7", 5, R), ("S3", "P7", 9, R)]       # un seul retrait apparié
    RULE = {"id": "add_then_remove", "type": "cancellation", "key": KEY, "action": "add", "cancelled_by": "remove"}

    def test_adjacent_pairs_only(self):
        matches, _ = detect(self.ROWS, self.RULE)
        self.assertEqual(pairs(matches), [(0, 1), (3, 4), (7, 8)])
        self.assertEqual(set(matches["event_sequence"]), {"add>remove"})

    def test_max_delay(self):
        matches, _ = detect(self.ROWS, {**self.RULE, "max_delay_s": 8})
        self.assertEqual(pairs(matches), [(7, 8)])

    def test_never_mixes_products(self):
        rows = [("S1", "P1", 0, A), ("S1", "P2", 5, R)]
        matches, _ = detect(rows, self.RULE)
        self.assertTrue(matches.empty)


class OscillationTests(unittest.TestCase):
    ROWS = [("S4", "P8", 0, A), ("S4", "P8", 10, R), ("S4", "P8", 20, A),
            ("S4", "P9", 0, A), ("S4", "P9", 10, R), ("S4", "P9", 20, A), ("S4", "P9", 30, R), ("S4", "P9", 40, A),
            ("S4", "P10", 0, A), ("S4", "P10", 10, R),
            ("S4", "P11", 0, A), ("S4", "P11", 5, V), ("S4", "P11", 10, R), ("S4", "P11", 15, V), ("S4", "P11", 20, A)]
    RULE = {"id": "add_remove_add", "type": "oscillation", "key": KEY, "sequence": ["add", "remove", "add"]}

    def test_one_detection_per_alternation_run(self):
        matches, _ = detect(self.ROWS, self.RULE)
        counts = dict(zip(matches["item_id"], matches["event_count"]))
        self.assertEqual(counts, {"P8": 3, "P9": 5, "P11": 3})   # P9 : A R A R A = une seule détection ; P10 : trop court

    def test_min_repeats(self):
        matches, _ = detect(self.ROWS, {**self.RULE, "min_repeats": 2})
        self.assertEqual(list(matches["item_id"]), ["P9"])


class NoOutcomeTests(unittest.TestCase):
    ROWS = [("S5", "P13", 0, A),
            ("S5", "P14", 0, A), ("S5", "P14", 5, C),
            ("S5", "P15", 0, C), ("S5", "P15", 5, A),                          # achat AVANT l'ajout : pas d'achat ensuite
            ("S5", "P16", 0, A), ("S5", "P16", 5, C), ("S5", "P16", 9, A)]     # achat après le premier ajout : écarté
    RULE = {"id": "cart_without_observed_purchase", "type": "no_outcome", "key": KEY, "action": "add", "outcome": "complete"}

    def test_add_not_followed_by_outcome(self):
        matches, _ = detect(self.ROWS, self.RULE)
        self.assertEqual(sorted(matches["item_id"]), ["P13", "P15"])


class ItemReturnTests(unittest.TestCase):
    ROWS = [("S6", "A", 0, V), ("S6", "B", 1, V), ("S6", "A", 2, V),
            ("S8", "A", 0, V), ("S8", "A", 1, V), ("S8", "B", 2, V),            # vues consécutives du même produit : pas un retour
            ("S7", "A", 0, V), ("S7", "B", 1, V), ("S7", "C", 2, V), ("S7", "A", 3, V),
            ("S9", "A", 0, V), ("S9", "B", 1, V), ("S9", "A", 2, V), ("S9", "B", 3, V)]
    RULE = {"id": "item_alternation", "type": "item_return", "key": ["case"], "action": "view"}

    def test_returns_per_case(self):
        matches, _ = detect(self.ROWS, self.RULE)
        self.assertEqual(dict(zip(matches["case_id"], matches["event_count"])), {"S6": 1, "S7": 1, "S9": 2})
        self.assertTrue(matches["item_id"].isna().all())

    def test_min_returns(self):
        matches, _ = detect(self.ROWS, {**self.RULE, "min_returns": 2})
        self.assertEqual(list(matches["case_id"]), ["S9"])


class EngineBehaviourTests(unittest.TestCase):
    def test_input_order_does_not_change_results(self):
        rows = RepetitionTests.ROWS + CancellationTests.ROWS
        rules = [RepetitionTests.RULE, CancellationTests.RULE]
        df = make_df(rows)
        first = engine.detect_all(engine.build_events(df, PROFILE)[0], rules)
        shuffled = df.sample(frac=1, random_state=1)
        second = engine.detect_all(engine.build_events(shuffled, PROFILE)[0], rules)
        sort = ["pattern_id", "first_source_row", "last_source_row"]
        pd.testing.assert_frame_equal(first.sort_values(sort).reset_index(drop=True),
                                      second.sort_values(sort).reset_index(drop=True))

    def test_unknown_actions_are_ignored_and_counted(self):
        rows = RepetitionTests.ROWS + [("S1", "P1", 1, "CLICK")]
        _, infos = detect(rows, RepetitionTests.RULE)
        self.assertEqual(infos["ignored_actions"], {"CLICK": 1})
        self.assertEqual(infos["rows_used"], len(RepetitionTests.ROWS))

    def test_only_unknown_actions_gives_empty_result(self):
        matches, _ = detect([("S1", "P1", 0, "CLICK")], RepetitionTests.RULE)
        self.assertTrue(matches.empty)
        self.assertEqual(list(matches.columns), engine.MATCH_COLUMNS)

    def test_missing_column_is_reported(self):
        with self.assertRaises(ValueError):
            engine.build_events(make_df(RepetitionTests.ROWS).drop(columns="sku"), PROFILE)

    def test_source_events_gives_back_the_triggering_events(self):
        df = make_df(CancellationTests.ROWS)
        matches, _ = detect(CancellationTests.ROWS, CancellationTests.RULE)
        match = matches[matches["first_source_row"] == 3].iloc[0]     # (S3, P5) : ajout 3 puis retrait 4
        self.assertEqual(list(engine.source_events(df, PROFILE, match)["rid"]), [3, 4])


class ConfigTests(unittest.TestCase):
    def test_bad_rules_are_rejected(self):
        bad = [{"id": "x", "type": "repetition", "key": KEY, "action": "teleport"},
               {"id": "y", "type": "oscillation", "key": KEY, "sequence": ["add", "remove", "remove"]},
               {"id": "z", "type": "unknown_type", "key": KEY}]
        with self.assertRaises(ValueError) as context:
            engine.check_config(PROFILE, bad)
        message = str(context.exception)
        for expected in ("teleport", "forme [A, B, A]", "unknown_type"):
            self.assertIn(expected, message)

    def test_delivered_rees46_files_are_valid(self):
        folder = Path(__file__).resolve().parents[1] / "pattern_engine"
        profile = engine.load_toml(folder / "profiles" / "rees46.toml")
        rules = engine.load_toml(folder / "rules.toml")["rule"]
        engine.check_config(profile, rules)


if __name__ == "__main__":
    unittest.main()
