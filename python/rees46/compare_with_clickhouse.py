"""Compare, ligne à ligne, les détections du moteur Python (Parquet) avec celles écrites par Flink dans ClickHouse.

C'est le critère de réussite de l'étape 4 : pour un run Flink donné (run_id), l'ensemble des lignes de
rees46.pattern_matches doit être IDENTIQUE à celui du moteur Python sur le même fichier d'événements
(mêmes clés, mêmes horodatages en millisecondes, mêmes comptes, mêmes lignes sources, mêmes catégories et prix).

Usage (depuis python/) :
    python -m rees46.compare_with_clickhouse data/processed/pattern_matches_clean_events_2019-10_sample2pct.parquet --run-id <run_id>
Code de sortie : 0 si identique, 1 si différent, 2 si la comparaison n'a pas pu avoir lieu.
Seule la bibliothèque standard et pandas sont utilisées ; ClickHouse est interrogé par HTTP (port 8123).
"""
import argparse
import json
import re
import sys
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter

import pandas as pd

DEFAULT_PATTERNS = ["repeated_view", "cart_without_observed_purchase", "item_alternation"]
SELECT = ("SELECT pattern_id, pattern_type, user_session, product_id, "
          "toUnixTimestamp64Milli(first_event_time) AS first_ms, toUnixTimestamp64Milli(last_event_time) AS last_ms, "
          "event_sequence, event_count, time_difference_s, threshold_used, category_id, price, until_observed, "
          "first_source_row, last_source_row FROM {table} WHERE run_id = '{run_id}' AND pattern_id IN ({patterns}) FORMAT JSONEachRow")
SAFE = re.compile(r"^[A-Za-z0-9_.:\-]+$")


def _none(value):
    return None if value is None or (isinstance(value, float) and value != value) or value is pd.NA or value is pd.NaT else value


def _tuple(pattern_id, pattern_type, session, product, first_ms, last_ms, sequence, count, diff, threshold, category, price, until, first_row, last_row):
    product, threshold, category, price, until = map(_none, (product, threshold, category, price, until))
    return (pattern_id, pattern_type, str(session), None if product is None else int(product), int(first_ms), int(last_ms), sequence,
            int(count), float(diff), None if threshold is None else float(threshold), None if category is None else int(category),
            None if price is None else float(price), None if until is None else bool(until), int(first_row), int(last_row))


def python_rows(matches, patterns):
    """Lignes du moteur Python (DataFrame au format MATCH_COLUMNS), sous forme comparable."""
    subset = matches[matches["pattern_id"].isin(patterns)]
    out = []
    for r in subset.to_dict("records"):
        out.append(_tuple(r["pattern_id"], r["pattern_type"], r["case_id"], r["item_id"],
                          pd.Timestamp(r["first_event_time"]).value // 1_000_000, pd.Timestamp(r["last_event_time"]).value // 1_000_000,
                          r["event_sequence"], r["event_count"], r["time_difference_s"], r["threshold_used"], r["category_id"], r["price"],
                          r["until_observed"], r["first_source_row"], r["last_source_row"]))
    return Counter(out)


def clickhouse_rows(lines):
    """Lignes JSONEachRow renvoyées par la requête SELECT, sous forme comparable."""
    out = []
    for line in lines:
        if not line.strip():
            continue
        r = json.loads(line)
        out.append(_tuple(r["pattern_id"], r["pattern_type"], r["user_session"], r["product_id"], r["first_ms"], r["last_ms"],
                          r["event_sequence"], r["event_count"], r["time_difference_s"], r["threshold_used"], r["category_id"], r["price"],
                          r["until_observed"], r["first_source_row"], r["last_source_row"]))
    return Counter(out)


def fetch(url, table, run_id, patterns, user="default", password=""):
    if not SAFE.match(run_id) or not SAFE.match(table):
        raise ValueError("run_id et table ne doivent contenir que lettres, chiffres et _ . : -")
    query = SELECT.format(table=table, run_id=run_id, patterns=", ".join(f"'{p}'" for p in patterns))
    settings = urllib.parse.urlencode({"output_format_json_quote_64bit_integers": 0})
    request = urllib.request.Request(f"{url.rstrip('/')}/?{settings}", data=query.encode("utf-8"), method="POST")
    request.add_header("X-ClickHouse-User", user)
    if password:
        request.add_header("X-ClickHouse-Key", password)
    with urllib.request.urlopen(request, timeout=300) as response:
        return response.read().decode("utf-8").splitlines()


def _loosen(row):
    """Même ligne avec les nombres décimaux arrondis à 12 chiffres significatifs (écarts d'une unité du dernier chiffre flottant effacés)."""
    out = list(row)
    for index in (8, 9, 11):
        if out[index] is not None:
            out[index] = float(f"{out[index]:.12g}")
    return tuple(out)


def compare(expected, actual, approx=False):
    """Retourne (identique, rapport texte). Avec approx=True, un écart purement d'arrondi flottant est accepté (et signalé)."""
    missing, extra = expected - actual, actual - expected
    ids = sorted({row[0] for row in list(expected) + list(actual)})
    lines = [f"{'motif':<34}{'Python':>12}{'ClickHouse':>12}{'écart':>10}"]
    for pid in ids:
        e = sum(n for row, n in expected.items() if row[0] == pid)
        a = sum(n for row, n in actual.items() if row[0] == pid)
        lines.append(f"{pid:<34}{e:>12,}{a:>12,}{a - e:>+10,}")
    lines.append(f"{'TOTAL':<34}{sum(expected.values()):>12,}{sum(actual.values()):>12,}{sum(actual.values()) - sum(expected.values()):>+10,}")
    if not missing and not extra:
        lines.append("\nIDENTIQUE : chaque ligne du moteur Python existe exactement une fois dans ClickHouse, et inversement.")
        return True, "\n".join(lines)
    lines.append(f"\nDIFFÉRENT : {sum(missing.values()):,} ligne(s) seulement côté Python, {sum(extra.values()):,} seulement côté ClickHouse.")
    for title, rows in (("Seulement Python", missing), ("Seulement ClickHouse", extra)):
        for row in list(rows)[:5]:
            lines.append(f"  {title} : {row}")
    rounding_only = (Counter(_loosen(r) for r in expected.elements()) == Counter(_loosen(r) for r in actual.elements()))
    if rounding_only:
        lines.append("Les écarts disparaissent à 12 chiffres significatifs près : ce sont des différences de dernier chiffre flottant "
                     "(lecture des décimaux), pas des lignes manquantes ni des comptes différents.")
    return (approx and rounding_only), "\n".join(lines)


def main():
    parser = argparse.ArgumentParser(description="Compare le moteur Python et le job Flink (via ClickHouse).")
    parser.add_argument("python_matches", help="pattern_matches_*.parquet produit par pattern_engine.run_detection")
    parser.add_argument("--run-id", required=True, help="run_id du run Flink à comparer (affiché au lancement du job)")
    parser.add_argument("--clickhouse-url", default="http://localhost:8123")
    parser.add_argument("--table", default="rees46.pattern_matches")
    parser.add_argument("--user", default="default")
    parser.add_argument("--password", default="")
    parser.add_argument("--patterns", nargs="+", default=DEFAULT_PATTERNS)
    parser.add_argument("--approx", action="store_true", help="accepter un écart purement d'arrondi flottant (12 chiffres significatifs)")
    args = parser.parse_args()
    try:
        expected = python_rows(pd.read_parquet(args.python_matches), args.patterns)
        actual = clickhouse_rows(fetch(args.clickhouse_url, args.table, args.run_id, args.patterns, args.user, args.password))
    except (OSError, ValueError, urllib.error.URLError, KeyError, json.JSONDecodeError) as error:
        print(f"Comparaison impossible : {error}", file=sys.stderr)
        sys.exit(2)
    if not actual:
        print(f"Aucune ligne dans {args.table} pour run_id = {args.run_id} : le run Flink a-t-il écrit ? run_id exact ?", file=sys.stderr)
        sys.exit(2)
    identical, report = compare(expected, actual, args.approx)
    print(report)
    sys.exit(0 if identical else 1)


if __name__ == "__main__":
    main()
