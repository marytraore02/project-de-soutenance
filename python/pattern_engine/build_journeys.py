"""Parcours à deux niveaux, construits sur les événements normalisés du moteur (engine.build_events).

Le profil du jeu de données (pattern_engine/profiles/*.toml) est celui du moteur ; ce module n'en
ajoute aucun. Résultats en mémoire, aucun fichier écrit :
- case_items : un couple (case, item) par ligne = niveau session-produit. Colonnes : n_<action> et
  first_<action> (premier instant) pour chaque action logique du profil, n_events, first_time,
  category et price_first (valeurs du PREMIER événement du couple).
- cases : un case par ligne = niveau session. Colonnes : n_<action>, n_events, n_items,
  first_time, last_time, duration_s.
Les instants sont des entiers en millisecondes (UTC). Les événements d'items différents ne sont
jamais mélangés : tout ce qui concerne le cycle de vie d'un item passe par case_items.

Usage (depuis le dossier python/) :
    python -m pattern_engine.build_journeys data/processed/clean_events_2019-10.parquet \
        --profile pattern_engine/profiles/rees46.toml
"""
import argparse
import logging
import resource
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd

from pattern_engine import engine

log = logging.getLogger("build_journeys")


def first_and_last(positions, values, size):
    """Valeur au premier et au dernier rang de chaque identifiant (NaN si absent). `positions` : identifiant
    de chaque événement ; les événements étant triés par instant, le premier rang est le plus ancien."""
    first, last = np.full(size, np.nan), np.full(size, np.nan)
    ids, first_index = np.unique(positions, return_index=True)
    first[ids] = values[first_index]
    ids, last_index = np.unique(positions[::-1], return_index=True)
    last[ids] = values[::-1][last_index]
    return first, last


def build_case_items(ev):
    """Un couple (case, item) par ligne, construit avec des tableaux numpy pour limiter la mémoire."""
    n_items = len(ev["item_values"])
    pair_keys, pair_of_event = np.unique(ev["case"] * n_items + ev["item"], return_inverse=True)
    size = len(pair_keys)
    columns = {"case": (pair_keys // n_items).astype("int32"), "item": (pair_keys % n_items).astype("int32")}
    count_columns = []
    for code, name in enumerate(ev["names"]):
        chosen = ev["act"] == code
        columns[f"n_{name}"] = np.bincount(pair_of_event[chosen], minlength=size).astype("int32")
        columns[f"first_{name}"] = first_and_last(pair_of_event[chosen], ev["ts"][chosen], size)[0]
        count_columns.append(f"n_{name}")
    first_event = np.unique(pair_of_event, return_index=True)[1]   # premier événement de chaque couple
    columns["first_time"] = ev["ts"][first_event]
    if ev["category"] is not None:
        columns["category"] = ev["category"][first_event]
    if ev["price"] is not None:
        columns["price_first"] = ev["price"][first_event]
    case_items = pd.DataFrame(columns)
    case_items["n_events"] = case_items[count_columns].sum(axis=1).astype("int32")
    return case_items


def build_cases(ev, case_items):
    size = len(ev["case_values"])
    columns = {"case": np.arange(size, dtype="int32")}
    for code, name in enumerate(ev["names"]):
        columns[f"n_{name}"] = np.bincount(ev["case"][ev["act"] == code], minlength=size).astype("int32")
    columns["n_items"] = np.bincount(case_items["case"], minlength=size).astype("int32")
    columns["first_time"], columns["last_time"] = first_and_last(ev["case"], ev["ts"], size)
    cases = pd.DataFrame(columns)
    cases["n_events"] = cases[[f"n_{name}" for name in ev["names"]]].sum(axis=1).astype("int32")
    cases["duration_s"] = (cases["last_time"] - cases["first_time"]) / 1000
    return cases


def build_journeys(path, profile):
    """Lit un fichier d'événements et retourne (ev, infos, case_items, cases)."""
    df = engine.read_events(path, profile)
    ev, infos = engine.build_events(df, profile)
    del df
    case_items = build_case_items(ev)
    return ev, infos, case_items, build_cases(ev, case_items)


def quantiles_text(values, unit=""):
    q50, q90, q99 = np.percentile(values, [50, 90, 99])
    return f"médiane={q50:g}{unit}  p90={q90:g}{unit}  p99={q99:g}{unit}  max={values.max():g}{unit}"


def print_summary(ev, infos, case_items, cases):
    print(f"Lignes lues : {infos['rows_in']:,}   événements utilisés : {infos['rows_used']:,}   "
          f"actions ignorées : {infos['ignored_actions'] or 'aucune'}")
    print(f"Cases : {len(cases):,}   items distincts : {len(ev['item_values']):,}")
    print(f"Période : {pd.to_datetime(ev['ts'].min(), unit='ms')} -> {pd.to_datetime(ev['ts'].max(), unit='ms')} (UTC)")
    print("\nÉvénements par action :")
    for code, name in enumerate(ev["names"]):
        print(f"  {name:<12} {int((ev['act'] == code).sum()):>12,}")
    print("\nNiveau case :")
    print("  événements par case : " + quantiles_text(cases["n_events"].to_numpy()))
    print("  items par case      : " + quantiles_text(cases["n_items"].to_numpy()))
    print("  durée d'un case     : " + quantiles_text(cases["duration_s"].to_numpy(), " s"))
    print(f"\nNiveau case-item : {len(case_items):,} couples")
    print(f"  {'action':<12} {'>= 1':>12} {'>= 2':>12} {'>= 3':>12} {'>= 4':>12}")
    for name in ev["names"]:
        counts = [int((case_items[f"n_{name}"] >= level).sum()) for level in (1, 2, 3, 4)]
        print(f"  {name:<12} " + " ".join(f"{count:>12,}" for count in counts))


def main():
    parser = argparse.ArgumentParser(description="Reconstruit les parcours d'un mois et affiche un résumé.")
    parser.add_argument("events_path", type=Path)
    parser.add_argument("--profile", type=Path, required=True)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", datefmt="%H:%M:%S")
    for path in (args.events_path, args.profile):
        if not path.is_file():
            log.error("Fichier introuvable : %s", path)
            sys.exit(1)
    start = time.time()
    try:
        profile = engine.load_toml(args.profile)
        engine.check_config(profile, [])
        log.info("Lecture et reconstruction des parcours : %s", args.events_path)
        ev, infos, case_items, cases = build_journeys(args.events_path, profile)
    except (OSError, ValueError, KeyError) as error:
        log.error("Reconstruction impossible : %s", error)
        sys.exit(1)
    print(f"=== Parcours : {args.events_path.name} (profil : {profile.get('dataset', {}).get('name', '?')}) ===")
    print_summary(ev, infos, case_items, cases)
    peak_mb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024
    print(f"\nDurée : {time.time() - start:.0f} s   Pic de mémoire : {peak_mb:,.0f} Mo")


if __name__ == "__main__":
    main()
