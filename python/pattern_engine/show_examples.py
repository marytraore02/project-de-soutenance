"""Affiche quelques détections avec leurs événements, pour les vérifier à la main (lecture seule).

Pour chaque règle, tire au hasard (graine fixe) quelques détections puis affiche TOUS les événements
de la même clé (case, ou case + item selon la règle) ; ceux qui ont déclenché la détection sont
marqués d'une étoile (source_row entre la première et la dernière ligne source de la détection).

Usage (depuis le dossier python/) :
    python -m pattern_engine.show_examples data/processed/pattern_matches_clean_events_2019-10.parquet \
        data/processed/clean_events_2019-10.parquet --profile pattern_engine/profiles/rees46.toml \
        --per-pattern 3 | tee exemples_2019-10.txt
"""
import argparse
import logging
import sys
from pathlib import Path

import pandas as pd

from pattern_engine import engine

log = logging.getLogger("show_examples")
MAX_ROWS = 40   # nombre maximal de lignes affichées par détection


def sample_matches(matches, per_pattern, seed):
    groups = [group.sample(min(per_pattern, len(group)), random_state=seed) for _, group in matches.groupby("pattern_id")]
    return pd.concat(groups) if groups else matches.head(0)


def print_examples(matches, events, profile):
    columns = profile["columns"]
    for _, match in matches.iterrows():
        same = events[columns["case"]] == match["case_id"]
        if match["item_id"] is not None and not pd.isna(match["item_id"]):
            same &= events[columns["item"]] == match["item_id"]
        shown = events[same].sort_values([columns["timestamp"], columns["source_row"]]).copy()
        shown.insert(0, "*", shown[columns["source_row"]].between(match["first_source_row"], match["last_source_row"]).map({True: "*", False: ""}))
        print(f"\n--- {match['pattern_id']} | case {match['case_id']} | item {match['item_id']} | "
              f"{match['event_sequence']} | seuil {match['threshold_used']} | écart {match['time_difference_s']} s ---")
        print(shown.head(MAX_ROWS).to_string(index=False))
        if len(shown) > MAX_ROWS:
            print(f"... {len(shown) - MAX_ROWS} lignes de plus non affichées")


def main():
    parser = argparse.ArgumentParser(description="Exemples de détections avec leurs événements sources.")
    parser.add_argument("matches_path", type=Path)
    parser.add_argument("events_path", type=Path)
    parser.add_argument("--profile", type=Path, required=True)
    parser.add_argument("--per-pattern", type=int, default=3)
    parser.add_argument("--seed", type=int, default=0)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", datefmt="%H:%M:%S")
    for path in (args.matches_path, args.events_path, args.profile):
        if not path.is_file():
            log.error("Fichier introuvable : %s", path)
            sys.exit(1)
    try:
        profile = engine.load_toml(args.profile)
        engine.check_config(profile, [])
        columns = profile["columns"]
        sample = sample_matches(pd.read_parquet(args.matches_path), args.per_pattern, args.seed)
        wanted = [columns[role] for role in ("timestamp", "action", "case", "item", "source_row", "price") if role in columns]
        log.info("Lecture des événements de %d sessions", sample["case_id"].nunique())
        events = pd.read_parquet(args.events_path, columns=wanted, filters=[(columns["case"], "in", sample["case_id"].unique().tolist())])
    except (OSError, ValueError, KeyError) as error:
        log.error("Lecture impossible : %s", error)
        sys.exit(1)
    print_examples(sample, events, profile)


if __name__ == "__main__":
    main()
