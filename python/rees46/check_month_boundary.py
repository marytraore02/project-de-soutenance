"""Mesure en LECTURE SEULE des user_session présents dans deux mois consécutifs.

Sert à décider comment traiter la frontière entre deux mois (un identifiant de
session peut se retrouver dans les deux fichiers). Ne lit que user_session et
event_type ; n'écrit rien.

Usage (depuis le dossier python/) :
    python -m rees46.check_month_boundary data/processed/clean_events_2019-10.parquet \
        data/processed/clean_events_2019-11.parquet | tee rapport_frontiere.txt
"""
import argparse
import logging
import sys
from pathlib import Path

import pandas as pd

from rees46.load_data import read_parquet

log = logging.getLogger("check_month_boundary")


def pct(part, total):
    return f"{100 * part / total:.2f} %" if total else "n/a"


def boundary_report(first, second):
    """Lignes de rapport à partir des colonnes user_session et event_type de deux mois."""
    first_sessions = pd.Index(first["user_session"].unique())
    second_sessions = pd.Index(second["user_session"].unique())
    common = first_sessions.intersection(second_sessions)
    lines = [f"Sessions : premier mois {len(first_sessions):,} | second mois {len(second_sessions):,}",
             f"Sessions présentes dans les deux mois : {len(common):,}  "
             f"({pct(len(common), len(first_sessions))} du premier mois, {pct(len(common), len(second_sessions))} du second)"]
    for label, month in (("premier mois", first), ("second mois", second)):
        in_common = month["user_session"].isin(common)
        counts = month.loc[in_common, "event_type"].value_counts()
        detail = ", ".join(f"{name}: {int(counts[name]):,}" for name in counts.index if counts[name])
        lines.append(f"Événements de ces sessions dans le {label} : {int(in_common.sum()):,} "
                     f"({pct(int(in_common.sum()), len(month))} du mois) -> {detail}")
    cart_first = set(first.loc[first["event_type"] == "cart", "user_session"]) & set(common)
    purchase_second = set(second.loc[second["event_type"] == "purchase", "user_session"]) & set(common)
    lines.append(f"Sessions communes avec cart le premier mois ET purchase le second : {len(cart_first & purchase_second):,}")
    return lines


def main():
    parser = argparse.ArgumentParser(description="Sessions communes à deux mois consécutifs.")
    parser.add_argument("first_month", type=Path)
    parser.add_argument("second_month", type=Path)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", datefmt="%H:%M:%S")
    for path in (args.first_month, args.second_month):
        if not path.is_file():
            log.error("Fichier introuvable : %s", path)
            sys.exit(1)
    try:
        columns = ["user_session", "event_type"]
        log.info("Lecture de %s et %s", args.first_month.name, args.second_month.name)
        first = read_parquet(args.first_month, columns=columns)
        second = read_parquet(args.second_month, columns=columns)
    except (OSError, ValueError, KeyError) as error:
        log.error("Lecture impossible : %s", error)
        sys.exit(1)
    print(f"=== Frontière {args.first_month.name} / {args.second_month.name} ===")
    print("\n".join(boundary_report(first, second)))


if __name__ == "__main__":
    main()
