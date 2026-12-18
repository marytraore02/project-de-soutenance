"""Nettoyage mensuel : rees46_AAAA-MM.parquet -> clean_events_AAAA-MM.parquet.

Règles, appliquées dans cet ordre (le Parquet d'entrée n'est jamais modifié) :
1. Doublons exacts (les 9 colonnes de la source identiques) : seule la première
   occurrence est gardée. Un doublon peut être un double clic ou une quantité
   commandée : la source ne permet pas de trancher.
2. Lignes sans user_session retirées (aucune règle session-produit possible).
3. Tri par event_time ; à la même seconde : view < cart < remove_from_cart < purchase
   (config.EVENT_TYPE_RANK), puis ordre du fichier (source_row).

Colonnes ajoutées (aucune ligne supprimée pour ces deux raisons) :
- price_not_positive : prix <= 0.
- ambiguous_order : l'événement partage sa seconde avec un événement d'un AUTRE type,
  pour le même produit dans la même session. Leur ordre repose sur la convention du point 3.

Les lignes retirées restent retrouvables dans le Parquet d'entrée grâce à source_row.
Le rapport (stdout) contient aussi des mesures sur les prix et les catégories.

Usage (depuis le dossier python/) :
    python -m rees46.clean_data data/processed/rees46_2019-10.parquet | tee rapport_clean_2019-10.txt
"""
import argparse
import logging
import os
import resource
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd

from rees46 import config
from rees46.load_data import read_parquet

log = logging.getLogger("clean_data")


def drop_exact_duplicates(df):
    duplicated = df.duplicated(subset=config.CSV_COLUMNS, keep="first")
    removed_by_type = df.loc[duplicated, "event_type"].value_counts()
    return df[~duplicated], removed_by_type[removed_by_type > 0].to_dict()


def drop_missing_session(df):
    has_session = df["user_session"].notna()
    return df[has_session], int((~has_session).sum())


def event_ranks(event_type):
    """Rang de départage de chaque événement (tableau numpy, même ordre que df)."""
    unknown = [name for name in event_type.cat.categories if name not in config.EVENT_TYPE_RANK]
    codes = event_type.cat.codes.to_numpy()
    if unknown or (len(codes) and codes.min() < 0):
        raise ValueError(f"event_type absent ou hors catalogue : {unknown or 'valeur manquante'}")
    by_category = np.array([config.EVENT_TYPE_RANK[name] for name in event_type.cat.categories], dtype="int8")
    return by_category[codes]


def time_key(df):
    """event_time en entiers (même unité pour toutes les lignes) : sert au tri et aux regroupements."""
    return df["event_time"].dt.tz_localize(None).to_numpy().astype("int64")


def sort_events(df):
    """Tri déterministe. Retourne le DataFrame trié, ses rangs et sa clé de temps."""
    rank, key = event_ranks(df["event_type"]), time_key(df)
    order = np.lexsort((df["source_row"].to_numpy(), rank, key))
    return df.iloc[order].reset_index(drop=True), rank[order], key[order]


def flag_ambiguous_order(df, rank, key):
    keys = pd.DataFrame({"session": pd.factorize(df["user_session"])[0],
                         "product": df["product_id"].to_numpy(), "time": key, "rank": rank})
    grouped = keys.groupby(["session", "product", "time"], sort=False)["rank"]
    return (grouped.transform("min") != grouped.transform("max")).to_numpy()


def clean(df):
    """Applique les règles de nettoyage. Retourne (clean_events, statistiques)."""
    stats = {"rows_in": len(df)}
    df, stats["duplicates_by_type"] = drop_exact_duplicates(df)
    df, stats["missing_session"] = drop_missing_session(df)
    df, rank, key = sort_events(df)
    df["price_not_positive"] = (df["price"] <= 0).to_numpy()
    df["ambiguous_order"] = flag_ambiguous_order(df, rank, key)
    stats["rows_out"] = len(df)
    return df, stats


# --------------------------------------------------------------------------
# Rapport
# --------------------------------------------------------------------------
def pct(part, total):
    return f"{100 * part / total:.2f} %" if total else "n/a"


def report_cleaning(stats):
    print("=== 1. Nettoyage ===")
    duplicates = sum(stats["duplicates_by_type"].values())
    print(f"Lignes en entrée                    : {stats['rows_in']:,}")
    print(f"Doublons exacts retirés             : {duplicates:,}  {stats['duplicates_by_type']}")
    print(f"Lignes sans user_session retirées   : {stats['missing_session']:,}")
    print(f"Lignes en sortie (clean_events)     : {stats['rows_out']:,}")


def report_prices(df):
    print("\n=== 2. Prix <= 0 (lignes conservées, colonne price_not_positive) ===")
    price = df["price"]
    print(f"Prix égal à 0 : {int((price == 0).sum()):,}   Prix négatif : {int((price < 0).sum()):,}   Prix minimum : {price.min():g}")
    flagged = df.loc[df["price_not_positive"], "event_type"].value_counts()
    totals = df["event_type"].value_counts()
    for name in config.EVENT_TYPES:
        if totals.get(name, 0):
            print(f"  {name:<18} {int(flagged.get(name, 0)):>10,}  {pct(int(flagged.get(name, 0)), int(totals[name]))}")


def report_categories(df):
    print("\n=== 3. Lien category_id / category_code ===")
    pairs = df[["category_id", "category_code"]].drop_duplicates()
    by_id = pairs.groupby("category_id", observed=True)["category_code"].agg(
        codes="nunique", has_missing=lambda codes: bool(codes.isna().any()))
    ids_per_code = pairs.dropna().groupby("category_code", observed=True)["category_id"].nunique()
    print(f"category_id distincts : {len(by_id):,}   category_code distincts : {len(ids_per_code):,}")
    print(f"category_id avec plusieurs category_code          : {int((by_id['codes'] > 1).sum()):,}")
    print(f"category_id dont le code est toujours absent      : {int(((by_id['codes'] == 0)).sum()):,}")
    print(f"category_id avec code tantôt présent, tantôt absent: {int(((by_id['codes'] > 0) & by_id['has_missing']).sum()):,}")
    print(f"category_code associés à plusieurs category_id    : {int((ids_per_code > 1).sum()):,}")
    for category_id in by_id.index[by_id["codes"] > 1][:3]:
        shown = pairs.loc[pairs["category_id"] == category_id, "category_code"].dropna().astype(str).tolist()
        print(f"  exemple : category_id {category_id} -> {shown}")


def report_ambiguous(df):
    print("\n=== 4. Événements de même seconde, même produit, même session, types différents ===")
    flagged = df.loc[df["ambiguous_order"], "event_type"].value_counts()
    print(f"Événements marqués ambiguous_order : {int(df['ambiguous_order'].sum()):,}")
    for name, count in flagged.items():
        if count:
            print(f"  {name:<18} {int(count):>10,}")


def report_sessions(df):
    print("\n=== 5. Contenu de clean_events ===")
    print(f"Sessions : {df['user_session'].nunique():,}   Utilisateurs : {df['user_id'].nunique():,}   Produits : {df['product_id'].nunique():,}")
    print(f"Période : {df['event_time'].min()} -> {df['event_time'].max()}")


# --------------------------------------------------------------------------
def main():
    parser = argparse.ArgumentParser(description="Nettoie un Parquet mensuel REES46.")
    parser.add_argument("parquet_path", type=Path)
    parser.add_argument("--output-dir", type=Path, default=config.PROCESSED_DIR)
    parser.add_argument("--force", action="store_true", help="remplacer un fichier de sortie existant")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", datefmt="%H:%M:%S")

    if not args.parquet_path.is_file():
        log.error("Fichier introuvable : %s", args.parquet_path)
        sys.exit(1)
    output_path = args.output_dir / (args.parquet_path.stem.replace("rees46_", "clean_events_") + ".parquet")
    if output_path.exists() and not args.force:
        log.error("%s existe déjà (utiliser --force pour le remplacer)", output_path)
        sys.exit(1)

    start = time.time()
    tmp_path = output_path.with_suffix(".parquet.tmp")
    try:
        log.info("Lecture de %s", args.parquet_path)
        df = read_parquet(args.parquet_path)
        log.info("%s lignes lues ; nettoyage", f"{len(df):,}")
        df, stats = clean(df)
        args.output_dir.mkdir(parents=True, exist_ok=True)
        log.info("Écriture de %s lignes vers %s", f"{len(df):,}", output_path)
        df.to_parquet(tmp_path, index=False, compression="zstd")
        written = len(pd.read_parquet(tmp_path, columns=["source_row"]))
        if written != len(df):
            raise RuntimeError(f"le Parquet écrit contient {written:,} lignes au lieu de {len(df):,}")
        os.replace(tmp_path, output_path)
    except (OSError, ValueError, KeyError, RuntimeError) as error:
        log.error("Nettoyage interrompu : %s", error)
        sys.exit(1)
    finally:
        if tmp_path.exists():
            tmp_path.unlink()

    report_cleaning(stats)
    report_prices(df)
    report_categories(df)
    report_ambiguous(df)
    report_sessions(df)
    peak_mb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024
    print(f"\nDurée : {time.time() - start:.0f} s   Pic de mémoire : {peak_mb:,.0f} Mo")


if __name__ == "__main__":
    main()
