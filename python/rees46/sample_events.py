"""Échantillon PAR SESSION d'un clean_events mensuel (développement, rejeu Kafka, parité Flink).

Une session est gardée ou écartée EN ENTIER : le choix dépend du hachage de user_session (le même
que --sample-percent de load_data.py), jamais de la ligne. L'ordre du fichier d'origine (instant,
rang de l'action, source_row) est conservé, et source_row garde sa valeur d'origine : chaque événement
reste retrouvable dans le CSV source.

Lecture en flux (un million de lignes à la fois) : la mémoire reste faible quelle que soit la taille du mois.
Le fichier d'entrée n'est jamais modifié ; l'écriture passe par un fichier temporaire.

Usage (depuis le dossier python/) :
    python -m rees46.sample_events data/processed/clean_events_2019-10.parquet --percent 2
    python -m rees46.sample_events data/processed/clean_events_2019-10.parquet --percent 0.1   # essai rapide
Le pourcentage est limité à deux décimales (0,01 % = 1 « seau » de hachage sur 10 000).
"""
import argparse
import logging
import os
import sys
import time
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

from rees46 import config
from rees46.load_data import in_sample

log = logging.getLogger("sample_events")


def check_percent(percent):
    """Le hachage est découpé en 10 000 seaux : le pourcentage doit tomber pile sur un nombre entier de seaux."""
    buckets = percent * 100
    if not 0 < percent <= 100 or round(buckets) < 1 or abs(buckets - round(buckets)) > 1e-6:
        raise ValueError(f"--percent doit être compris entre 0,01 et 100, avec au plus deux décimales (reçu : {percent})")


def select_sample(df, percent):
    """Lignes dont la session tombe dans l'échantillon (sessions vides exclues)."""
    return df[in_sample(df["user_session"], percent)]


def output_name(input_path, percent):
    return f"{Path(input_path).stem}_sample{percent:g}pct.parquet"


def sample_file(input_path, output_path, percent, chunk_rows):
    """Lit le Parquet par paquets, garde les sessions de l'échantillon, écrit le résultat. Retourne les statistiques."""
    source = pq.ParquetFile(input_path)
    total_rows = source.metadata.num_rows
    kept, rows_read = [], 0
    for number, batch in enumerate(source.iter_batches(batch_size=chunk_rows), start=1):
        chunk = batch.to_pandas()
        rows_read += len(chunk)
        kept.append(select_sample(chunk, percent))
        if number % 10 == 0:
            log.info("%s lignes lues sur %s", f"{rows_read:,}", f"{total_rows:,}")
    if rows_read != total_rows:
        raise RuntimeError(f"{rows_read:,} lignes lues au lieu de {total_rows:,}")
    sample = pd.concat(kept, ignore_index=True)
    if sample.empty:
        raise ValueError("l'échantillon est vide : augmenter --percent")
    tmp_path = output_path.with_suffix(".parquet.tmp")
    try:
        sample.to_parquet(tmp_path, index=False, compression="zstd")
        written = pq.ParquetFile(tmp_path).metadata.num_rows
        if written != len(sample):
            raise RuntimeError(f"le Parquet écrit contient {written:,} lignes au lieu de {len(sample):,}")
        os.replace(tmp_path, output_path)
    finally:
        if tmp_path.exists():
            tmp_path.unlink()
    return total_rows, sample


def print_report(total_rows, sample, percent, output_path):
    print(f"=== Échantillon par session : {percent:g} % ===")
    print(f"Lignes d'entrée : {total_rows:,}   lignes gardées : {len(sample):,}  ({100 * len(sample) / total_rows:.2f} %)")
    print("(la part de lignes s'écarte un peu du pourcentage de sessions : les sessions n'ont pas toutes la même taille)")
    print(f"Sessions gardées : {sample['user_session'].nunique():,}")
    print("Événements par type :")
    for name, count in sample["event_type"].astype(str).value_counts().items():
        print(f"  {name:<18} {int(count):>10,}")
    print(f"Période : {sample['event_time'].min()} -> {sample['event_time'].max()}")
    ordered = bool((sample["event_time"].diff().dropna() >= pd.Timedelta(0)).all())
    print(f"Trié par event_time : {'oui' if ordered else 'NON'}")
    print(f"\nFichier : {output_path}")


def main():
    parser = argparse.ArgumentParser(description="Échantillon par session d'un clean_events mensuel.")
    parser.add_argument("clean_events_path", type=Path)
    parser.add_argument("--percent", type=float, default=2.0, help="pourcentage de sessions gardées (défaut : 2)")
    parser.add_argument("--output-dir", type=Path, default=config.PROCESSED_DIR)
    parser.add_argument("--chunk-rows", type=int, default=config.CHUNK_ROWS)
    parser.add_argument("--force", action="store_true", help="remplacer un fichier existant")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", datefmt="%H:%M:%S")

    if not args.clean_events_path.is_file():
        log.error("Fichier introuvable : %s", args.clean_events_path)
        sys.exit(1)
    output_path = args.output_dir / output_name(args.clean_events_path, args.percent)
    if output_path.exists() and not args.force:
        log.error("%s existe déjà (utiliser --force pour le remplacer)", output_path)
        sys.exit(1)
    start = time.time()
    try:
        check_percent(args.percent)
        args.output_dir.mkdir(parents=True, exist_ok=True)
        log.info("Échantillonnage de %s (%g %% des sessions)", args.clean_events_path.name, args.percent)
        total_rows, sample = sample_file(args.clean_events_path, output_path, args.percent, args.chunk_rows)
    except (OSError, ValueError, RuntimeError, KeyError) as error:
        log.error("Échantillonnage interrompu : %s", error)
        sys.exit(1)
    print_report(total_rows, sample, args.percent, output_path)
    print(f"Durée : {time.time() - start:.0f} s")


if __name__ == "__main__":
    main()
