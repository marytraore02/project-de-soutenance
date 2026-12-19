"""Conversion d'un CSV REES46 mensuel en fichier Parquet typé.

- Le CSV n'est jamais modifié ; aucune ligne n'est supprimée ni corrigée ici
  (le nettoyage est fait dans clean_data.py).
- Une valeur illisible devient nulle et est comptée dans le journal.
- Colonne ajoutée : source_row = numéro de la ligne de données dans le CSV
  (0 = première ligne après l'en-tête ; ligne du fichier = source_row + 2).
  Elle permet de retrouver chaque événement source et de départager des
  événements simultanés selon leur ordre dans le fichier.
- Pour le développement, --sample-percent garde un échantillon PAR SESSION
  (hachage de user_session) : les séquences d'une session ne sont jamais coupées.

Usage (depuis le dossier python/) :
    python -m rees46.load_data /chemin/2019-Octobre.csv
    python -m rees46.load_data /chemin/2019-Octobre.csv --sample-percent 1
"""
import argparse
import logging
import os
import re
import sys
import time
from collections import Counter
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from rees46 import config

log = logging.getLogger("load_data")

INTEGER_PATTERN = r"-?(\d{1,18}|[0-8]\d{18})"   # borne prudente : tient toujours dans un int64
CATEGORICAL_COLUMNS = ["event_type", "category_code", "brand"]

SCHEMA = pa.schema([
    ("source_row", pa.int64()),
    ("event_time", pa.timestamp("s", tz="UTC")),
    ("event_type", pa.string()),
    ("product_id", pa.int64()),
    ("category_id", pa.int64()),
    ("category_code", pa.string()),
    ("brand", pa.string()),
    ("price", pa.float64()),
    ("user_id", pa.int64()),
    ("user_session", pa.string()),
])


def read_parquet(path, columns=None):
    """Relit un Parquet produit ici ; les colonnes textuelles répétitives sont lues en catégories."""
    categorical = [name for name in CATEGORICAL_COLUMNS if columns is None or name in columns]
    return pq.read_table(path, columns=columns, read_dictionary=categorical).to_pandas()


def in_sample(sessions, percent):
    """Vrai pour les lignes dont la session tombe dans l'échantillon (sessions vides exclues)."""
    bucket = pd.util.hash_pandas_object(sessions, index=False).to_numpy() % 10_000
    return (bucket < round(percent * 100)) & sessions.notna().to_numpy()   # round : 0.29 * 100 = 28.999… en flottant


def convert_chunk(chunk, row_numbers, invalid):
    """Table Arrow typée à partir d'un chunk de texte ; les valeurs illisibles sont comptées dans `invalid`."""
    parsed = pd.to_datetime(chunk["event_time"], format=config.DATE_FORMAT, errors="coerce")
    invalid["event_time"] += int(parsed.isna().sum() - chunk["event_time"].isna().sum())
    columns = {
        "source_row": pa.array(row_numbers),
        "event_time": pa.array(parsed.dt.tz_localize("UTC"), from_pandas=True).cast(pa.timestamp("s", tz="UTC")),
    }
    for name in ("product_id", "category_id", "user_id"):
        text = chunk[name]
        valid = text.fillna("").str.fullmatch(INTEGER_PATTERN)
        invalid[name] += int((text.notna() & ~valid).sum())
        columns[name] = pa.array(text.where(valid), type=pa.string(), from_pandas=True).cast(pa.int64())
    price = pd.to_numeric(chunk["price"], errors="coerce")
    invalid["price"] += int(price.isna().sum() - chunk["price"].isna().sum())
    columns["price"] = pa.array(price, type=pa.float64(), from_pandas=True)
    for name in ("event_type", "category_code", "brand", "user_session"):
        columns[name] = pa.array(chunk[name], type=pa.string(), from_pandas=True)
    return pa.Table.from_pydict(columns, schema=SCHEMA)


def convert(csv_path, output_dir, sample_percent, force):
    start = time.time()
    header = list(pd.read_csv(csv_path, nrows=0).columns)
    missing = [name for name in config.CSV_COLUMNS if name not in header]
    if missing:
        raise ValueError(f"colonnes absentes du CSV : {missing}")

    reader = pd.read_csv(csv_path, dtype=str, keep_default_na=False, na_values=[""],
                         chunksize=config.CHUNK_ROWS)   # ligne mal formée -> erreur (numérotation exacte)
    invalid, unknown_types = Counter(), 0
    rows_read = rows_written = 0
    first_time = last_time = None
    writer = tmp_path = final_path = None
    try:
        for number, chunk in enumerate(reader, start=1):
            chunk = chunk[config.CSV_COLUMNS]
            row_numbers = np.arange(rows_read, rows_read + len(chunk), dtype="int64")
            rows_read += len(chunk)

            if writer is None:   # le mois est lu dans la première date du fichier
                first_date = chunk["event_time"].dropna().iloc[0]
                month = first_date[:7] if re.fullmatch(r"\d{4}-\d{2}", first_date[:7]) else "inconnu"
                suffix = f"_sample{sample_percent:g}pct" if sample_percent else ""
                final_path = output_dir / f"rees46_{month}{suffix}.parquet"
                if final_path.exists() and not force:
                    raise FileExistsError(f"{final_path} existe déjà (utiliser --force pour le remplacer)")
                output_dir.mkdir(parents=True, exist_ok=True)
                tmp_path = final_path.with_suffix(".parquet.tmp")
                writer = pq.ParquetWriter(tmp_path, SCHEMA, compression="zstd")
                log.info("Écriture vers %s", final_path)

            if sample_percent:
                keep = in_sample(chunk["user_session"], sample_percent)
                chunk, row_numbers = chunk[keep], row_numbers[keep]
            if len(chunk):
                unknown_types += int((~chunk["event_type"].isin(config.EVENT_TYPES)).sum())
                table = convert_chunk(chunk, row_numbers, invalid)
                writer.write_table(table)
                rows_written += len(table)
                bounds = pc.min_max(table["event_time"])   # ignore les valeurs nulles
                low, high = bounds["min"].as_py(), bounds["max"].as_py()
                if low is not None:
                    first_time = low if first_time is None else min(first_time, low)
                    last_time = high if last_time is None else max(last_time, high)
            log.info("chunk %d : %s lignes lues, %s écrites", number, f"{rows_read:,}", f"{rows_written:,}")

        if writer is None:
            raise ValueError("le CSV ne contient aucune ligne de données")
        writer.close()
        writer = None
        if pq.ParquetFile(tmp_path).metadata.num_rows != rows_written:
            raise RuntimeError("le nombre de lignes du Parquet ne correspond pas au nombre de lignes écrites")
        os.replace(tmp_path, final_path)
    finally:
        if writer is not None:
            writer.close()
        if tmp_path is not None and tmp_path.exists():
            tmp_path.unlink()

    log.info("Terminé en %.0f s : %s lignes lues, %s écrites -> %s (%.2f Go)", time.time() - start,
             f"{rows_read:,}", f"{rows_written:,}", final_path, final_path.stat().st_size / 1e9)
    log.info("Période couverte : %s -> %s", first_time, last_time)
    log.info("Valeurs illisibles rendues nulles : %s", dict(invalid) or "aucune")
    log.info("Lignes dont event_type est hors catalogue %s : %s", config.EVENT_TYPES, f"{unknown_types:,}")


def main():
    parser = argparse.ArgumentParser(description="Convertit un CSV REES46 en Parquet typé.")
    parser.add_argument("csv_path", type=Path)
    parser.add_argument("--output-dir", type=Path, default=config.PROCESSED_DIR)
    parser.add_argument("--sample-percent", type=float, default=None,
                        help="garder cet pourcentage de sessions (ex. 1 pour 1 %%), pour le développement")
    parser.add_argument("--force", action="store_true", help="remplacer un Parquet existant")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", datefmt="%H:%M:%S")
    if not args.csv_path.is_file():
        log.error("Fichier introuvable : %s", args.csv_path)
        sys.exit(1)
    try:
        convert(args.csv_path, args.output_dir, args.sample_percent, args.force)
    except (OSError, ValueError, RuntimeError, UnicodeDecodeError,
            pd.errors.ParserError, pd.errors.EmptyDataError) as error:
        log.error("Conversion interrompue : %s", error)
        sys.exit(1)


if __name__ == "__main__":
    main()
