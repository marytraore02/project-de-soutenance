"""Applique le catalogue de règles à un fichier d'événements (Parquet ou CSV) décrit par un profil.

Écrit, à côté de la sortie : pattern_matches_<nom>.parquet (une ligne par détection) et
pattern_run_<nom>.json (profil, règles, empreintes SHA-256, versions, synthèse) pour reproduire le run.
Le fichier d'entrée n'est jamais modifié. Un résultat existant n'est remplacé qu'avec --force.

Usage (depuis le dossier python/) :
    python -m pattern_engine.run_detection data/processed/clean_events_2019-10.parquet \
        --profile pattern_engine/profiles/rees46.toml --rules pattern_engine/rules.toml
"""
import argparse
import hashlib
import json
import logging
import os
import resource
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from pattern_engine import engine

log = logging.getLogger("run_detection")


def sha256(path):
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def main():
    parser = argparse.ArgumentParser(description="Détection de motifs comportementaux.")
    parser.add_argument("events_path", type=Path)
    parser.add_argument("--profile", type=Path, required=True)
    parser.add_argument("--rules", type=Path, default=Path(__file__).with_name("rules.toml"))
    parser.add_argument("--output-dir", type=Path, default=Path("data/processed"))
    parser.add_argument("--force", action="store_true", help="remplacer des résultats existants")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", datefmt="%H:%M:%S")

    for path in (args.events_path, args.profile, args.rules):
        if not path.is_file():
            log.error("Fichier introuvable : %s", path)
            sys.exit(1)
    matches_path = args.output_dir / f"pattern_matches_{args.events_path.stem}.parquet"
    run_path = args.output_dir / f"pattern_run_{args.events_path.stem}.json"
    if (matches_path.exists() or run_path.exists()) and not args.force:
        log.error("Résultats déjà présents dans %s (utiliser --force pour les remplacer)", args.output_dir)
        sys.exit(1)

    start = time.time()
    try:
        profile, rules = engine.load_toml(args.profile), engine.load_toml(args.rules)["rule"]
        engine.check_config(profile, rules)
        log.info("Lecture de %s", args.events_path)
        df = engine.read_events(args.events_path, profile)
        events, infos = engine.build_events(df, profile)
        del df
        log.info("%s événements utilisés sur %s ; actions ignorées : %s", f"{infos['rows_used']:,}",
                 f"{infos['rows_in']:,}", infos["ignored_actions"] or "aucune")
        matches = engine.detect_all(events, rules)
        summary = engine.summarize(matches, rules)
        args.output_dir.mkdir(parents=True, exist_ok=True)
        matches.to_parquet(matches_path, index=False, compression="zstd")
    except (OSError, ValueError, KeyError) as error:
        log.error("Détection interrompue : %s", error)
        sys.exit(1)

    elapsed = time.time() - start
    record = {
        "run_time_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "input": {"path": str(args.events_path), "size_bytes": args.events_path.stat().st_size, **infos},
        "files_sha256": {"profile": sha256(args.profile), "rules": sha256(args.rules)},
        "profile": profile, "rules": rules, "summary": summary,
        "versions": {"python": sys.version.split()[0], "pandas": pd.__version__},
        "elapsed_s": round(elapsed, 1),
        "peak_memory_mb": round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024),
    }
    run_path.write_text(json.dumps(record, indent=2, ensure_ascii=False, default=str), encoding="utf-8")

    print(f"=== Détections : {args.events_path.name} ({len(matches):,} lignes) ===")
    for line in summary:
        print(f"{line['pattern_id']:<34} détections {line['matches']:>11,}  cas {line['cases']:>11,}  éléments {line['items']:>9,}"
              f"  délai médian {line['median_time_difference_s']}  p90 {line['p90_time_difference_s']}")
        for threshold, counts in line.get("by_threshold", {}).items():
            print(f"    seuil >= {threshold} : {counts['matches']:,}  (avec 'until' observé : {counts['with_until']:,} ; sans : {counts['without_until']:,})")
    print(f"\nRésultats : {matches_path}\nTraçabilité : {run_path}")
    print(f"Durée : {elapsed:.0f} s   Pic de mémoire : {record['peak_memory_mb']:,} Mo")


if __name__ == "__main__":
    main()
