"""Indicateurs descriptifs des parcours (générique : actions logiques du profil du moteur).

Deux commandes (depuis le dossier python/) :

  report : indicateurs d'un mois
      python -m pattern_engine.indicators report data/processed/clean_events_2019-10.parquet \
          --profile pattern_engine/profiles/rees46.toml | tee rapport_indicateurs_2019-10.txt

  bounds : quartiles des prix > 0 sur un ou plusieurs mois, à recopier dans le profil
      python -m pattern_engine.indicators bounds data/processed/clean_events_2019-10.parquet \
          data/processed/clean_events_2019-11.parquet --profile pattern_engine/profiles/rees46.toml

Les tranches de prix du rapport utilisent price_bounds, dans une section facultative du profil :
    [analysis]
    price_bounds = [q25, q50, q75]
Un délai est mesuré entre le premier événement de départ et le premier événement d'arrivée d'un
couple (case, item). Si le premier événement d'arrivée précède celui de départ, le couple est compté
à part (« inversé ») et exclu de la distribution.
"""
import argparse
import logging
import resource
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

from pattern_engine import engine
from pattern_engine.build_journeys import build_journeys

log = logging.getLogger("indicators")
QUANTILES = [1, 5, 25, 50, 75, 90, 95, 99]


def check_indicator_config(config, profile):
    names = set(profile["actions"])
    used = list(config.get("repeat_gaps", [])) + [end for item in config.get("interval", []) for end in (item.get("from"), item.get("to"))]
    unknown = sorted({str(name) for name in used if name not in names})
    if unknown:
        raise ValueError(f"indicateurs : actions inconnues du profil : {unknown}")


def describe(values):
    """Effectif et quantiles d'un tableau de durées en secondes."""
    if len(values) == 0:
        return "aucune valeur"
    quantiles = np.percentile(values, QUANTILES)
    text = "  ".join(f"p{level}={value:g}" for level, value in zip(QUANTILES, quantiles))
    return f"n={len(values):,}  {text}  max={values.max():g}"


def transition_counts(ev):
    """Transitions entre événements consécutifs d'un même case (lignes = avant, colonnes = après)."""
    order = np.argsort(ev["case"], kind="stable")   # conserve l'ordre chronologique dans chaque case
    codes, cases = ev["act"][order].astype("int64"), ev["case"][order]
    same_case = cases[1:] == cases[:-1]
    size = len(ev["names"])
    counts = np.bincount(codes[:-1][same_case] * size + codes[1:][same_case], minlength=size * size)
    return pd.DataFrame(counts.reshape(size, size), index=ev["names"], columns=ev["names"])


def interval_delays(case_items, from_action, to_action):
    """Délais en secondes entre le premier `from_action` et le premier `to_action` d'un couple."""
    first_from, first_to = case_items[f"first_{from_action}"], case_items[f"first_{to_action}"]
    both = first_from.notna() & first_to.notna()
    delay = (first_to[both] - first_from[both]).to_numpy() / 1000
    return delay[delay >= 0], int((delay < 0).sum())


def repeat_gaps(ev, action):
    """Écarts en secondes entre répétitions consécutives d'une action pour un même (case, item)."""
    code = ev["names"].index(action)
    chosen = pd.DataFrame({"case": ev["case"], "item": ev["item"], "ts": ev["ts"]})[ev["act"] == code]
    return chosen.groupby(["case", "item"], sort=False)["ts"].diff().dropna().to_numpy() / 1000


def price_tranches(prices, bounds):
    """Libellé de tranche de chaque prix ; les prix <= 0 forment une modalité à part."""
    labels = ["prix = 0", f"0 < prix <= {bounds[0]:g}"]
    labels += [f"{low:g} < prix <= {high:g}" for low, high in zip(bounds[:-1], bounds[1:])]
    labels += [f"prix > {bounds[-1]:g}", "prix manquant"]
    prices = prices.to_numpy()
    position = np.where(prices <= 0, 0, 1 + np.searchsorted(bounds, prices, side="left"))
    position = np.where(np.isnan(prices), len(labels) - 1, position)
    return pd.Series(np.array(labels, dtype=object)[position])


def breakdown(case_items, groups, names, top=None):
    """Nombre de couples par groupe, et combien contiennent chaque action."""
    table = pd.DataFrame({"couples": 1}, index=case_items.index)
    for name in names:
        table[f"avec_{name}"] = (case_items[f"n_{name}"] > 0).astype(int)
    table[f"{names[0]}_>=2"] = (case_items[f"n_{names[0]}"] >= 2).astype(int)
    result = table.groupby(np.asarray(groups)).sum().sort_values("couples", ascending=False)
    return result.head(top) if top else result


def compute_price_bounds(paths, price_column):
    prices = np.concatenate([pq.read_table(path, columns=[price_column])[price_column].to_numpy() for path in paths])
    prices = prices[prices > 0]
    return [round(float(value), 2) for value in np.quantile(prices, [0.25, 0.5, 0.75])]


def category_labels(path, profile):
    """Libellé de chaque clé de catégorie (premier libellé non nul) ; vide si le profil n'en déclare pas."""
    columns = profile["columns"]
    if "category" not in columns or "category_label" not in columns:
        return {}
    table = pq.read_table(path, columns=[columns["category"], columns["category_label"]],
                          read_dictionary=[columns["category_label"]])
    pairs = table.to_pandas().drop_duplicates().dropna().drop_duplicates(subset=columns["category"])
    return dict(zip(pairs.iloc[:, 0], pairs.iloc[:, 1].astype(str)))


def print_report(ev, case_items, config, profile, labels):
    names = ev["names"]
    print("=== 1. Transitions entre événements consécutifs d'un même case ===")
    print(transition_counts(ev).to_string())

    print("\n=== 2. Délais entre actions d'un couple (case, item), en secondes ===")
    for interval in config.get("interval", []):
        delays, inverted = interval_delays(case_items, interval["from"], interval["to"])
        print(f"{interval['from']} -> {interval['to']} : {describe(delays)}")
        print(f"    à la même seconde : {int((delays == 0).sum()):,}   premier 'to' avant premier 'from' (exclus) : {inverted:,}")

    print("\n=== 3. Écarts entre répétitions d'une même action (même case, même item), en secondes ===")
    for name in config.get("repeat_gaps", []):
        print(f"{name} : {describe(repeat_gaps(ev, name))}")

    if "price_first" in case_items.columns:
        print("\n=== 4. Couples par tranche de prix (prix du premier événement du couple) ===")
        bounds = profile.get("analysis", {}).get("price_bounds")
        if bounds:
            print(breakdown(case_items, price_tranches(case_items["price_first"], bounds), names).to_string())
        else:
            print("price_bounds absent du profil : tranches non définies (voir la commande 'bounds').")
    if "category" in case_items.columns:
        print("\n=== 5. Couples par catégorie (15 plus fréquentes) ===")
        full = breakdown(case_items, case_items["category"], names)
        top = full.head(15).copy()
        top.index = [f"{key} ({labels.get(key, 'inconnue')})" for key in top.index]
        print(top.to_string())
        if "add" in names and "complete" in names:
            only_complete = full[(full["avec_add"] == 0) & (full["avec_complete"] > 0)]
            print(f"\nCatégories avec au moins un couple acheté mais AUCUN ajout au panier observé : "
                  f"{len(only_complete):,} sur {len(full):,}")
            print(f"  couples achetés concernés : {int(only_complete['avec_complete'].sum()):,} sur "
                  f"{int(full['avec_complete'].sum()):,}")


def main():
    parser = argparse.ArgumentParser(description="Indicateurs descriptifs des parcours.")
    subcommands = parser.add_subparsers(dest="command", required=True)
    report = subcommands.add_parser("report", help="indicateurs d'un mois")
    report.add_argument("events_path", type=Path)
    report.add_argument("--indicators", type=Path, default=Path(__file__).with_name("indicators.toml"))
    bounds = subcommands.add_parser("bounds", help="quartiles des prix > 0")
    bounds.add_argument("events_paths", type=Path, nargs="+")
    for sub in (report, bounds):
        sub.add_argument("--profile", type=Path, required=True)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", datefmt="%H:%M:%S")

    inputs = [args.profile] + ([args.events_path, args.indicators] if args.command == "report" else args.events_paths)
    for path in inputs:
        if not path.is_file():
            log.error("Fichier introuvable : %s", path)
            sys.exit(1)
    start = time.time()
    try:
        profile = engine.load_toml(args.profile)
        engine.check_config(profile, [])
        if args.command == "bounds":
            if "price" not in profile["columns"]:
                raise ValueError("le profil ne déclare pas de colonne price")
            values = compute_price_bounds(args.events_paths, profile["columns"]["price"])
            print("Quartiles des prix > 0 : à recopier dans le profil")
            print(f"[analysis]\nprice_bounds = {values}")
            return
        config = engine.load_toml(args.indicators)
        check_indicator_config(config, profile)
        log.info("Reconstruction des parcours : %s", args.events_path)
        ev, infos, case_items, cases = build_journeys(args.events_path, profile)
        labels = category_labels(args.events_path, profile)
        print(f"=== Indicateurs : {args.events_path.name} ===\n")
        print_report(ev, case_items, config, profile, labels)
    except (OSError, ValueError, KeyError) as error:
        log.error("Calcul impossible : %s", error)
        sys.exit(1)
    peak_mb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024
    print(f"\nDurée : {time.time() - start:.0f} s   Pic de mémoire : {peak_mb:,.0f} Mo")


if __name__ == "__main__":
    main()
