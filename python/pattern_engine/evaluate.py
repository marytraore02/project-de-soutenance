"""Association entre des vues répétées et l'achat observé du même produit (par mois, descriptive).

Unité d'analyse : le couple (case, item) = (session, produit). Plan « à repère » (landmark), choisi pour
éviter un biais mécanique : si l'exposition était comptée « avant l'achat », les couples qui achètent verraient
leur fenêtre d'observation interrompue par l'achat et auraient moins de vues, ce qui fabriquerait une association
négative même sans aucun lien réel (vérifié sur des données aléatoires).
Pour un délai L (landmarks_s) :
- Exposition : nombre de vues du produit dans les L secondes qui suivent la première vue du couple ;
  exposé au seuil t si ce nombre est >= t.
- Cohorte : couples vus au moins une fois, SANS achat à la fin de cette fenêtre (donc encore « à risque »).
- Résultat : au moins un achat du même produit dans la même session, après la fenêtre.
Trois lectures sont données, car la première est biaisée vers le haut : elle compte des sessions déjà terminées
pendant la fenêtre, qui ne peuvent pas avoir d'achat ensuite par construction.
  A. tous les couples encore à risque ;
  B. seulement ceux dont la session a encore un événement après la fenêtre (même possibilité d'achat pour tous) ;
  C. contrôle négatif sur la cohorte B : même exposition, mais résultat = achat d'un AUTRE produit dans la session.
     Si l'association est aussi forte qu'avec le même produit, elle reflète surtout l'engagement de la session et non
     l'intérêt pour ce produit.
Mesures : taux d'achat des exposés et des non-exposés, odds ratio (Woolf, IC 95 %), khi-deux, puis odds ratio de
Mantel-Haenszel après stratification sur chaque facteur de confusion possible (prix, catégorie, popularité du
produit, semaine) et sur leur combinaison. Le premier délai de la liste est le principal ; les autres servent à
l'analyse de sensibilité.

Limites à citer : association et non causalité ; intention d'achat initiale non observée ; avec des millions de
couples, la significativité est acquise d'avance et seule la taille de l'effet est informative ; les achats peuvent
avoir lieu dans une autre session ; octobre et novembre ne sont jamais fusionnés.

Usage (depuis le dossier python/) :
    python -m pattern_engine.evaluate data/processed/clean_events_2019-10.parquet \
        --profile pattern_engine/profiles/rees46.toml | tee evaluation_2019-10.txt
"""
import argparse
import logging
import math
import resource
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd

from pattern_engine import engine
from pattern_engine.build_journeys import build_journeys
from pattern_engine.indicators import price_tranches

log = logging.getLogger("evaluate")
WEEK_MS = 7 * 24 * 3600 * 1000


def landmark_exposure(ev, case_items, cases, action, outcome, landmark_s):
    """Pour chaque couple : cohorte A (à risque), cohorte B (session encore active), vues dans la fenêtre, fin de fenêtre."""
    n_items, size = len(ev["item_values"]), len(case_items)
    pair_keys = case_items["case"].to_numpy().astype("int64") * n_items + case_items["item"].to_numpy()
    if not np.all(pair_keys[1:] > pair_keys[:-1]):
        raise RuntimeError("case_items n'est pas trié par couple")
    first_action = case_items[f"first_{action}"].to_numpy()
    limit = first_action + landmark_s * 1000            # NaN pour les couples sans vue
    is_action = ev["act"] == ev["names"].index(action)
    pair_of_event = np.searchsorted(pair_keys, ev["case"][is_action].astype("int64") * n_items + ev["item"][is_action])
    in_window = ev["ts"][is_action] <= limit[pair_of_event]
    counts = np.bincount(pair_of_event[in_window], minlength=size)
    first_outcome = case_items[f"first_{outcome}"].to_numpy()
    at_risk = (case_items[f"n_{action}"].to_numpy() > 0) & ~(first_outcome <= limit)   # NaN : pas d'achat -> à risque
    if (counts[at_risk] < 1).any() or (counts > case_items[f"n_{action}"].to_numpy()).any():
        raise RuntimeError("contrôle interne : nombre de vues dans la fenêtre incohérent")
    case_last_time = cases["last_time"].to_numpy()[case_items["case"].to_numpy()]
    active = at_risk & (case_last_time > limit)          # la session a encore un événement après la fenêtre
    return at_risk, active, counts, limit


def other_item_purchase_after(ev, case_items, outcome, limit):
    """Booléens par couple : achat d'un AUTRE produit dans la même session après `limit` (contrôle négatif)."""
    n_cases = len(ev["case_values"])
    chosen = ev["act"] == ev["names"].index(outcome)
    purchases = pd.DataFrame({"case": ev["case"][chosen], "item": ev["item"][chosen], "ts": ev["ts"][chosen]})
    last_ts, last_item, other_ts = (np.full(n_cases, -1, dtype="int64") for _ in range(3))
    if len(purchases):                                  # événements triés par instant : le dernier de chaque case est le plus récent
        last = purchases.groupby("case", sort=False).tail(1)
        last_ts[last["case"].to_numpy()], last_item[last["case"].to_numpy()] = last["ts"].to_numpy(), last["item"].to_numpy()
        different = purchases[purchases["item"].to_numpy() != last_item[purchases["case"].to_numpy()]]
        other = different.groupby("case", sort=False).tail(1)
        other_ts[other["case"].to_numpy()] = other["ts"].to_numpy()
    pair_case, pair_item = case_items["case"].to_numpy(), case_items["item"].to_numpy()
    latest_other = np.where(pair_item != last_item[pair_case], last_ts[pair_case], other_ts[pair_case])
    return latest_other > limit


def two_by_two(exposed, outcome):
    """Effectifs (a, b, c, d) = (exposé et acheté, exposé sans achat, non exposé acheté, non exposé sans achat)."""
    return (int((exposed & outcome).sum()), int((exposed & ~outcome).sum()),
            int((~exposed & outcome).sum()), int((~exposed & ~outcome).sum()))


def association(a, b, c, d, min_cell):
    """Taux, odds ratio (Woolf, IC 95 %) et khi-deux de Pearson d'un tableau 2x2 ; None si une case est trop petite."""
    result = {"n_exposed": a + b, "n_unexposed": c + d,
              "rate_exposed": a / (a + b) if a + b else None, "rate_unexposed": c / (c + d) if c + d else None,
              "odds_ratio": None, "ci": None, "chi2": None, "p": None}
    if min(a, b, c, d) < min_cell:
        return result
    odds_ratio = (a * d) / (b * c)
    se = math.sqrt(1 / a + 1 / b + 1 / c + 1 / d)
    result["odds_ratio"] = odds_ratio
    result["ci"] = (math.exp(math.log(odds_ratio) - 1.96 * se), math.exp(math.log(odds_ratio) + 1.96 * se))
    n = a + b + c + d
    chi2 = n * (a * d - b * c) ** 2 / ((a + b) * (c + d) * (a + c) * (b + d))
    result["chi2"], result["p"] = chi2, math.erfc(math.sqrt(chi2 / 2))
    return result


def mantel_haenszel(strata, exposed, outcome):
    """Odds ratio commun aux strates (Mantel-Haenszel) et IC 95 % (Robins-Breslow-Greenland). None si impossible."""
    n_strata = int(strata.max()) + 1
    cells = strata.astype("int64") * 4 + exposed.astype("int64") * 2 + outcome.astype("int64")
    table = np.bincount(cells, minlength=4 * n_strata).reshape(-1, 4).astype("float64")
    d, c, b, a = table[:, 0], table[:, 1], table[:, 2], table[:, 3]
    n = a + b + c + d
    usable = ((a + b) > 0) & ((c + d) > 0)
    a, b, c, d, n = a[usable], b[usable], c[usable], d[usable], n[usable]
    r, s = a * d / n, b * c / n
    p, q = (a + d) / n, (b + c) / n
    big_r, big_s = r.sum(), s.sum()
    if big_r == 0 or big_s == 0:
        return None
    variance = (p * r).sum() / (2 * big_r ** 2) + ((p * s + q * r).sum()) / (2 * big_r * big_s) + (q * s).sum() / (2 * big_s ** 2)
    odds_ratio, se = big_r / big_s, math.sqrt(variance)
    return odds_ratio, math.exp(math.log(odds_ratio) - 1.96 * se), math.exp(math.log(odds_ratio) + 1.96 * se), int(usable.sum())


def confounder_strata(ev, case_items, price_bounds):
    """Codes de strate de chaque couple, pour chaque facteur de confusion possible, puis pour leur combinaison."""
    strata = {}
    if "price_first" in case_items.columns and price_bounds:
        strata["prix"] = pd.factorize(price_tranches(case_items["price_first"], price_bounds))[0]
    if "category" in case_items.columns:
        strata["catégorie"] = pd.factorize(case_items["category"])[0]
    popularity = np.bincount(case_items["item"])[case_items["item"].to_numpy()]   # couples par produit dans le mois
    strata["popularité"] = np.digitize(popularity, np.quantile(popularity, [0.25, 0.5, 0.75]))
    strata["semaine"] = ((case_items["first_time"] - case_items["first_time"].min()) // WEEK_MS).to_numpy().astype("int64")
    combined = np.zeros(len(case_items), dtype="int64")
    for codes in strata.values():
        combined = combined * (int(codes.max()) + 1) + codes
    strata["tous ces facteurs"] = pd.factorize(combined)[0]
    return strata


def categories_without_outcome_add(case_items, add, outcome):
    """Booléens par couple : catégorie avec au moins un achat mais aucun ajout au panier observé dans le mois."""
    frame = pd.DataFrame({"category": case_items["category"], "add": case_items[f"n_{add}"] > 0, "out": case_items[f"n_{outcome}"] > 0})
    totals = frame.groupby("category").sum()
    flagged = totals.index[(totals["add"] == 0) & (totals["out"] > 0)]
    return case_items["category"].isin(flagged).to_numpy(), len(flagged)


def fmt_rate(value):
    return "n/a" if value is None else f"{100 * value:.2f} %"


def fmt_or(result):
    return "non calculé (effectif trop faible)" if result["odds_ratio"] is None else \
        f"{result['odds_ratio']:.2f} [{result['ci'][0]:.2f} ; {result['ci'][1]:.2f}]"


def fmt_p(value):
    return "n/a" if value is None else ("< 1e-300" if value < 1e-300 else f"{value:.2e}")


def print_crude(exposed_by_threshold, outcome, mask, min_cell):
    print(f"{'seuil':>6} {'exposés':>12} {'taux achat':>11} {'non exposés':>13} {'taux achat':>11} {'écart (pts)':>12}  odds ratio [IC 95 %]   khi-deux      p")
    for threshold, exposed in exposed_by_threshold.items():
        result = association(*two_by_two(exposed[mask], outcome[mask]), min_cell)
        gap = "n/a" if result["rate_exposed"] is None or result["rate_unexposed"] is None else \
            f"{100 * (result['rate_exposed'] - result['rate_unexposed']):+.2f}"
        chi2 = "n/a" if result["chi2"] is None else f"{result['chi2']:.3g}"
        print(f"{'>= ' + str(threshold):>6} {result['n_exposed']:>12,} {fmt_rate(result['rate_exposed']):>11} {result['n_unexposed']:>13,} "
              f"{fmt_rate(result['rate_unexposed']):>11} {gap:>12}  {fmt_or(result):<22} {chi2:>9}  {fmt_p(result['p'])}")


def print_adjusted(exposed_by_threshold, outcome, mask, strata, every_factor):
    names = list(strata) if every_factor else ["tous ces facteurs"]
    print(f"{'seuil':>6}  " + "  ".join(f"{name:<34}" for name in names))
    for threshold, exposed in exposed_by_threshold.items():
        cells = []
        for name in names:
            result = mantel_haenszel(strata[name][mask], exposed[mask], outcome[mask])
            cells.append("n/a" if result is None else f"{result[0]:.2f} [{result[1]:.2f} ; {result[2]:.2f}] ({result[3]:,} strates)")
        print(f"{'>= ' + str(threshold):>6}  " + "  ".join(f"{cell:<34}" for cell in cells))


def print_landmark(ev, case_items, cases, config, profile, landmark_s, detailed):
    action, outcome_name = config["action"], config["outcome"]
    outcome = (case_items[f"n_{outcome_name}"] > 0).to_numpy()
    at_risk, active, counts, limit = landmark_exposure(ev, case_items, cases, action, outcome_name, landmark_s)
    exposed_by_threshold = {t: counts >= t for t in config["thresholds"]}
    min_cell = config.get("min_cell", 5)
    strata = confounder_strata(ev, case_items, profile.get("analysis", {}).get("price_bounds"))
    print(f"\n##### Délai de repère : {landmark_s} s #####")
    print(f"Couples : {len(case_items):,} ; à risque à la fin de la fenêtre (A) : {int(at_risk.sum()):,} ; "
          f"dont session encore active après la fenêtre (B) : {int(active.sum()):,}")

    print(f"\n=== A. Tous les couples à risque : achat du même produit ensuite = {100 * outcome[at_risk].mean():.2f} % ===")
    print("(biaisé vers le haut : inclut des sessions déjà terminées, sans possibilité d'achat)")
    print_crude(exposed_by_threshold, outcome, at_risk, min_cell)
    print("-- odds ratio ajusté (Mantel-Haenszel) --")
    print_adjusted(exposed_by_threshold, outcome, at_risk, strata, every_factor=detailed)

    print(f"\n=== B. Sessions encore actives après la fenêtre : achat du même produit ensuite = {100 * outcome[active].mean():.2f} % ===")
    print_crude(exposed_by_threshold, outcome, active, min_cell)
    print("-- odds ratio ajusté (Mantel-Haenszel) --")
    print_adjusted(exposed_by_threshold, outcome, active, strata, every_factor=detailed)

    other = other_item_purchase_after(ev, case_items, outcome_name, limit)
    print(f"\n=== C. Contrôle négatif (cohorte B) : achat d'un AUTRE produit de la session ensuite = {100 * other[active].mean():.2f} % ===")
    print_crude(exposed_by_threshold, other, active, min_cell)
    print("-- odds ratio ajusté (Mantel-Haenszel) --")
    print_adjusted(exposed_by_threshold, other, active, strata, every_factor=False)
    if not detailed:
        return

    if "prix" in strata:
        print("\n=== B. Odds ratio brut par tranche de prix (seuil le plus bas) ===")
        lowest = min(config["thresholds"])
        labels = price_tranches(case_items["price_first"], profile["analysis"]["price_bounds"]).to_numpy()
        for label in dict.fromkeys(labels):
            mask = active & (labels == label)
            result = association(*two_by_two(exposed_by_threshold[lowest][mask], outcome[mask]), min_cell)
            print(f"  {label:<26} exposés {result['n_exposed']:>10,} ({fmt_rate(result['rate_exposed'])})   non exposés "
                  f"{result['n_unexposed']:>10,} ({fmt_rate(result['rate_unexposed'])})   OR {fmt_or(result)}")
    else:
        print("(price_bounds absent du profil : pas de stratification par prix)")

    if "category" in case_items.columns and "add" in ev["names"]:
        flagged, n_categories = categories_without_outcome_add(case_items, "add", outcome_name)
        print(f"\n=== B. Variante sans les {n_categories:,} catégories ayant des achats mais aucun ajout au panier observé ===")
        if n_categories:
            print_crude(exposed_by_threshold, outcome, active & ~flagged, min_cell)
        else:
            print("Aucune catégorie concernée : résultats identiques.")


def print_report(ev, case_items, cases, config, profile):
    for number, landmark_s in enumerate(config["landmarks_s"]):
        print_landmark(ev, case_items, cases, config, profile, landmark_s, detailed=(number == 0))
    print("\nLecture : association descriptive, pas une preuve de causalité UX. Facteurs de confusion non contrôlés : "
          "intention d'achat initiale, niveau d'engagement de la session, trafic de la période.")


def main():
    parser = argparse.ArgumentParser(description="Association entre vues répétées et achat observé (par mois).")
    parser.add_argument("events_path", type=Path)
    parser.add_argument("--profile", type=Path, required=True)
    parser.add_argument("--evaluation", type=Path, default=Path(__file__).with_name("evaluation.toml"))
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", datefmt="%H:%M:%S")
    for path in (args.events_path, args.profile, args.evaluation):
        if not path.is_file():
            log.error("Fichier introuvable : %s", path)
            sys.exit(1)
    start = time.time()
    try:
        profile, config = engine.load_toml(args.profile), engine.load_toml(args.evaluation)
        missing = [name for name in (config["action"], config["outcome"]) if name not in profile["actions"]]
        if missing:
            raise ValueError(f"evaluation.toml : actions inconnues du profil : {missing}")
        log.info("Reconstruction des parcours : %s", args.events_path)
        ev, infos, case_items, cases = build_journeys(args.events_path, profile)
        print(f"=== Évaluation : {args.events_path.name} (exposition : {config['action']} répétée, résultat : {config['outcome']}) ===")
        print_report(ev, case_items, cases, config, profile)
    except (OSError, ValueError, KeyError, RuntimeError) as error:
        log.error("Évaluation impossible : %s", error)
        sys.exit(1)
    peak_mb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024
    print(f"\nDurée : {time.time() - start:.0f} s   Pic de mémoire : {peak_mb:,.0f} Mo")


if __name__ == "__main__":
    main()
