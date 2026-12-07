#!/usr/bin/env python3
"""Évalue les détections d'un système d'analyse contre la vérité terrain (précision / rappel / F1).

Entrée --detections : CSV avec colonnes  session_id, detected_friction (true/false) [, detected_rule]
  python scripts/evaluate_detection.py --detections mes_detections.csv
  python scripts/evaluate_detection.py --reference-baseline      # sanity check : applique les règles R01..R06 de référence

Remarque : les règles de référence sont écrites avec la connaissance du générateur ; leur score parfait valide la
COHÉRENCE du jeu de données (la friction injectée est observable), pas la qualité de votre système.
"""
import argparse
import csv
import json
import pathlib
import sys
from collections import Counter, defaultdict

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))

ap = argparse.ArgumentParser()
ap.add_argument("--data-dir", default="data")
ap.add_argument("--detections")
ap.add_argument("--reference-baseline", action="store_true")
a = ap.parse_args()
d = pathlib.Path(a.data_dir)

with open(d / "reference/ground_truth_sessions.csv", newline="", encoding="utf-8") as fh:
    truth = {r["session_id"]: r for r in csv.DictReader(fh)}

det = {}
if a.reference_baseline:
    from src.validators import friction_signals
    th = json.loads((d / "reports/generation_manifest.json").read_text(encoding="utf-8"))["config"]["thresholds"]
    sessions = defaultdict(dict)
    with open(d / "raw/events.jsonl", encoding="utf-8") as fh:
        for line in fh:
            r = json.loads(line)
            sessions[r["session_id"]][r["event_id"]] = r
    for sid, evs in sessions.items():
        seq = sorted(evs.values(), key=lambda r: r["event_index"])
        rules = sorted(r for r, c in friction_signals(seq, th)["count"].items() if c > 0)
        det[sid] = (bool(rules), ",".join(rules))
elif a.detections:
    with open(a.detections, newline="", encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            det[r["session_id"]] = (r["detected_friction"].strip().lower() in ("true", "1", "yes"), r.get("detected_rule", ""))
else:
    sys.exit("préciser --detections ou --reference-baseline")

tp = fp = fn = tn = 0
per_sc = defaultdict(Counter)
rule_ok = Counter()
for sid, t in truth.items():
    pos = t["expected_friction"] == "true"
    pred, rule = det.get(sid, (False, ""))
    tp += pos and pred
    fp += (not pos) and pred
    fn += pos and (not pred)
    tn += (not pos) and (not pred)
    per_sc[t["scenario_id"]]["n"] += 1
    per_sc[t["scenario_id"]]["detected"] += int(pred)
    if pos and pred and t["expected_detection_rule"] in rule.split(","):
        rule_ok[t["scenario_id"]] += 1
prec = tp / (tp + fp) if tp + fp else 0.0
rec = tp / (tp + fn) if tp + fn else 0.0
f1 = 2 * prec * rec / (prec + rec) if prec + rec else 0.0
print(f"sessions évaluées : {len(truth)} (détections fournies pour {len(det)})")
print(f"TP={tp} FP={fp} FN={fn} TN={tn}  précision={prec:.4f}  rappel={rec:.4f}  F1={f1:.4f}")
print("\nPar scénario (part détectée comme friction ; bonne règle identifiée) :")
for sc in sorted(per_sc):
    c = per_sc[sc]
    extra = f", bonne règle {rule_ok[sc]}/{c['n']}" if sc != "S1_NORMAL" else ""
    print(f"  {sc:30} n={c['n']:5}  détecté={c['detected'] / c['n']:.3f}{extra}")
