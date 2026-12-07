#!/usr/bin/env python3
"""Affiche la chronologie d'une session (ordre de production) pour inspection humaine.

  python scripts/show_session.py --session s_xxx
  python scripts/show_session.py --scenario S7_PAYMENT_FAILURE --nth 3     # utilise la vérité terrain UNIQUEMENT pour choisir la session
"""
import argparse
import csv
import json
import pathlib

ap = argparse.ArgumentParser()
ap.add_argument("--data-dir", default="data")
ap.add_argument("--session")
ap.add_argument("--scenario")
ap.add_argument("--nth", type=int, default=1)
a = ap.parse_args()
d = pathlib.Path(a.data_dir)
sid = a.session
if not sid:
    with open(d / "reference/ground_truth_sessions.csv", newline="", encoding="utf-8") as fh:
        rows = [r for r in csv.DictReader(fh) if r["scenario_id"] == a.scenario]
    sid = rows[a.nth - 1]["session_id"]
evs = {}
with open(d / "raw/events.jsonl", encoding="utf-8") as fh:
    for line in fh:
        if sid in line:
            r = json.loads(line)
            if r["session_id"] == sid:
                evs[r["event_id"]] = r
seq = sorted(evs.values(), key=lambda r: r["event_index"])
t0 = seq[0]["event_timestamp"]
print(f"session {sid} — {len(seq)} événements — {seq[0]['platform']}/{seq[0]['device_type']}/{seq[0]['connection_type']}")
for r in seq:
    p = r["properties"]
    keys = ("search_term", "results_count", "load_time_ms", "filter_name", "filter_value", "error_type", "error_code", "attempt",
            "payment_type", "value", "page_type")
    brief = ", ".join(f"{k}={p[k]}" for k in keys if k in p and p[k] is not None)
    print(f"  #{r['event_index']:02d} {r['event_timestamp'][11:23]} {r['event_name']:22} {brief}")
