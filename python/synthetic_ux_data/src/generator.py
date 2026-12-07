"""Générateur de données synthétiques UX : orchestration, livraison des événements, écriture en flux, CLI.

Usage :  python -m src.generator --sessions 5000 --seed 42
Mémoire : seuls les événements « en vol » (en attente de réception simulée) sont gardés en mémoire ; le fichier
de sortie est ordonné par collector_timestamp (ordre de réception) grâce à un tas borné par le retard maximal.
"""
from __future__ import annotations

import argparse
import heapq
import json
import math
import platform as _platform
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import numpy as np

from .catalog import Catalog
from .common import date_to_ms, derive_rng, derive_seed, iso_ms, wchoice_map
from .config import load_config, parse_override, resolve_output_dir
from .event_schema import SCHEMA_VERSION
from .population import build_session_context, make_user
from .scenarios import DETECTION_RULES, SCENARIO_DEFS, SCENARIO_IDS, Session, build_truth, make_plan
from .sinks import CsvSink, JsonlSink, ParquetSink, dumps, pyarrow_available

GENERATOR_VERSION = "1.0.0"
TRUTH_COLUMNS = ["session_id", "scenario_id", "primary_issue", "issue_stage", "expected_friction", "expected_outcome",
                 "expected_detection_rule", "recovered", "attempts", "final_stage", "n_events"]
ANOMALY_COLUMNS = ["event_id", "session_id", "anomaly_type", "delay_ms"]


def plan_arrivals(cfg: dict, n: int):
    """Instants de début de session (triés, pondérés par heure/jour) et utilisateur de chaque session (vectorisé)."""
    seed = int(cfg["seed"])
    rs = np.random.Generator(np.random.PCG64(np.random.SeedSequence([seed, 101])))
    t0 = date_to_ms(cfg["period"]["start"])
    t1 = date_to_ms(cfg["period"]["end"], end_of_day=True)
    n_hours = int((t1 - t0) // 3_600_000)
    hours = np.arange(n_hours)
    hw = np.array(cfg["arrivals"]["hourly_weights"], dtype=float)
    dw = np.array(cfg["arrivals"]["weekday_weights"], dtype=float)
    first_dow = datetime.fromtimestamp(t0 / 1000, tz=timezone.utc).weekday()
    w = hw[hours % 24] * dw[(first_dow + hours // 24) % 7]
    cum = np.cumsum(w)
    u = rs.random(n) * cum[-1]
    idx = np.searchsorted(cum, u, side="right")
    idx = np.minimum(idx, n_hours - 1)
    prev = np.where(idx > 0, cum[np.maximum(idx - 1, 0)], 0.0)
    frac = (u - prev) / w[idx]
    starts = (t0 + ((idx + np.clip(frac, 0, 0.999999)) * 3_600_000)).astype(np.int64)
    starts.sort(kind="stable")
    # utilisateurs : nouveaux ou récurrents (tirage uniforme parmi les utilisateurs déjà apparus)
    p_ret = float(cfg["population"]["returning_session_share"])
    is_ret = rs.random(n) < p_ret
    is_ret[0] = False
    new_cnt = np.cumsum(~is_ret)
    user_idx = np.empty(n, dtype=np.int64)
    user_idx[~is_ret] = new_cnt[~is_ret] - 1
    r = rs.random(n)
    user_idx[is_ret] = np.floor(r[is_ret] * new_cnt[is_ret]).astype(np.int64)
    return starts, user_idx, int(new_cnt[-1])


def deliver(events, rng, cfg, conn, session_id, anomalies):
    """Simule la réception : latence réseau, arrivées tardives (désordre) et doublons d'envoi."""
    d = cfg["delivery"]
    med = d["network_latency_ms_median"][conn]
    late = d["late_delay_ms"]
    out = []
    for ts, rec, props in events:
        cts = ts + max(15, int(rng.lognormvariate(math.log(med), 0.5)))
        if rng.random() < d["late_arrival_rate"]:
            extra = int(min(max(rng.lognormvariate(math.log(late["median"]), 0.9), late["min"]), late["max"]))
            cts += extra
            anomalies.append((rec["event_id"], session_id, "late_arrival", extra))
        out.append((cts, rec, props))
        if rng.random() < d["duplicate_rate"]:
            dd = rng.randint(d["duplicate_delay_ms"]["min"], d["duplicate_delay_ms"]["max"])
            out.append((cts + dd, dict(rec), props))
            anomalies.append((rec["event_id"], session_id, "duplicate_retry", dd))
    return out


def generate(cfg: dict, out_dir: Path, log=print) -> dict:
    t_start = time.time()
    out_dir = Path(out_dir)
    for sub in ("raw", "analytical", "reference", "reports"):
        (out_dir / sub).mkdir(parents=True, exist_ok=True)
    seed = int(cfg["seed"])
    n = int(cfg["n_sessions"])
    catalog = Catalog.build(int(cfg["catalog_seed"]))
    catalog.write_csv(out_dir / "reference" / "product_catalog.csv")
    write_reference_tables(out_dir / "reference")
    starts, user_idx, n_users = plan_arrivals(cfg, n)
    counts = np.zeros(n_users, dtype=np.int32)
    mix = cfg["scenario_mix_normalized"]

    jsonl_name = "events.jsonl.gz" if cfg["output"]["compress_jsonl"] else "events.jsonl"
    jsonl = JsonlSink(out_dir / "raw" / jsonl_name, cfg["output"]["compress_jsonl"]) if cfg["output"]["jsonl"] else None
    parquet = None
    parquet_status = "disabled"
    if cfg["output"]["parquet"]:
        if pyarrow_available():
            parquet = ParquetSink(out_dir / "analytical" / "events.parquet", int(cfg["output"]["parquet_row_group_size"]))
            parquet_status = "written"
        else:
            parquet_status = "skipped: pyarrow not installed (pip install pyarrow, then python -m src.sinks <jsonl> <parquet>)"
            log("[avertissement] pyarrow absent : Parquet non produit.")
    truth = CsvSink(out_dir / "reference" / "ground_truth_sessions.csv", TRUTH_COLUMNS)
    anom = CsvSink(out_dir / "reference" / "delivery_anomalies.csv", ANOMALY_COLUMNS)

    heap: list = []
    seq = 0
    stats = {"lines": 0, "late": 0, "dups": 0, "events_unique": 0}
    scen_counts = {s: 0 for s in SCENARIO_IDS}
    plat_counts: dict = {}

    def flush(item):
        cts, _s, rec, props = item
        ets = rec["event_timestamp"]
        rec["event_timestamp"] = iso_ms(ets)
        rec["collector_timestamp"] = iso_ms(cts)
        pj = dumps(props)
        head = dumps(rec)
        if jsonl:
            jsonl.write_line(head[:-1] + ',"properties":' + pj + "}\n")
        if parquet:
            parquet.add(rec, ets, cts, pj)
        stats["lines"] += 1

    last_log = time.time()
    for i in range(n):
        start = int(starts[i])
        while heap and heap[0][0] < start:
            flush(heapq.heappop(heap))
        u = int(user_idx[i])
        counts[u] += 1
        rng = derive_rng(seed, "session", i)
        user = make_user(seed, u, cfg, catalog)
        sid = "s_" + format(rng.getrandbits(80), "020x")
        ctx = build_session_context(rng, user, cfg, sid, int(counts[u]), start)
        scenario = wchoice_map(rng, mix)
        plan = make_plan(rng, scenario, ctx, cfg)
        sess = Session(rng, cfg, catalog, ctx, plan)
        stage = sess.run()
        row = build_truth(sess, stage)
        truth.write(row)
        scen_counts[scenario] += 1
        plat_counts[ctx["platform"]] = plat_counts.get(ctx["platform"], 0) + 1
        anomalies: list = []
        for cts, rec, props in deliver(sess.events, rng, cfg, ctx["connection_type"], sid, anomalies):
            seq += 1
            heapq.heappush(heap, (cts, seq, rec, props))
        for a in anomalies:
            anom.write_values(a)
            if a[2] == "late_arrival":
                stats["late"] += 1
            else:
                stats["dups"] += 1
        stats["events_unique"] += sess.n
        if (i + 1) % 50_000 == 0 and time.time() - last_log > 5:
            last_log = time.time()
            log(f"  {i + 1:,}/{n:,} sessions ; {stats['lines']:,} lignes écrites ; tas={len(heap):,}")
    while heap:
        flush(heapq.heappop(heap))
    for s in (jsonl, parquet, truth, anom):
        if s:
            s.close()

    elapsed = time.time() - t_start
    outputs = []
    for rel in ("raw/" + jsonl_name, "analytical/events.parquet", "reference/ground_truth_sessions.csv", "reference/product_catalog.csv",
                "reference/delivery_anomalies.csv", "reference/scenario_definitions.csv", "reference/detection_rules.csv"):
        p = out_dir / rel
        if p.exists():
            outputs.append({"path": rel, "size_bytes": p.stat().st_size})
    manifest = {
        "generator": "synthetic_ux_data", "generator_version": GENERATOR_VERSION, "schema_version": SCHEMA_VERSION,
        "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "environment": {"python": sys.version.split()[0], "numpy": np.__version__, "platform": _platform.platform()},
        "reproducibility": {
            "seed": seed, "catalog_seed": int(cfg["catalog_seed"]),
            "events_jsonl_sha256_uncompressed": jsonl.sha256 if jsonl else None,
            "note": "Même seed + mêmes paramètres + même version => même sha256 (hors champ generated_at_utc de ce manifeste).",
        },
        "volume": {"n_sessions": n, "n_users": int(len(np.unique(user_idx))), "n_events_unique": stats["events_unique"],
                   "n_event_lines": stats["lines"], "n_duplicate_lines": stats["dups"], "n_late_arrival_events": stats["late"]},
        "scenario_counts": scen_counts,
        "scenario_mix_configured": cfg["scenario_mix_normalized"],
        "platform_counts": plat_counts,
        "parquet": parquet_status,
        "outputs": outputs,
        "elapsed_seconds": round(elapsed, 2),
        "events_per_second": round(stats["lines"] / elapsed) if elapsed > 0 else None,
        "config": {k: v for k, v in cfg.items()},
        "synthetic_data_notice": ("Jeu de données 100 % SYNTHÉTIQUE. Les proportions et comportements sont des paramètres de simulation, "
                                  "pas des statistiques sur des utilisateurs réels. Ne pas en déduire d'amélioration réelle de l'UX."),
    }
    (out_dir / "reports" / "generation_manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    log(f"Généré : {n:,} sessions, {stats['events_unique']:,} événements uniques ({stats['lines']:,} lignes avec doublons) en {elapsed:.1f}s")
    return manifest


def write_reference_tables(ref_dir: Path) -> None:
    sd = CsvSink(ref_dir / "scenario_definitions.csv", ["scenario_id", "name", "primary_issue", "detection_rule", "description"])
    for sid in SCENARIO_IDS:
        d = SCENARIO_DEFS[sid]
        sd.write_values([sid, d["name"], d["primary_issue"], d["rule"], d["description"]])
    sd.close()
    dr = CsvSink(ref_dir / "detection_rules.csv", ["rule_id", "description"])
    for rid, desc in DETECTION_RULES.items():
        dr.write_values([rid, desc])
    dr.close()


def main(argv=None):
    ap = argparse.ArgumentParser(description="Générateur de données synthétiques UX (boutique e-commerce fictive, XOF)")
    ap.add_argument("--config", help="fichier YAML (surcharge le fichier par défaut du projet)")
    ap.add_argument("--sessions", type=int, help="nombre de sessions")
    ap.add_argument("--seed", type=int)
    ap.add_argument("--start", help="début de période (YYYY-MM-DD, UTC)")
    ap.add_argument("--end", help="fin de période incluse (YYYY-MM-DD, UTC)")
    ap.add_argument("--output-dir", help="répertoire de sortie (sinon output.dir de la config)")
    ap.add_argument("--set", action="append", default=[], metavar="CLE=VALEUR", help="surcharge pointée, ex. behavior.natural_abandon_rate=0.2")
    ap.add_argument("--no-parquet", action="store_true")
    ap.add_argument("--compress", action="store_true", help="écrit events.jsonl.gz")
    ap.add_argument("--no-validate", action="store_true", help="ne lance pas les contrôles qualité à la fin")
    a = ap.parse_args(argv)

    ov = dict(parse_override(s) for s in a.set)
    for key, val in (("n_sessions", a.sessions), ("seed", a.seed), ("period.start", a.start), ("period.end", a.end)):
        if val is not None:
            ov[key] = val
    if a.no_parquet:
        ov["output.parquet"] = False
    if a.compress:
        ov["output.compress_jsonl"] = True
    if a.no_validate:
        ov["output.validate_after_generation"] = False
    cfg = load_config(a.config, ov)
    out_dir = resolve_output_dir(cfg, a.output_dir)
    print(f"Sortie : {out_dir}  |  sessions={cfg['n_sessions']:,}  seed={cfg['seed']}")
    generate(cfg, out_dir)
    if cfg["output"]["validate_after_generation"]:
        from .validators import run_quality_checks
        rep = run_quality_checks(out_dir)
        s = rep["summary"]
        print(f"Contrôles qualité : {s['status']} — erreurs accidentelles={s['accidental_errors']}, "
              f"anomalies volontaires={s['intentional_anomalies_total']}")
        return 0 if s["status"] == "PASS" else 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
