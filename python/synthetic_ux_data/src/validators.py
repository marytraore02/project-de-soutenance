"""Contrôles qualité des données générées (indépendants du générateur : ils relisent les FICHIERS).

Chaque contrôle distingue :
  - les anomalies VOLONTAIRES (doublons d'envoi, arrivées tardives) déclarées dans reference/delivery_anomalies.csv ;
  - les erreurs ACCIDENTELLES (bogue du générateur ou fichier corrompu) => statut FAIL.

Lecture en flux, puis regroupement par session via un partitionnement disque si le fichier est volumineux
(la mémoire reste bornée : pas de chargement complet du dataset).

Usage : python -m src.validators --data-dir data
"""
from __future__ import annotations

import argparse
import csv
import gzip
import json
import math
import re
import shutil
import sys
import zlib
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path

import numpy as np

from .catalog import load_catalog_csv
from .common import parse_iso_ms
from .scenarios import SCENARIO_DEFS
from .event_schema import (CURRENCY, EVENT_BY_NAME, EVENT_NAMES, FIELDS, ITEM_KEYS, PROP_ENUMS, PROPS, SESSION_CONSTANT_FIELDS,
                           STEP_RANK, STEPS, TYPE_CHECKS)

LEAK_TOKENS = ("ground_truth", "scenario", "expected_", "primary_issue", "S1_NORMAL", "S2_SEARCH", "S3_FILTER", "S4_SLOW", "S5_ADD",
               "S6_CHECKOUT", "S7_PAYMENT", "issue_stage", "detection_rule")
PII_PATTERNS = {
    "email": re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}"),
    "ipv4": re.compile(r"(?<![\d.])(?:\d{1,3}\.){3}\d{1,3}(?![\d.])"),
    "intl_phone": re.compile(r"\+\d{8,}"),
    "card_number": re.compile(r"(?<![\w-])\d{13,19}(?![\w-])"),
}
PARTITION_THRESHOLD = 120_000   # nb d'événements par partition en mémoire (~0,6 Go) ; au-delà : partitionnement par session sur disque


class Check:
    def __init__(self, cid, title):
        self.id, self.title = cid, title
        self.accidental = 0
        self.intentional = 0
        self.examples: list = []
        self.notes: list = []
        self.skipped = False

    def err(self, msg, n=1):
        self.accidental += n
        if len(self.examples) < 6:
            self.examples.append(msg)

    def info(self, n=1):
        self.intentional += n

    def to_dict(self):
        status = "SKIPPED" if self.skipped else ("PASS" if self.accidental == 0 else "FAIL")
        d = {"id": self.id, "title": self.title, "status": status, "accidental_errors": self.accidental,
             "intentional_anomalies": self.intentional}
        if self.examples:
            d["examples"] = self.examples
        if self.notes:
            d["notes"] = self.notes
        return d


def _open_text(path: Path):
    return gzip.open(path, "rt", encoding="utf-8") if str(path).endswith(".gz") else open(path, encoding="utf-8")


def friction_signals(evs: list, th: dict) -> dict:
    """Règles de référence R01..R06 évaluées sur les événements OBSERVABLES d'une session (ordre de production).

    Retourne {rule_id: premier_funnel_step_concerné} + 'counts' = nombre d'occurrences par règle.
    """
    slow = th["slow_load_ms"]
    fmax = th["filter_final_results_max"]
    first, count = {}, Counter()

    def hit(rule, e):
        count[rule] += 1
        first.setdefault(rule, e["properties"]["funnel_step"])

    adds = []
    for e in evs:
        n, p = e["event_name"], e["properties"]
        if n == "search_no_results" and not p.get("has_active_filters"):
            hit("R01_NO_RESULTS", e)
        elif n == "filter_applied" and p.get("action") == "add":
            adds.append(e)
        if n == "page_view" and p.get("load_time_ms", 0) > slow:
            hit("R03_SLOW_LOAD", e)
        elif n == "app_error" and p.get("error_type") == "page_load_timeout":
            hit("R03_SLOW_LOAD", e)
        elif n == "app_error" and p.get("error_type") == "add_to_cart_failed":
            hit("R04_ADD_TO_CART_ERROR", e)
        elif n == "checkout_error" and p.get("error_type") == "validation_error":
            hit("R05_CHECKOUT_FORM_ERROR", e)
        elif n == "checkout_error" and p.get("error_type") in ("payment_failed", "payment_timeout"):
            hit("R06_PAYMENT_FAILURE", e)
    if len(adds) >= 3 and adds[-1]["properties"]["results_count_after"] <= fmax:
        count["R02_FILTER_OVERRESTRICTION"] = len(adds)
        first["R02_FILTER_OVERRESTRICTION"] = adds[0]["properties"]["funnel_step"]
    # R03 s'évalue sur les rechargements lents des pages (page_view) ; les événements dérivés portent la même valeur
    return {"first": first, "count": count}


class Validator:
    def __init__(self, data_dir: Path):
        self.dir = Path(data_dir)
        self.checks = {c: Check(c, t) for c, t in [
            ("C01", "Champs obligatoires présents (champs communs et propriétés par événement)"),
            ("C02", "Types, énumérations et valeurs possibles (aucune valeur impossible)"),
            ("C03", "Horodatages valides, UTC, précision ms, dans la période"),
            ("C04", "collector_timestamp >= event_timestamp"),
            ("C05", "Unicité des event_id (doublons volontaires déclarés vs accidentels)"),
            ("C06", "Cohérence des identifiants utilisateur / appareil / session"),
            ("C07", "Ordre de production : event_index contigu et horodatages croissants dans la session"),
            ("C08", "Événements obligatoires (session_start en tête ; chemin de checkout complet avant purchase)"),
            ("C09", "Ordre logique des interactions du parcours"),
            ("C10", "Cohérence paniers / commandes (rejeu du panier, prix catalogue, totaux)"),
            ("C11", "Correspondance sessions <-> vérité terrain"),
            ("C12", "Observabilité de la vérité terrain (règles R01..R06 déclenchées uniquement par les sessions concernées)"),
            ("C13", "Distribution effective des scénarios vs configuration"),
            ("C14", "Volume produit vs manifeste"),
            ("C15", "Anomalies de livraison déclarées <-> observées (retards, désordre)"),
            ("C16", "Absence de fuite de vérité terrain dans le flux d'événements"),
            ("C17", "Absence de données personnelles (e-mail, IP, téléphone, numéro de carte)"),
        ]}
        self.stats = {"event_counts": Counter(), "platform": Counter(), "device_type": Counter(), "connection": Counter(),
                      "country": Counter(), "utm_source": Counter(), "identity": Counter(), "payment_type": Counter()}
        self.hash_chunks: list = []
        self.hash_buf: list = []
        self.sess_summary = []   # (distinct_id, session_index, start_ms, end_ms)
        self.truth: dict = {}
        self.declared_dups: set = set()
        self.declared_late: set = set()
        self.found_dups: set = set()
        self.tx_hashes: list = []
        self.dup_copies = 0
        self.sess_stats = []
        self.load_times = []

    # ------------------------------------------------------------------ chargement des références
    def load_refs(self):
        ref = self.dir / "reference"
        self.catalog = load_catalog_csv(ref / "product_catalog.csv")
        with open(ref / "ground_truth_sessions.csv", newline="", encoding="utf-8") as fh:
            for r in csv.DictReader(fh):
                self.truth[r["session_id"]] = r
        with open(ref / "delivery_anomalies.csv", newline="", encoding="utf-8") as fh:
            for r in csv.DictReader(fh):
                (self.declared_dups if r["anomaly_type"] == "duplicate_retry" else self.declared_late).add(r["event_id"])
        mp = self.dir / "reports" / "generation_manifest.json"
        self.manifest = json.loads(mp.read_text(encoding="utf-8")) if mp.exists() else None
        self.cfg = self.manifest["config"] if self.manifest else None
        self.th = (self.cfg or {}).get("thresholds", {"slow_load_ms": 3000, "filter_final_results_max": 2, "normal_max_load_ms": 2500})
        if self.cfg:
            self.t_min = parse_iso_ms(self.cfg["period"]["start"] + "T00:00:00.000Z")
            self.t_max = parse_iso_ms(self.cfg["period"]["end"] + "T23:59:59.999Z")
        else:
            self.t_min, self.t_max = None, None

    # ------------------------------------------------------------------ passe 1 : événement par événement
    def check_record(self, rec: dict, line: str) -> bool:
        c1, c2, c3, c4 = self.checks["C01"], self.checks["C02"], self.checks["C03"], self.checks["C04"]
        ok = True
        if not isinstance(rec, dict):
            c1.err("ligne non-objet")
            return False
        for f in FIELDS:
            if f.name not in rec:
                c1.err(f"champ manquant {f.name} (event_id={rec.get('event_id')})")
                ok = False
                continue
            v = rec[f.name]
            if v is None:
                if not f.nullable:
                    c1.err(f"champ obligatoire nul {f.name} (event_id={rec.get('event_id')})")
                    ok = False
                continue
            if not TYPE_CHECKS[f.dtype](v):
                c2.err(f"type invalide {f.name}={v!r}")
                ok = False
            elif f.allowed and v not in f.allowed:
                c2.err(f"valeur hors énumération {f.name}={v!r}")
                ok = False
        extra = set(rec) - {f.name for f in FIELDS} - {"properties"}
        if extra:
            c1.err(f"champs inconnus: {sorted(extra)}")
            ok = False
        props = rec.get("properties")
        if not isinstance(props, dict):
            c1.err(f"properties absent/invalide (event_id={rec.get('event_id')})")
            return False
        name = rec.get("event_name")
        if name not in EVENT_BY_NAME:
            c2.err(f"event_name inconnu {name!r}")
            return False
        for pn in EVENT_BY_NAME[name].required:
            if pn not in props:
                c1.err(f"propriété manquante {name}.{pn}")
                ok = False
                continue
            t, nullable, _ = PROPS[pn]
            v = props[pn]
            if v is None:
                if not nullable:
                    c1.err(f"propriété obligatoire nulle {name}.{pn}")
                    ok = False
            elif not TYPE_CHECKS[t](v):
                c2.err(f"type invalide {name}.{pn}={v!r}")
                ok = False
            elif pn in PROP_ENUMS and v not in PROP_ENUMS[pn]:
                c2.err(f"valeur hors énumération {name}.{pn}={v!r}")
                ok = False
        if set(props) - set(EVENT_BY_NAME[name].required):
            c1.err(f"propriétés inattendues pour {name}: {sorted(set(props) - set(EVENT_BY_NAME[name].required))}")
        if not ok:
            return False
        # valeurs impossibles
        if rec["session_index"] < 1 or rec["event_index"] < 0 or rec["screen_width"] <= 0 or rec["screen_height"] <= 0:
            c2.err(f"valeur numérique impossible (event_id={rec['event_id']})")
            ok = False
        for k in ("value", "cart_value", "shipping", "total_amount", "tax", "response_time_ms", "load_time_ms", "results_count",
                  "cart_item_count", "payment_attempts", "attempt", "results_count_before", "results_count_after"):
            if k in props and props[k] is not None and props[k] < 0:
                c2.err(f"{name}.{k} négatif")
                ok = False
        if "load_time_ms" in props and props["load_time_ms"] > 120_000:
            c2.err(f"load_time_ms aberrant {props['load_time_ms']}")
        if "attempt" in props and props["attempt"] < 1:
            c2.err(f"{name}.attempt < 1")
        if rec["platform"] == "web" and (rec["browser_name"] is None or rec["app_version"] is not None):
            c2.err("incohérence plateforme web / navigateur / app_version")
        if rec["platform"] != "web" and (rec["browser_name"] is not None or rec["app_version"] is None):
            c2.err("incohérence application / navigateur / app_version")
        if (rec["device_type"], rec["os_name"]) not in {("mobile", "Android"), ("mobile", "iOS"), ("tablet", "Android"), ("tablet", "iPadOS"),
                                                        ("desktop", "Windows"), ("desktop", "macOS"), ("desktop", "Linux")}:
            c2.err(f"combinaison terminal/OS incohérente {rec['device_type']}/{rec['os_name']}")
        if rec["platform"] == "android" and rec["os_name"] != "Android" or rec["platform"] == "ios" and rec["os_name"] != "iOS":
            c2.err("plateforme/OS incohérents")
        if not rec["page_path"].startswith("/") or rec["page_path"] != rec["page_url"].split("?", 1)[0].replace("https://www.boutique-demo.example", "").replace("app://boutique-demo", ""):
            c2.err(f"page_path/page_url incohérents {rec['page_path']} / {rec['page_url']}")
        # horodatages
        try:
            ets, cts = parse_iso_ms(rec["event_timestamp"]), parse_iso_ms(rec["collector_timestamp"])
        except ValueError as e:
            c3.err(str(e))
            return False
        if self.t_min is not None and not (self.t_min <= ets <= self.t_max):
            c3.err(f"event_timestamp hors période: {rec['event_timestamp']}")
        if cts < ets:
            c4.err(f"collector < event ({rec['event_id']})")
        rec["_ets"], rec["_cts"] = ets, cts
        # fuite / PII
        for tok in LEAK_TOKENS:
            if tok in line:
                self.checks["C16"].err(f"jeton de vérité terrain dans le flux: {tok!r}")
                break
        # PII : balayage des champs textuels « libres » uniquement (les identifiants sont des hachages/UUID générés, hors périmètre)
        free_text = " ".join(str(x) for x in (rec["page_url"], rec["referrer"], rec["utm_source"], rec["utm_medium"], rec["utm_campaign"],
                                              rec["geo_city"], props.get("search_term"), props.get("page_title"), props.get("filter_value"),
                                              props.get("error_code"), props.get("error_field")) if x)
        for pn, rx in PII_PATTERNS.items():
            if rx.search(free_text):
                self.checks["C17"].err(f"motif {pn} détecté (event_id={rec['event_id']})")
        return ok

    # ------------------------------------------------------------------ passe 2 : session
    def check_session(self, sid: str, recs: list):
        c05, c06, c07, c08, c09, c10 = (self.checks[k] for k in ("C05", "C06", "C07", "C08", "C09", "C10"))
        by_id: dict = {}
        for r in recs:
            eid = r["event_id"]
            if eid in by_id:
                self.found_dups.add(eid)
                self.dup_copies += 1
                a, b = by_id[eid], r
                diff = [k for k in a if k not in ("collector_timestamp", "_cts") and a[k] != b[k]]
                if diff:
                    c05.err(f"doublon non identique {eid}: champs {diff}")
                elif eid in self.declared_dups:
                    c05.info()
                else:
                    c05.err(f"doublon NON déclaré {eid}")
                if r["_cts"] < by_id[eid]["_cts"]:
                    by_id[eid] = r   # on garde la plus ancienne réception
            else:
                by_id[eid] = r
        evs = sorted(by_id.values(), key=lambda r: r["event_index"])
        n = len(evs)
        first = evs[0]
        # --- C06 identité
        for k in SESSION_CONSTANT_FIELDS:
            v0 = first[k]
            if any(e[k] != v0 for e in evs):
                c06.err(f"{k} non constant dans la session {sid}")
        uids = [e["user_id"] for e in evs]
        non_null = [u for u in uids if u is not None]
        if len(set(non_null)) > 1:
            c06.err(f"plusieurs user_id dans la session {sid}")
        if non_null:
            i0 = uids.index(non_null[0])
            if any(u is None for u in uids[i0:]):
                c06.err(f"user_id redevient null dans la session {sid}")
        if not first["consent_analytics"] and (non_null or not first["distinct_id"].startswith("anon_")):
            c06.err(f"session sans consentement identifiée/persistante {sid}")
        if first["consent_analytics"] and first["distinct_id"].startswith("anon_"):
            c06.err(f"distinct_id anonyme malgré consentement {sid}")
        ident = "anonymous" if not non_null else ("identified_at_start" if uids[0] is not None else "identified_later")
        self.stats["identity"][ident] += 1
        # --- C07 ordre de production
        if [e["event_index"] for e in evs] != list(range(n)):
            c07.err(f"event_index non contigu {sid}")
        for a, b in zip(evs, evs[1:]):
            if b["_ets"] < a["_ets"]:
                c07.err(f"event_timestamp décroissant {sid} index {b['event_index']}")
                break
        # --- C08
        names = [e["event_name"] for e in evs]
        if names[0] != "session_start" or names.count("session_start") != 1:
            c08.err(f"session_start absent/en double/pas en tête {sid}")
        if "page_view" not in names:
            c08.err(f"aucun page_view {sid}")
        pos = {}
        for i, nme in enumerate(names):
            pos.setdefault(nme, i)
        n_purch = names.count("purchase")
        if n_purch > 1:
            c08.err(f"plusieurs purchase {sid}")
        if n_purch:
            for req in ("begin_checkout", "add_shipping_info", "add_payment_info", "add_to_cart"):
                if req not in pos:
                    c08.err(f"purchase sans {req} {sid}")
            if names[-1] != "purchase":
                c09.err(f"événements après purchase {sid}")
        # --- C09 + C10 : rejeu
        cart: dict = {}
        last_search = None
        list_ids: list = []
        selected = set()
        viewed = set()
        snap = None
        shipping = None
        ship_ok = False
        n_pay = 0
        last_ptype = None
        pay_started = False
        checkout_begun = False
        for e in evs:
            nme, p = e["event_name"], e["properties"]
            if nme == "search_submitted":
                last_search = p["search_term"]
            elif nme in ("search_results_viewed", "search_no_results"):
                if p["search_term"] != last_search:
                    c09.err(f"{nme} sans search_submitted correspondant {sid}")
                if nme == "search_results_viewed":
                    if p["results_count"] < 1 or len(p["result_item_ids"]) != min(p["results_count"], p["results_per_page"]):
                        c10.err(f"results_count/result_item_ids incohérents {sid}")
                    list_ids = p["result_item_ids"]
                else:
                    if p["results_count"] != 0:
                        c10.err(f"search_no_results avec results_count != 0 {sid}")
                    list_ids = []
            elif nme in ("filter_applied", "sort_changed"):
                if p["search_term"] != last_search or last_search is None:
                    c09.err(f"{nme} hors contexte de recherche {sid}")
                if nme == "filter_applied" and p["action"] == "add" and p["results_count_after"] > p["results_count_before"]:
                    c10.err(f"filtre qui augmente les résultats {sid}")
                list_ids = p["result_item_ids"]
            elif nme == "select_item":
                it = p["items"][0]
                if not (1 <= p["index"] <= len(list_ids)) or list_ids[p["index"] - 1] != it["item_id"]:
                    c09.err(f"select_item incohérent avec la liste affichée {sid}")
                selected.add(it["item_id"])
            elif nme == "view_item":
                it = p["items"][0]
                if it["item_id"] not in selected:
                    c09.err(f"view_item sans select_item {sid}")
                viewed.add(it["item_id"])
                self._check_items(p["items"], c10, sid)
                if p["value"] != it["price"] * it["quantity"]:
                    c10.err(f"view_item.value incohérent {sid}")
            elif nme == "add_to_cart" or (nme == "app_error" and p["error_type"] == "add_to_cart_failed"):
                iid = p["items"][0]["item_id"] if nme == "add_to_cart" else p["item_id"]
                if iid not in viewed:
                    c09.err(f"{nme} sans view_item préalable {sid}")
                if nme == "add_to_cart":
                    self._check_items(p["items"], c10, sid)
                    it = p["items"][0]
                    if p["value"] != it["price"] * it["quantity"]:
                        c10.err(f"add_to_cart.value incohérent {sid}")
                    cart[it["item_id"]] = cart.get(it["item_id"], 0) + it["quantity"]
                    if p["cart_value"] != self._cart_value(cart) or p["cart_item_count"] != sum(cart.values()):
                        c10.err(f"cart_value/cart_item_count incohérents après add_to_cart {sid}")
            elif nme == "remove_from_cart":
                it = p["items"][0]
                if cart.get(it["item_id"], 0) < it["quantity"]:
                    c10.err(f"remove_from_cart d'un article absent du panier {sid}")
                else:
                    cart[it["item_id"]] -= it["quantity"]
                    if cart[it["item_id"]] == 0:
                        del cart[it["item_id"]]
                if p["cart_value"] != self._cart_value(cart) or p["cart_item_count"] != sum(cart.values()):
                    c10.err(f"cart_value incohérent après remove_from_cart {sid}")
            elif nme in ("view_cart", "begin_checkout", "add_shipping_info", "add_payment_info", "purchase"):
                if nme in ("view_cart", "begin_checkout") and not cart:
                    c09.err(f"{nme} avec panier vide {sid}")
                self._check_items(p["items"], c10, sid)
                got = {i["item_id"]: i["quantity"] for i in p["items"]}
                ref = cart if nme in ("view_cart", "begin_checkout") else (snap["items"] if snap else None)
                if ref is not None and got != ref:
                    c10.err(f"{nme}.items différent du panier/de la commande {sid}")
                exp_val = sum(i["price"] * i["quantity"] for i in p["items"])
                if p["value"] != exp_val:
                    c10.err(f"{nme}.value != somme des items {sid}")
                if nme == "view_cart" and p["cart_item_count"] != sum(cart.values()):
                    c10.err(f"view_cart.cart_item_count incohérent {sid}")
                if nme == "begin_checkout":
                    snap = {"items": dict(cart), "value": p["value"]}
                    checkout_begun = True
                elif nme == "add_shipping_info":
                    if not checkout_begun:
                        c09.err(f"add_shipping_info sans begin_checkout {sid}")
                    shipping = (p["shipping"], p["shipping_tier"])
                    ship_ok = True
                elif nme == "add_payment_info":
                    if not ship_ok:
                        c09.err(f"add_payment_info sans add_shipping_info {sid}")
                    n_pay += 1
                    last_ptype = p["payment_type"]
                    pay_started = True
                    if p["attempt"] != n_pay:
                        c10.err(f"add_payment_info.attempt != rang de tentative {sid}")
                    if shipping and (p["shipping"] != shipping[0] or p["total_amount"] != p["value"] + p["shipping"]):
                        c10.err(f"add_payment_info totaux incohérents {sid}")
                    if (p["payment_type"] == "mobile_money") != (p["wallet_operator"] is not None):
                        c10.err(f"wallet_operator incohérent avec payment_type {sid}")
                elif nme == "purchase":
                    if not pay_started:
                        c09.err(f"purchase sans add_payment_info {sid}")
                    vat = (self.cfg or {}).get("shipping", {}).get("vat_rate_percent", 18)
                    if shipping and (p["shipping"] != shipping[0] or p["shipping_tier"] != shipping[1]):
                        c10.err(f"purchase.shipping incohérent avec add_shipping_info {sid}")
                    if p["total_amount"] != p["value"] + p["shipping"] or p["tax"] != round(p["value"] * vat / (100 + vat)):
                        c10.err(f"purchase totaux/TVA incohérents {sid}")
                    if p["payment_type"] != last_ptype or p["payment_attempts"] != n_pay:
                        c10.err(f"purchase.payment_type/payment_attempts incohérents {sid}")
                    self.tx_hashes.append(zlib.crc32(p["transaction_id"].encode()) | (zlib.adler32(p["transaction_id"].encode()) << 32))
                    self.stats["payment_type"][p["payment_type"]] += 1
            elif nme == "checkout_error":
                if not checkout_begun:
                    c09.err(f"checkout_error sans begin_checkout {sid}")
                if p["step"] == "shipping" and ship_ok:
                    c09.err(f"erreur d'étape livraison après add_shipping_info {sid}")
                if p["step"] == "payment" and not ship_ok:
                    c09.err(f"erreur d'étape paiement avant add_shipping_info {sid}")
                if p["error_type"] in ("payment_failed", "payment_timeout") and (not pay_started or p["attempt"] != n_pay):
                    c09.err(f"échec de paiement sans add_payment_info correspondant {sid}")
                if p["error_type"] == "validation_error" and p["error_field"] is None:
                    c10.err(f"validation_error sans error_field {sid}")
                if p["cart_value"] != (snap["value"] if snap else -1):
                    c10.err(f"checkout_error.cart_value incohérent {sid}")
            if nme in ("page_view", "search_results_viewed", "search_no_results", "view_item"):
                self.load_times.append(p["load_time_ms"])
        # --- vérité terrain
        self.check_truth(sid, evs)
        self.sess_summary.append((first["distinct_id"], first["session_index"], evs[0]["_ets"], evs[-1]["_ets"], first["consent_analytics"]))
        t = self.truth.get(sid)
        self.sess_stats.append((t["scenario_id"] if t else "?", n, (evs[-1]["_ets"] - evs[0]["_ets"]) / 1000.0, bool(n_purch),
                                first["device_type"], first["platform"]))

    def _cart_value(self, cart):
        return sum(self.catalog[i]["price"] * q for i, q in cart.items())

    def _check_items(self, items, chk, sid):
        for i in items:
            if set(i) != set(ITEM_KEYS):
                chk.err(f"clés d'item invalides {sid}")
                continue
            ref = self.catalog.get(i["item_id"])
            if ref is None:
                chk.err(f"item inconnu du catalogue {i['item_id']} {sid}")
            elif (i["price"], i["item_name"], i["item_brand"], i["item_category"], i["item_category2"], i["item_variant"]) != \
                    (ref["price"], ref["name"], ref["brand"], ref["category"], ref["category2"], ref["variant"]):
                chk.err(f"item incohérent avec le catalogue {i['item_id']} {sid}")
            if not 1 <= i["quantity"] <= 10:
                chk.err(f"quantité impossible {sid}")

    def check_truth(self, sid, evs):
        c11, c12 = self.checks["C11"], self.checks["C12"]
        t = self.truth.get(sid)
        if t is None:
            c11.err(f"session absente de la vérité terrain {sid}")
            return
        t["_seen"] = True
        d = SCENARIO_DEFS.get(t["scenario_id"])
        if d is None:
            c11.err(f"scenario_id inconnu {t['scenario_id']} ({sid})")
            return
        if t["primary_issue"] != d["primary_issue"] or t["expected_detection_rule"] != d["rule"]:
            c11.err(f"scenario_id incohérent avec primary_issue/expected_detection_rule ({sid})")
        if t["expected_outcome"] not in ("purchase", "abandon") or t["expected_friction"] not in ("true", "false"):
            c11.err(f"valeur interdite expected_outcome/expected_friction ({sid})")
        if int(t["n_events"]) != len(evs):
            c11.err(f"n_events vérité terrain ({t['n_events']}) != événements uniques ({len(evs)}) {sid}")
        purchased = any(e["event_name"] == "purchase" for e in evs)
        if (t["expected_outcome"] == "purchase") != purchased:
            c11.err(f"expected_outcome incohérent avec la présence d'un purchase {sid}")
        top = max(STEP_RANK[e["properties"]["funnel_step"]] for e in evs)
        if t["final_stage"] != STEPS[top]:
            c11.err(f"final_stage incohérent {sid}")
        # observabilité
        sig = friction_signals(evs, self.th)
        fired = {r for r, c in sig["count"].items() if c > 0}
        rule = t["expected_detection_rule"]
        expected = set() if rule == "NONE" else {rule}
        if fired != expected:
            c12.err(f"{t['scenario_id']}: règles déclenchées {sorted(fired)} != attendues {sorted(expected)} ({sid})")
            return
        if rule == "NONE":
            if t["expected_friction"] != "false" or t["issue_stage"] != "none" or int(t["attempts"]) != 0:
                c11.err(f"incohérence interne S1 {sid}")
            return
        if t["expected_friction"] != "true":
            c11.err(f"expected_friction devrait être true {sid}")
        if sig["first"].get(rule) != t["issue_stage"]:
            c12.err(f"issue_stage {t['issue_stage']} != étape du premier signal {sig['first'].get(rule)} ({sid})")
        # attempts = nombre d'occurrences du signal (R03 : pages lentes + expirations)
        if int(t["attempts"]) != sig["count"][rule]:
            c12.err(f"attempts {t['attempts']} != occurrences observées {sig['count'][rule]} ({rule}, {sid})")

    # ------------------------------------------------------------------ orchestration
    def run(self) -> dict:
        self.load_refs()
        events_path = next((self.dir / "raw" / n for n in ("events.jsonl", "events.jsonl.gz") if (self.dir / "raw" / n).exists()), None)
        if events_path is None:
            raise FileNotFoundError("raw/events.jsonl(.gz) introuvable")
        n_lines = 0
        n_ok = 0
        parse_errors = 0
        n_bytes = events_path.stat().st_size
        total_hint = (self.manifest or {}).get("volume", {}).get("n_event_lines", 0)
        n_parts = max(1, math.ceil(total_hint / PARTITION_THRESHOLD)) if total_hint else 1
        tmp = self.dir / ".validation_tmp"
        part_files = []
        parts_mem: dict = defaultdict(list)
        if n_parts > 1:
            tmp.mkdir(exist_ok=True)
            part_files = [open(tmp / f"p{i}.jsonl", "w", encoding="utf-8") for i in range(n_parts)]
        prev_cts = None
        disorder_arrivals = 0
        max_ets_seen = 0
        t_arrival_inversions = 0
        with _open_text(events_path) as fh:
            for line in fh:
                n_lines += 1
                try:
                    rec = json.loads(line)
                except json.JSONDecodeError:
                    parse_errors += 1
                    self.checks["C01"].err(f"ligne JSON invalide n°{n_lines}")
                    continue
                if not self.check_record(rec, line):
                    continue
                n_ok += 1
                self.stats["event_counts"][rec["event_name"]] += 1
                self.hash_buf.append(int(rec["event_id"].replace("-", "")[:15], 16))
                if len(self.hash_buf) >= 500_000:
                    self.hash_chunks.append(np.array(self.hash_buf, dtype=np.int64))
                    self.hash_buf = []
                # ordre de réception
                if prev_cts is not None and rec["_cts"] < prev_cts:
                    self.checks["C15"].err(f"fichier non ordonné par collector_timestamp (ligne {n_lines})")
                prev_cts = rec["_cts"]
                if rec["_ets"] < max_ets_seen:
                    t_arrival_inversions += 1
                else:
                    max_ets_seen = rec["_ets"]
                lag = rec["_cts"] - rec["_ets"]
                if lag > (self.cfg["delivery"]["late_delay_ms"]["min"] if self.cfg else 10_000) and rec["event_id"] not in self.declared_late \
                        and rec["event_id"] not in self.declared_dups:
                    self.checks["C15"].err(f"retard important non déclaré {rec['event_id']} ({lag} ms)")
                if rec["event_id"] in self.declared_late:
                    self.checks["C15"].info()
                sid = rec["session_id"]
                if n_parts > 1:
                    part_files[zlib.crc32(sid.encode()) % n_parts].write(json.dumps(rec) + "\n")
                else:
                    parts_mem[sid].append(rec)
        for f in part_files:
            f.close()
        # unicité globale des event_id
        if self.hash_buf:
            self.hash_chunks.append(np.array(self.hash_buf, dtype=np.int64))
        hashes = np.concatenate(self.hash_chunks) if self.hash_chunks else np.array([], dtype=np.int64)
        n_extra_global = int(len(hashes) - len(np.unique(hashes)))
        self.hash_chunks, self.hash_buf = [], []

        if n_parts > 1:
            for i in range(n_parts):
                groups: dict = defaultdict(list)
                with open(tmp / f"p{i}.jsonl", encoding="utf-8") as fh:
                    for line in fh:
                        r = json.loads(line)
                        groups[r["session_id"]].append(r)
                for sid, recs in groups.items():
                    self.check_session(sid, recs)
            shutil.rmtree(tmp, ignore_errors=True)
        else:
            for sid, recs in parts_mem.items():
                self.check_session(sid, recs)
            parts_mem.clear()

        c05 = self.checks["C05"]
        missing = self.declared_dups - self.found_dups
        if missing:
            c05.err(f"{len(missing)} doublon(s) déclaré(s) absent(s) des données")
        if n_extra_global != self.dup_copies:
            c05.err(f"copies excédentaires d'event_id : {n_extra_global} globalement vs {self.dup_copies} intra-session (collision inter-sessions)")
        c05.notes.append(f"{self.dup_copies} copie(s) dupliquée(s) retrouvée(s) ; {len(self.declared_dups)} doublon(s) déclaré(s)")
        # transactions uniques
        if len(self.tx_hashes) != len(set(self.tx_hashes)):
            self.checks["C05"].err("transaction_id dupliqué")
        self.finalize_session_level()
        # --- C13/C14/C11 globaux
        n_sessions = len(self.sess_stats)
        for sid, t in self.truth.items():
            if not t.get("_seen"):
                self.checks["C11"].err(f"session de la vérité terrain sans événements {sid}")
        if self.cfg:
            mix = self.cfg["scenario_mix_normalized"]
            obs = Counter(t["scenario_id"] for t in self.truth.values())
            tol = self.cfg["validation"]["scenario_tolerance_sigma"]
            worst = 0.0
            for sc, p in mix.items():
                exp = p * n_sessions
                sd = math.sqrt(max(n_sessions * p * (1 - p), 1e-9))
                z = (obs.get(sc, 0) - exp) / sd
                worst = max(worst, abs(z))
                if abs(z) > tol:
                    self.checks["C13"].err(f"{sc}: observé {obs.get(sc, 0)} vs attendu {exp:.1f} (z={z:.2f})")
            self.checks["C13"].notes.append(f"écart maximal observé = {worst:.2f} écarts-types (tolérance {tol})")
            vol = self.manifest["volume"]
            c14 = self.checks["C14"]
            if vol["n_sessions"] != n_sessions:
                c14.err(f"sessions: manifeste {vol['n_sessions']} vs données {n_sessions}")
            if vol["n_event_lines"] != n_lines:
                c14.err(f"lignes: manifeste {vol['n_event_lines']} vs fichier {n_lines}")
            if vol["n_events_unique"] != n_lines - self.dup_copies:
                c14.err(f"événements uniques: manifeste {vol['n_events_unique']} vs {n_lines - self.dup_copies}")
            if vol["n_duplicate_lines"] != self.dup_copies:
                c14.err(f"doublons: manifeste {vol['n_duplicate_lines']} vs observés {self.dup_copies}")
            sha = self.manifest["reproducibility"].get("events_jsonl_sha256_uncompressed")
            if sha and not str(events_path).endswith(".gz"):
                import hashlib
                h = hashlib.sha256()
                with open(events_path, "rb") as fh:
                    for chunk in iter(lambda: fh.read(1 << 20), b""):
                        h.update(chunk)
                if h.hexdigest() != sha:
                    c14.err("sha256 de events.jsonl différent du manifeste (fichier modifié après génération ?)")
        else:
            self.checks["C13"].skipped = self.checks["C14"].skipped = True
        c15 = self.checks["C15"]
        c15.notes.append(f"{c15.intentional} événement(s) en retard volontaire observé(s) ; {t_arrival_inversions} lignes reçues après un événement plus récent (désordre de réception)")
        missing_late = len(self.declared_late) - c15.intentional
        if missing_late > 0:
            c15.err(f"{missing_late} retard(s) déclaré(s) absents des données")
        return self.build_report(n_lines, n_ok, parse_errors, n_bytes, n_sessions, t_arrival_inversions, events_path)

    def finalize_session_level(self):
        c06 = self.checks["C06"]
        by_user = defaultdict(list)
        for did, sidx, st, en, consent in self.sess_summary:
            if consent:
                by_user[did].append((sidx, st, en))
        overlaps = 0
        for did, lst in by_user.items():
            lst.sort()
            if [x[0] for x in lst] != list(range(1, len(lst) + 1)):
                c06.err(f"session_index non contigu pour {did}")
            for a, b in zip(lst, lst[1:]):
                if b[1] < a[1]:
                    c06.err(f"session_index non croissant dans le temps pour {did}")
                if b[1] < a[2]:
                    overlaps += 1
        if overlaps:
            c06.notes.append(f"{overlaps} chevauchement(s) de sessions d'un même utilisateur (rare, toléré)")
        c06.notes.append(f"{len(by_user)} utilisateurs persistants (consentement) analysés")

    def build_report(self, n_lines, n_ok, parse_errors, n_bytes, n_sessions, inversions, events_path):
        checks = [c.to_dict() for c in self.checks.values()]
        acc = sum(c.accidental for c in self.checks.values())
        intent = sum(c.intentional for c in self.checks.values())
        ss = self.sess_stats
        by_sc = defaultdict(lambda: Counter())
        durs = []
        for sc, n, dur, purch, dev, plat in ss:
            by_sc[sc]["sessions"] += 1
            by_sc[sc]["purchases"] += int(purch)
            by_sc[sc]["events"] += n
            durs.append(dur)
        scen = {sc: {"sessions": c["sessions"], "share": round(c["sessions"] / max(1, len(ss)), 4),
                     "purchase_rate": round(c["purchases"] / c["sessions"], 4), "mean_events": round(c["events"] / c["sessions"], 2)}
                for sc, c in sorted(by_sc.items())}
        lt = np.array(self.load_times) if self.load_times else np.array([0])
        dur = np.array(durs) if durs else np.array([0.0])
        n_unique = n_lines - self.dup_copies
        ec = dict(self.stats["event_counts"])
        report = {
            "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "data_nature": "SYNTHÉTIQUE : ces statistiques décrivent la simulation, pas des utilisateurs réels.",
            "source_file": str(events_path.name),
            "summary": {"status": "PASS" if acc == 0 else "FAIL", "accidental_errors": acc, "intentional_anomalies_total": intent,
                        "intentional_anomalies_note": "doublons d'envoi + arrivées tardives déclarés dans delivery_anomalies.csv (non comptés comme erreurs)"},
            "volume": {"event_lines": n_lines, "events_unique": n_unique, "sessions": n_sessions, "json_parse_errors": parse_errors,
                       "file_size_bytes": n_bytes, "distinct_persistent_users": len({s[0] for s in self.sess_summary if s[4]}),
                       "lines_received_after_a_more_recent_event": inversions},
            "checks": checks,
            "distributions": {
                "event_counts": dict(sorted(ec.items(), key=lambda kv: -kv[1])),
                "scenarios": scen,
                "identity_per_session": dict(self.stats["identity"]),
                "purchase_payment_type": dict(self.stats["payment_type"]),
                "load_time_ms": {"p50": int(np.percentile(lt, 50)), "p95": int(np.percentile(lt, 95)), "max": int(lt.max()),
                                 "share_above_slow_threshold": round(float((lt > self.th["slow_load_ms"]).mean()), 4)},
                "session_duration_s": {"p50": round(float(np.percentile(dur, 50)), 1), "p90": round(float(np.percentile(dur, 90)), 1),
                                       "max": round(float(dur.max()), 1)},
            },
            "notes": ["La conversion (parts d'achats) est un artefact des paramètres de simulation, centrée sur le parcours étudié ; "
                      "elle n'est pas comparable à un taux de conversion réel."],
        }
        return report


def run_quality_checks(data_dir, write_report: bool = True) -> dict:
    data_dir = Path(data_dir)
    v = Validator(data_dir)
    rep = v.run()
    if write_report:
        (data_dir / "reports").mkdir(exist_ok=True)
        (data_dir / "reports" / "quality_report.json").write_text(json.dumps(rep, ensure_ascii=False, indent=2), encoding="utf-8")
    return rep


def main(argv=None):
    ap = argparse.ArgumentParser(description="Contrôles qualité du jeu de données synthétique")
    ap.add_argument("--data-dir", default="data")
    ap.add_argument("--no-report", action="store_true")
    a = ap.parse_args(argv)
    rep = run_quality_checks(a.data_dir, write_report=not a.no_report)
    for c in rep["checks"]:
        print(f"[{c['status']:7}] {c['id']} {c['title']}  (erreurs={c['accidental_errors']}, volontaires={c['intentional_anomalies']})")
        for ex in c.get("examples", [])[:3]:
            print("          ->", ex)
    s = rep["summary"]
    print(f"\nStatut global : {s['status']} — {s['accidental_errors']} erreur(s) accidentelle(s), {s['intentional_anomalies_total']} anomalie(s) volontaire(s)")
    return 0 if s["status"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
