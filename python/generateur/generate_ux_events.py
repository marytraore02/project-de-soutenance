#!/usr/bin/env python3
"""
Générateur de données comportementales synthétiques (Web & Mobile - Afrique)
=============================================================================

Projet : "Mise en place d'une plateforme de Big Data pour l'analyse des
données comportementales et l'optimisation de l'expérience utilisateur des
plateformes web et mobile en Afrique".

CE QUE FAIT CE SCRIPT (en langage simple) :
Il invente (simule) des événements comportementaux réalistes -- comme si de
vrais utilisateurs naviguaient sur une appli/site en Afrique -- et les
enregistre dans un fichier JSON et/ou CSV. Il prend en compte les
contraintes réelles du marché : réseaux 2G/3G/4G/WiFi instables, téléphones
Android d'entrée de gamme, coupures réseau, pages lourdes qui chargent
lentement, etc.

CE QUE CE SCRIPT NE FAIT PAS : il n'envoie rien vers Kafka. Il se contente
de créer le fichier. L'envoi vers Kafka se fait ENSUITE, avec le script
séparé "kafka_producer.py", qui relit ce fichier et le publie événement par
événement sur un topic Kafka. Ça colle au pipeline : générer -> fichier ->
Kafka -> Flink -> ClickHouse -> Grafana.

UTILISATION : modifiez les valeurs dans la section "CONFIGURATION" juste
ci-dessous, puis lancez simplement :
    python3 generate_ux_events.py
"""

import csv
import heapq
import itertools
import json
import os
import random
import sys
import uuid
from datetime import datetime, timedelta, timezone

# ============================================================================
# CONFIGURATION -- modifiez ces valeurs selon vos besoins, puis lancez le
# script directement (aucun argument en ligne de commande n'est nécessaire).
# ============================================================================

NUM_EVENTS = 100                    # Nombre total d'événements à générer
START_DATE = "2026-11-01T08:00:00Z"  # Début de la période simulée (ISO8601)
END_DATE = "2026-11-01T20:00:00Z"    # Fin de la période simulée (ISO8601)
OUTPUT_FORMAT = "json"             # "json", "csv" ou "both"
OUTPUT_DIR = "/home/mary/Documents/soutenance/project-de-soutenance/dataset/synthetique"  # Dossier où seront créés les fichiers
SEED = None                        # Mettez un entier (ex: 42) pour obtenir
                                    # toujours exactement les mêmes données ;
                                    # laissez None pour un résultat différent
                                    # à chaque exécution.

# ============================================================================
# FIN DE LA CONFIGURATION -- le reste du fichier n'a normalement pas besoin
# d'être modifié.
# ============================================================================


# Tolérance maximale au désordre (doit couvrir le pire délai hors-ligne, 5 min)
MAX_OUT_OF_ORDERNESS_SECONDS = 360


# ----------------------------------------------------------------------------
# 1. REFERENTIELS / DISTRIBUTIONS METIER
# ----------------------------------------------------------------------------

COUNTRIES = ["ML", "CI", "SN", "BF", "BJ"]
COUNTRY_WEIGHTS = [0.40, 0.20, 0.20, 0.12, 0.08]

OPERATORS_BY_COUNTRY = {
    "ML": ["Orange", "Malitel", "Moov"],
    "CI": ["Orange", "MTN", "Moov"],
    "SN": ["Orange", "Free", "Moov"],
    "BF": ["Orange", "Moov", "Autre"],
    "BJ": ["MTN", "Moov", "Autre"],
}

# (platform, device_tier, poids) -- 65% du trafic doit être mobile sur
# low_end_android ou mid_range_android (22+18+15+10 = 65%).
DEVICE_PROFILES = [
    ("mobile_app", "low_end_android", 0.22),
    ("mobile_web", "low_end_android", 0.18),
    ("mobile_app", "mid_range_android", 0.15),
    ("mobile_web", "mid_range_android", 0.10),
    ("mobile_app", "high_end_ios", 0.10),
    ("mobile_web", "high_end_ios", 0.05),
    ("desktop_web", "desktop", 0.20),
]

# Distribution réseau conditionnée par le device_tier
NETWORK_BY_TIER = {
    "low_end_android":   [("2G", 0.30), ("3G", 0.45), ("4G", 0.20), ("WiFi", 0.05)],
    "mid_range_android": [("2G", 0.10), ("3G", 0.35), ("4G", 0.40), ("WiFi", 0.15)],
    "high_end_ios":      [("2G", 0.02), ("3G", 0.13), ("4G", 0.45), ("WiFi", 0.40)],
    "desktop":           [("2G", 0.00), ("3G", 0.02), ("4G", 0.18), ("WiFi", 0.80)],
}

# Parcours utilisateurs réalistes (séquences de pages cohérentes)
USER_JOURNEYS = [
    ["/accueil", "/connexion", "/transfert-argent"],
    ["/accueil", "/catalogue", "/panier", "/paiement-facture"],
    ["/accueil", "/connexion", "/catalogue", "/panier"],
    ["/accueil", "/transfert-argent"],
    ["/accueil", "/connexion"],
    ["/accueil", "/catalogue"],
    ["/accueil"],
]
JOURNEY_WEIGHTS = [0.22, 0.20, 0.15, 0.15, 0.10, 0.10, 0.08]

# Eléments cliquables par page (pour des interactions cohérentes)
PAGE_ELEMENTS = {
    "/accueil": ["menu-nav", "btn-voir-offres", "btn-connexion"],
    "/connexion": ["input-telephone", "input-code", "btn-valider"],
    "/transfert-argent": ["input-montant", "input-destinataire", "btn-valider"],
    "/paiement-facture": ["input-montant", "select-facture", "btn-payer"],
    "/catalogue": ["menu-nav", "card-produit", "btn-ajouter-panier"],
    "/panier": ["btn-supprimer", "btn-payer", "input-quantite"],
}

# Poids moyen (Ko) d'une page avant variation aléatoire (le catalogue, riche
# en images produits, est volontairement le plus lourd)
PAGE_BASE_WEIGHT_KB = {
    "/accueil": 450,
    "/connexion": 200,
    "/transfert-argent": 350,
    "/paiement-facture": 380,
    "/catalogue": 900,
    "/panier": 300,
}

# Débit effectif perçu par réseau (Ko/s, après compression/optimisation
# habituelle des pages) et latence réseau (ms). Ces valeurs sont calibrées
# pour respecter la règle métier explicite (page > 800 Ko en 2G/3G -> entre
# 3500 et 12000 ms), pas pour représenter un débit brut radio réel.
NETWORK_SPEED_KBPS = {"2G": 150, "3G": 400, "4G": 1500, "WiFi": 4000}
NETWORK_LATENCY_MS = {"2G": (400, 1200), "3G": (150, 500), "4G": (40, 150), "WiFi": (10, 60)}

RAGE_CLICK_TARGETS = ["btn-payer", "btn-valider"]

CSV_FIELDS = [
    "event_id", "session_id", "user_id", "timestamp_client", "timestamp_server",
    "platform", "device_tier", "network_type", "operator", "country",
    "event_type", "page_url", "element_id", "load_time_ms", "payload_size_kb",
    "http_status", "is_offline_buffered",
]


# ----------------------------------------------------------------------------
# 2. FONCTIONS UTILITAIRES (dates, tirages pondérés, métier réseau)
# ----------------------------------------------------------------------------

# Transforme une date écrite en texte (ex: "2026-11-01T08:00:00Z") en un
# objet date/heure que Python peut manipuler (additionner, comparer, etc).
def parse_iso(dt_str):
    return datetime.fromisoformat(dt_str.replace("Z", "+00:00"))


# Fait l'inverse de parse_iso : transforme un objet date/heure Python en
# texte, dans un format TOUJOURS identique (avec millisecondes, ex:
# "2026-11-01T08:00:00.123Z"). C'est important : si le format changeait de
# longueur d'un événement à l'autre, trier les événements par date en tant
# que simples textes donnerait un résultat faux.
def to_iso(dt):
    dt_utc = dt.astimezone(timezone.utc)
    return dt_utc.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt_utc.microsecond // 1000:03d}Z"


# Tire au hasard le "profil" d'un appareil (type de plateforme + type de
# téléphone), en respectant les pourcentages fixés dans DEVICE_PROFILES
# (ex: 22% de chances de tomber sur "mobile_app + low_end_android").
def pick_device_profile():
    profiles = [(p, t) for (p, t, _w) in DEVICE_PROFILES]
    weights = [w for (_p, _t, w) in DEVICE_PROFILES]
    return random.choices(profiles, weights=weights, k=1)[0]


# Tire au hasard un type de réseau (2G/3G/4G/WiFi) adapté au type de
# téléphone : un vieux téléphone a plus de chances d'être sur un réseau lent.
def pick_network(device_tier):
    options = NETWORK_BY_TIER[device_tier]
    nets = [n for n, _w in options]
    weights = [w for _n, w in options]
    return random.choices(nets, weights=weights, k=1)[0]


# Tire au hasard un pays parmi la liste, selon les pourcentages définis.
def pick_country():
    return random.choices(COUNTRIES, weights=COUNTRY_WEIGHTS, k=1)[0]


# Choisit au hasard un opérateur téléphonique parmi ceux qui existent dans
# le pays tiré juste avant (ex: pas de "Malitel" si le pays est la Côte d'Ivoire).
def pick_operator(country):
    return random.choice(OPERATORS_BY_COUNTRY[country])


# Tire au hasard un "parcours utilisateur" complet (ex: accueil -> connexion
# -> transfert d'argent), selon les pourcentages définis dans JOURNEY_WEIGHTS.
def pick_journey():
    return random.choices(USER_JOURNEYS, weights=JOURNEY_WEIGHTS, k=1)[0]


# Calcule le poids (en Ko) d'une page visitée, avec une petite variation
# aléatoire autour d'une valeur de base, pour que ce ne soit jamais
# exactement le même chiffre d'un événement à l'autre.
def gen_payload_size_kb(page):
    base = PAGE_BASE_WEIGHT_KB.get(page, 300)
    variation = random.uniform(0.6, 1.6)
    return max(20, int(base * variation))


# Calcule combien de temps (en millisecondes) une page met à charger, selon
# le réseau et le poids de la page : plus le réseau est lent et la page
# lourde, plus ça met du temps. Une règle spéciale garantit qu'en 2G/3G, une
# page de plus de 800 Ko met toujours entre 3500 ms et 12000 ms à charger.
def compute_load_time_ms(network_type, payload_kb):
    if network_type in ("2G", "3G") and payload_kb > 800:
        return random.randint(3500, 12000)

    speed = NETWORK_SPEED_KBPS[network_type]
    lat_min, lat_max = NETWORK_LATENCY_MS[network_type]
    latency = random.randint(lat_min, lat_max)
    transfer = (payload_kb / speed) * 1000
    jitter = random.uniform(0.9, 1.3)
    load_time = latency + transfer * jitter

    return int(load_time)


# Choisit un code de réponse HTTP (200 = ça marche, 408/503 = erreur, etc).
# Les réseaux lents (2G/3G) ont un peu plus de chances de tomber en erreur,
# comme dans la vraie vie.
def pick_http_status(event_type, network_type, forced=None):
    if forced is not None:
        return forced
    if event_type in ("page_load", "api_call"):
        if network_type in ("2G", "3G"):
            return random.choices([200, 400, 408, 500, 503], weights=[88, 3, 5, 2, 2])[0]
        return random.choices([200, 400, 408, 500, 503], weights=[97, 1, 1, 0.5, 0.5])[0]
    return 200


# ----------------------------------------------------------------------------
# 3. TAMPON DE RE-ORDONNANCEMENT (simulation watermark Flink)
# ----------------------------------------------------------------------------

class ReorderBuffer:
    """
    EN LANGAGE SIMPLE : cette classe met de côté les événements qui
    arrivent "en retard" (à cause d'une coupure réseau simulée), et ne les
    laisse repartir vers le fichier de sortie qu'une fois qu'on est
    raisonnablement sûr qu'aucun événement plus ancien ne va encore
    débarquer. C'est exactement le principe des "watermarks" d'Apache
    Flink. Avantage : on n'a jamais besoin de garder TOUS les événements en
    mémoire, juste une petite fenêtre glissante.
    """

    def __init__(self, max_out_of_orderness_seconds=MAX_OUT_OF_ORDERNESS_SECONDS):
        self._heap = []
        self._counter = itertools.count()
        self._max_lateness = timedelta(seconds=max_out_of_orderness_seconds)
        self._watermark = None

    # Ajoute un nouvel événement dans le tampon, et met à jour le
    # "watermark" (= l'horodatage le plus récent vu jusqu'à présent).
    def add(self, event):
        ts_server = parse_iso(event["timestamp_server"])
        if self._watermark is None or ts_server > self._watermark:
            self._watermark = ts_server
        heapq.heappush(self._heap, (ts_server, next(self._counter), event))

    # Renvoie (et retire du tampon) tous les événements désormais "prêts" à
    # être écrits : ceux dont l'horodatage est assez ancien par rapport au
    # watermark pour qu'on soit sûr de ne plus rien recevoir d'encore plus
    # vieux qu'eux.
    def poll_ready(self):
        ready = []
        if self._watermark is None:
            return ready
        threshold = self._watermark - self._max_lateness
        while self._heap and self._heap[0][0] <= threshold:
            _, _, event = heapq.heappop(self._heap)
            ready.append(event)
        return ready

    # Vide complètement le tampon (utilisé à la toute fin du programme),
    # en renvoyant ce qui reste, toujours trié du plus ancien au plus récent.
    def drain_all(self):
        drained = []
        while self._heap:
            _, _, event = heapq.heappop(self._heap)
            drained.append(event)
        return drained


# ----------------------------------------------------------------------------
# 4. ECRITURE EN STREAMING (JSONL / CSV)
# ----------------------------------------------------------------------------

class StreamWriter:
    """
    EN LANGAGE SIMPLE : cette classe écrit les événements dans le(s)
    fichier(s) de sortie AU FUR ET A MESURE qu'ils sont prêts, une ligne à
    la fois. On ne garde donc jamais tous les événements en mémoire en même
    temps, ce qui permet de générer des millions de lignes sans problème.
    """

    # Ouvre (et prépare) les fichiers de sortie selon le format demandé
    # (uniquement JSON, uniquement CSV, ou les deux à la fois).
    def __init__(self, output_dir, output_format):
        os.makedirs(output_dir, exist_ok=True)
        self.output_format = output_format
        self.json_file = None
        self.csv_file = None
        self.csv_writer = None

        if output_format in ("json", "both"):
            path = os.path.join(output_dir, "ux_events.jsonl")
            self.json_file = open(path, "w", encoding="utf-8")

        if output_format in ("csv", "both"):
            path = os.path.join(output_dir, "ux_events.csv")
            self.csv_file = open(path, "w", encoding="utf-8", newline="")
            self.csv_writer = csv.DictWriter(self.csv_file, fieldnames=CSV_FIELDS)
            self.csv_writer.writeheader()

    # Écrit UN SEUL événement dans le(s) fichier(s) déjà ouverts.
    def write(self, event):
        if self.json_file is not None:
            self.json_file.write(json.dumps(event, ensure_ascii=False) + "\n")
        if self.csv_writer is not None:
            self.csv_writer.writerow(event)

    # Ferme proprement les fichiers une fois la génération terminée.
    def close(self):
        if self.json_file is not None:
            self.json_file.close()
        if self.csv_file is not None:
            self.csv_file.close()


# ----------------------------------------------------------------------------
# 5. GENERATION D'UN EVENEMENT / D'UNE SESSION
# ----------------------------------------------------------------------------

# Construit UN événement complet (toutes ses informations : appareil,
# réseau, page visitée, temps de chargement, code HTTP...) sous forme de
# dictionnaire Python, prêt à être écrit dans un fichier.
def build_event(session_ctx, event_type, page, element_id, ts_client, forced_http=None):
    device_tier = session_ctx["device_tier"]
    network_type = session_ctx["network_type"]

    if event_type in ("page_load", "api_call"):
        payload_kb = gen_payload_size_kb(page)
        load_time = compute_load_time_ms(network_type, payload_kb)
    else:
        payload_kb = random.randint(1, 15)
        load_time = 0

    http_status = pick_http_status(event_type, network_type, forced=forced_http)

    return {
        "event_id": f"evt_{uuid.uuid4()}",
        "session_id": session_ctx["session_id"],
        "user_id": session_ctx["user_id"],
        "timestamp_client": to_iso(ts_client),
        "timestamp_server": to_iso(ts_client),  # ajusté ensuite par apply_offline_shift
        "platform": session_ctx["platform"],
        "device_tier": device_tier,
        "network_type": network_type,
        "operator": session_ctx["operator"],
        "country": session_ctx["country"],
        "event_type": event_type,
        "page_url": page,
        "element_id": element_id,
        "load_time_ms": load_time,
        "payload_size_kb": payload_kb,
        "http_status": http_status,
        "is_offline_buffered": False,
    }


# Simule une coupure réseau : pour 15% des événements passant par un réseau
# 2G/3G, on dit que l'événement est resté "coincé" sur le téléphone, et on
# retarde artificiellement son heure d'arrivée côté serveur (30s à 5min
# après l'heure réelle côté client). Pour les autres événements, on ajoute
# juste un petit délai réseau tout à fait normal.
def apply_offline_shift(event, stats):
    ts_client = parse_iso(event["timestamp_client"])
    if event["network_type"] in ("2G", "3G") and random.random() < 0.15:
        delay = timedelta(seconds=random.randint(30, 300))
        event["timestamp_server"] = to_iso(ts_client + delay)
        event["is_offline_buffered"] = True
        stats["offline_events"] += 1
    else:
        delay = timedelta(milliseconds=random.randint(20, 400))
        event["timestamp_server"] = to_iso(ts_client + delay)
    return event


# Génère TOUS les événements d'UNE SEULE session utilisateur : choisit
# l'appareil/réseau/pays, suit un parcours de pages cohérent, et ajoute
# éventuellement une anomalie (rage clicks, abandon sur lenteur, échec de
# transaction). Renvoie la liste des événements, ainsi que l'heure à
# laquelle la session s'est terminée.
def generate_session_events(current_time, stats):
    platform, device_tier = pick_device_profile()
    network_type = pick_network(device_tier)
    country = pick_country()
    operator = pick_operator(country)

    session_ctx = {
        "session_id": f"sess_{uuid.uuid4().hex[:10]}",
        "user_id": f"usr_{random.randint(10000, 99999)}",
        "platform": platform,
        "device_tier": device_tier,
        "network_type": network_type,
        "operator": operator,
        "country": country,
    }

    journey = pick_journey()
    is_rage_click_session = random.random() < 0.10
    is_abandon_session = (not is_rage_click_session) and random.random() < 0.08
    is_failed_tx_session = "/transfert-argent" in journey and random.random() < 0.12

    events = []
    ts = current_time

    for page in journey:
        # 1. Chargement de la page
        page_load = build_event(session_ctx, "page_load", page, None, ts)
        events.append(page_load)
        ts += timedelta(milliseconds=page_load["load_time_ms"] + random.randint(100, 800))

        # Anomalie : abandon brutal juste après un chargement très lent (> 6000 ms)
        if is_abandon_session and page_load["load_time_ms"] > 6000:
            stats["abandon_sessions"] += 1
            return events, ts

        # 2. Quelques interactions (clicks / scroll) sur la page
        elements = PAGE_ELEMENTS.get(page, ["menu-nav"])
        for _ in range(random.randint(1, 3)):
            el = random.choice(elements)
            etype = random.choice(["click", "scroll"])
            events.append(build_event(session_ctx, etype, page, el, ts))
            ts += timedelta(milliseconds=random.randint(300, 2500))

        # 3. Anomalie : rage clicks (4 à 6 clics en moins de 2s) sur les pages
        #    de validation/paiement, suite à une lenteur ou une erreur
        if is_rage_click_session and page in ("/transfert-argent", "/paiement-facture", "/panier"):
            target = random.choice(RAGE_CLICK_TARGETS)
            for _ in range(random.randint(4, 6)):
                events.append(build_event(session_ctx, "click", page, target, ts))
                ts += timedelta(milliseconds=random.randint(150, 450))  # total < 2s
            stats["rage_click_sessions"] += 1

        # 4. Appel API pour les pages transactionnelles
        if page in ("/transfert-argent", "/paiement-facture"):
            forced_http = None
            if is_failed_tx_session and page == "/transfert-argent":
                forced_http = random.choice([408, 503])

            api_event = build_event(session_ctx, "api_call", page, "input-montant", ts, forced_http=forced_http)
            events.append(api_event)
            ts += timedelta(milliseconds=api_event["load_time_ms"] + random.randint(50, 300))

            if forced_http is not None:
                # Anomalie : échec transactionnel -> session interrompue
                stats["failed_transactions"] += 1
                return events, ts

            if random.random() < 0.03:
                events.append(build_event(session_ctx, "js_error", page, None, ts))
                ts += timedelta(milliseconds=random.randint(100, 500))

            events.append(build_event(session_ctx, "transaction_complete", page, None, ts, forced_http=200))
            ts += timedelta(milliseconds=random.randint(200, 600))

    return events, ts


# ----------------------------------------------------------------------------
# 6. BOUCLE PRINCIPALE DE GENERATION
# ----------------------------------------------------------------------------

# C'est LA fonction principale : elle orchestre tout, du début à la fin, en
# utilisant directement les valeurs de la section CONFIGURATION en haut du
# fichier. Elle crée des sessions les unes après les autres, passe chaque
# événement par le tampon de ré-ordonnancement (ReorderBuffer), écrit les
# événements "prêts" dans le(s) fichier(s), affiche la progression, et
# s'arrête une fois le nombre d'événements demandé atteint.
def generate():
    start_date = parse_iso(START_DATE)
    end_date = parse_iso(END_DATE)
    if end_date <= start_date:
        sys.exit("ERREUR : END_DATE doit être postérieur à START_DATE (voir la section CONFIGURATION).")

    stats = {
        "offline_events": 0,
        "rage_click_sessions": 0,
        "abandon_sessions": 0,
        "failed_transactions": 0,
        "sessions_count": 0,
        "events_generated": 0,
        "events_written": 0,
    }

    writer = StreamWriter(OUTPUT_DIR, OUTPUT_FORMAT)
    reorder_buffer = ReorderBuffer()

    # Petite fonction interne : écrit un événement dans le fichier et met
    # à jour le compteur. (On la garde séparée pour que la boucle principale
    # reste lisible.)
    def emit(event):
        writer.write(event)
        stats["events_written"] += 1

    target = NUM_EVENTS
    current_time = start_date
    next_progress_pct = 10
    date_overflow_warned = False

    try:
        while stats["events_written"] < target:
            stats["sessions_count"] += 1

            raw_events, next_time = generate_session_events(current_time, stats)
            current_time = next_time + timedelta(seconds=random.randint(1, 20))

            for ev in raw_events:
                apply_offline_shift(ev, stats)
                stats["events_generated"] += 1
                reorder_buffer.add(ev)

                for ready in reorder_buffer.poll_ready():
                    if stats["events_written"] >= target:
                        break
                    emit(ready)
                if stats["events_written"] >= target:
                    break

            pct = int(stats["events_written"] / target * 100) if target else 100
            if pct >= next_progress_pct:
                print(f"[Progression] {pct}% ({stats['events_written']}/{target} événements écrits)")
                next_progress_pct = (pct // 10 + 1) * 10

            if current_time > end_date and not date_overflow_warned:
                date_overflow_warned = True
                print(f"[Info] END_DATE atteinte à {stats['events_written']}/{target} événements ; "
                      f"la génération se poursuit au-delà de la plage de dates pour "
                      f"atteindre le volume demandé.", file=sys.stderr)

        # Vidage final du tampon de ré-ordonnancement (événements encore en attente)
        for ev in reorder_buffer.drain_all():
            if stats["events_written"] >= target:
                break
            emit(ev)

    finally:
        writer.close()

    print_summary(stats)


# Affiche un petit bilan à la fin : nombre d'événements écrits, de sessions
# avec anomalies, pourcentage d'événements hors-ligne, etc. Utilise
# directement les valeurs de la section CONFIGURATION.
def print_summary(stats):
    written = stats["events_written"] or 1
    pct_offline = stats["offline_events"] / written * 100

    print("\n" + "=" * 62)
    print("RÉSUMÉ DE LA GÉNÉRATION")
    print("=" * 62)
    print(f"Événements écrits            : {stats['events_written']}")
    print(f"Sessions générées            : {stats['sessions_count']}")
    print(f"Événements hors-ligne        : {stats['offline_events']} ({pct_offline:.2f}%)")
    print(f"Sessions avec rage clicks    : {stats['rage_click_sessions']}")
    print(f"Sessions avec abandon        : {stats['abandon_sessions']}")
    print(f"Transactions échouées (408/503) : {stats['failed_transactions']}")
    print(f"Format de sortie             : {OUTPUT_FORMAT}")
    print(f"Dossier de sortie            : {os.path.abspath(OUTPUT_DIR)}")
    print("=" * 62)


# ----------------------------------------------------------------------------
# 7. POINT D'ENTREE
# ----------------------------------------------------------------------------

# Point de départ du script : applique la graine aléatoire si elle est
# définie dans la configuration, puis lance la génération complète. Aucun
# argument en ligne de commande n'est nécessaire -- tout se règle en haut
# du fichier, dans la section CONFIGURATION.
def main():
    if SEED is not None:
        random.seed(SEED)
    print(f"Génération de {NUM_EVENTS} événements entre {START_DATE} "
          f"et {END_DATE} (format={OUTPUT_FORMAT})...\n")
    generate()


if __name__ == "__main__":
    main()

# python3 generate_ux_events.py --num-events 100000 --output-dir ./data --output-format json
