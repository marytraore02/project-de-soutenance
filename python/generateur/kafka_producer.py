#!/usr/bin/env python3
"""
Producteur Kafka pour les événements comportementaux UX
=========================================================

A QUOI SERT CE SCRIPT (en langage simple) :
Le premier script (generate_ux_events.py) crée des événements et les
enregistre dans un fichier (.jsonl ou .csv). CE script fait le travail
suivant : il ouvre ce fichier, le lit ligne par ligne, et envoie chaque
ligne (= chaque événement) vers un topic Kafka, comme si c'était un vrai
flux de données en direct. C'est le "producer" du pipeline Kafka -> Flink
-> ClickHouse -> Grafana.

UTILISATION : modifiez les valeurs dans la section "CONFIGURATION" juste
ci-dessous, puis lancez simplement :
    python3 kafka_producer.py

Pré-requis : la bibliothèque "kafka-python" doit être installée
    pip install kafka-python
et un broker Kafka doit tourner (par défaut on suppose localhost:9092).
"""

import csv
import json
import sys
import time
import os 
from dotenv import load_dotenv

load_dotenv()

# ============================================================================
# CONFIGURATION -- modifiez ces valeurs selon vos besoins, puis lancez le
# script directement (aucun argument en ligne de commande n'est nécessaire).
# ============================================================================

# Configuration Kafka
INPUT_FILE = "./data/ux_events.jsonl"  # Fichier créé par generate_ux_events.py
FILE_FORMAT = "json"                     # "auto", "json" ou "csv"
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS")  # Adresse du broker Kafka
TOPIC = os.getenv("KAFKA_TOPIC_UX")                   # Nom du topic Kafka cible
KEY_FIELD = "session_id"                 # Champ utilisé comme clé Kafka
                                          # (garde les événements d'une même
                                          # session sur la même partition)
BATCH_SIZE = 20                             # Nombre d'événements envoyés avant
                                          # de faire une pause (voir
                                          # SLEEP_SECONDS). Mettre un très
                                          # grand nombre pour désactiver le
                                          # découpage en batches.
SLEEP_SECONDS = 1                        # Pause, en secondes, entre deux
                                          # batches d'événements (mettre 0
                                          # pour enchaîner sans pause, au
                                          # débit maximal).


# ============================================================================
# FIN DE LA CONFIGURATION -- le reste du fichier n'a normalement pas besoin
# d'être modifié.
# ============================================================================


# Les colonnes du CSV qui doivent redevenir des nombres ou des booléens
# (dans un fichier CSV, tout est stocké sous forme de texte par défaut)
CSV_INT_FIELDS = ["load_time_ms", "payload_size_kb", "http_status"]
CSV_BOOL_FIELDS = ["is_offline_buffered"]


# ----------------------------------------------------------------------------
# LECTURE DU FICHIER (JSON Lines ou CSV), EN STREAMING
# ----------------------------------------------------------------------------

# Devine si le fichier est du JSON ou du CSV, à partir de son extension,
# sauf si FILE_FORMAT a été fixé explicitement à "json" ou "csv" plus haut.
def detect_format(file_path, explicit_format):
    if explicit_format != "auto":
        return explicit_format
    if file_path.lower().endswith(".csv"):
        return "csv"
    if file_path.lower().endswith((".jsonl", ".json", ".ndjson")):
        return "json"
    sys.exit("Impossible de deviner le format du fichier : réglez FILE_FORMAT sur 'json' ou 'csv'.")


# Lit le fichier JSON Lines UNE LIGNE A LA FOIS (et pas tout d'un coup),
# pour pouvoir traiter des fichiers énormes sans remplir la mémoire. Chaque
# ligne du fichier est déjà un événement complet au format JSON.
def read_json_lines(file_path):
    with open(file_path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                yield json.loads(line)


# Dans un CSV, tout est écrit comme du texte (même les nombres et les
# True/False). Cette fonction remet les bons types Python : les nombres
# redeviennent des entiers, "True"/"False" redevient un vrai booléen, et
# une case vide redevient None (comme "null" en JSON).
def cast_csv_row(row):
    for field in CSV_INT_FIELDS:
        if row.get(field) not in (None, ""):
            row[field] = int(row[field])
    for field in CSV_BOOL_FIELDS:
        if row.get(field) is not None:
            row[field] = row[field].strip().lower() == "true"
    if row.get("element_id") == "":
        row["element_id"] = None
    return row


# Lit le fichier CSV ligne par ligne (comme read_json_lines, mais pour le
# format CSV), et corrige les types de chaque ligne au passage.
def read_csv_rows(file_path):
    with open(file_path, "r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            yield cast_csv_row(row)


# Point d'entrée unique pour la lecture : choisit la bonne fonction de
# lecture (JSON ou CSV) selon le format détecté, et renvoie un flux
# d'événements (un générateur, donc rien n'est chargé en mémoire d'un coup).
def read_events(file_path, file_format):
    if file_format == "json":
        return read_json_lines(file_path)
    return read_csv_rows(file_path)


# ----------------------------------------------------------------------------
# CONNEXION A KAFKA
# ----------------------------------------------------------------------------

# Essaie de se connecter à Kafka. Si la bibliothèque "kafka-python" n'est
# pas installée, ou si aucun broker Kafka ne répond à l'adresse indiquée,
# on affiche un message d'erreur clair et on arrête proprement le script
# (plutôt que de planter avec une erreur Python illisible).
def build_kafka_producer(bootstrap_servers):
    try:
        from kafka import KafkaProducer
    except ImportError:
        sys.exit(
            "ERREUR : la bibliothèque 'kafka-python' n'est pas installée.\n"
            "Installez-la avec : pip install kafka-python"
        )

    try:
        producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            # On transforme chaque événement (dictionnaire Python) en texte
            # JSON, puis en octets, car c'est ce que Kafka attend.
            value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
            # La clé sert à dire à Kafka "ces messages vont ensemble" (ici,
            # les événements d'une même session) ; elle doit aussi être en octets.
            key_serializer=lambda k: k.encode("utf-8") if k is not None else None,
        )
        return producer
    except Exception as exc:
        sys.exit(
            f"ERREUR : impossible de se connecter au broker Kafka "
            f"'{bootstrap_servers}' ({exc}).\n"
            f"Vérifiez que Kafka tourne bien (ex: docker compose up) et que "
            f"l'adresse est correcte."
        )


# ----------------------------------------------------------------------------
# ENVOI DES EVENEMENTS VERS KAFKA
# ----------------------------------------------------------------------------

# C'est le coeur du script : on envoie les événements vers Kafka PAR PAQUETS
# (batches). Dès qu'on a envoyé BATCH_SIZE événements, on force leur envoi
# réel (flush) et on fait une pause de SLEEP_SECONDS avant d'attaquer le
# paquet suivant. Ça simule un flux qui arrive par vagues (plus réaliste
# qu'un envoi en continu), et ça évite de surcharger Kafka d'un seul coup.
def produce_events(producer, events, topic, key_field, batch_size, sleep_seconds):
    sent = 0
    events_in_current_batch = 0
    start_time = time.time()

    for event in events:
        key = str(event.get(key_field)) if key_field in event else None
        producer.send(topic, key=key, value=event)
        sent += 1
        events_in_current_batch += 1

        # Affiche où on en est tous les 1000 événements envoyés
        if sent % 1000 == 0:
            print(f"[Progression] {sent} événements envoyés vers le topic '{topic}'")

        # Le paquet (batch) est complet : on force l'envoi réel des messages
        # en attente, puis on marque une pause avant de continuer.
        if batch_size > 0 and events_in_current_batch >= batch_size:
            producer.flush()
            events_in_current_batch = 0
            if sleep_seconds > 0:
                time.sleep(sleep_seconds)

    # "flush" force Kafka à vraiment envoyer les tout derniers messages en
    # attente (le dernier paquet, possiblement incomplet) avant de terminer.
    producer.flush()
    elapsed = time.time() - start_time
    return sent, elapsed


# ----------------------------------------------------------------------------
# RESUME FINAL
# ----------------------------------------------------------------------------

# Affiche un petit bilan à la fin, pour savoir combien d'événements ont été
# envoyés et à quelle vitesse.
def print_summary(sent, elapsed, topic, bootstrap_servers):
    rate = sent / elapsed if elapsed > 0 else sent
    print("\n" + "=" * 56)
    print("RÉSUMÉ DE L'ENVOI KAFKA")
    print("=" * 56)
    print(f"Événements envoyés   : {sent}")
    print(f"Durée totale         : {elapsed:.2f} s")
    print(f"Débit moyen          : {rate:.1f} événements/s")
    print(f"Topic                : {topic}")
    print(f"Broker Kafka         : {bootstrap_servers}")
    print("=" * 56)


# ----------------------------------------------------------------------------
# POINT D'ENTREE
# ----------------------------------------------------------------------------

# Point de départ du script : utilise directement les valeurs de la section
# CONFIGURATION en haut du fichier pour lire le fichier d'événements, se
# connecter à Kafka, envoyer les événements, puis afficher le résumé. Aucun
# argument en ligne de commande n'est nécessaire.
def main():
    file_format = detect_format(INPUT_FILE, FILE_FORMAT)
    print(f"Lecture de '{INPUT_FILE}' (format détecté : {file_format})...")

    producer = build_kafka_producer(BOOTSTRAP_SERVERS)
    events = read_events(INPUT_FILE, file_format)

    print(f"Envoi vers le topic '{TOPIC}' sur {BOOTSTRAP_SERVERS}...\n")
    sent, elapsed = produce_events(
        producer, events, TOPIC, KEY_FIELD, BATCH_SIZE, SLEEP_SECONDS
    )
    producer.close()

    print_summary(sent, elapsed, TOPIC, BOOTSTRAP_SERVERS)


if __name__ == "__main__":
    main()