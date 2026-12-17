#!/usr/bin/env python3
"""Producteur Kafka pour les événements comportementaux UX.

Lit un fichier JSONL ou CSV et envoie ses événements vers Kafka.
Le topic cible est créé automatiquement s'il n'existe pas encore.

Le topic ux-events transporte le schéma riche du générateur JSONL (schéma A),
tel que produit par python/synthetic_ux_data/data/raw/events.jsonl.
Aucune conversion A -> B n'est effectuée : les événements sont envoyés tels quels.
"""

import csv
import json
import os
import sys
import time
from pathlib import Path

from dotenv import load_dotenv

# ============================================================================
# CONFIGURATION
# ============================================================================

INPUT_FILE = Path("/home/mary/Documents/soutenance/project-de-soutenance/python/synthetic_ux_data/data/raw/events.jsonl")
FILE_FORMAT = "json"                         # "auto", "json" ou "csv"
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
TOPIC = os.getenv("KAFKA_TOPIC_UX", "ux-events")
KEY_FIELD = "session_id"
BATCH_SIZE = 20
SLEEP_SECONDS = 1

CSV_INT_FIELDS = ["load_time_ms", "payload_size_kb", "http_status"]
CSV_BOOL_FIELDS = ["is_offline_buffered"]

# ============================================================================
# LECTURE DU FICHIER JSONL OU CSV
# ============================================================================

def detect_format(file_path: Path, explicit_format: str) -> str:
    if explicit_format in ("json", "csv"):
        return explicit_format
    if explicit_format != "auto":
        raise SystemExit("FILE_FORMAT doit être 'auto', 'json' ou 'csv'.")

    suffix = file_path.suffix.lower()
    if suffix == ".csv":
        return "csv"
    if suffix in (".jsonl", ".json", ".ndjson"):
        return "json"
    raise SystemExit(
        "Format de fichier inconnu : utilisez une extension .jsonl/.json/.ndjson "
        "ou .csv, ou réglez FILE_FORMAT explicitement."
    )


def read_json_lines(file_path: Path):
    """Lit un événement JSON par ligne, sans charger tout le fichier en mémoire."""
    with file_path.open("r", encoding="utf-8") as file:
        for line_number, line in enumerate(file, start=1):
            line = line.strip()
            if not line:
                continue
            try:
                event = json.loads(line)
            except json.JSONDecodeError as exc:
                raise ValueError(
                    f"JSON invalide à la ligne {line_number} de '{file_path}' : {exc}"
                ) from exc
            if not isinstance(event, dict):
                raise ValueError(
                    f"La ligne {line_number} de '{file_path}' doit contenir un objet JSON."
                )
            yield event


def cast_csv_row(row: dict) -> dict:
    for field in CSV_INT_FIELDS:
        if row.get(field) not in (None, ""):
            row[field] = int(row[field])

    for field in CSV_BOOL_FIELDS:
        value = row.get(field)
        if value not in (None, ""):
            row[field] = value.strip().lower() in ("true", "1", "yes", "oui")

    if row.get("element_id") == "":
        row["element_id"] = None
    return row


def read_csv_rows(file_path: Path):
    """Lit le CSV ligne par ligne et convertit les champs connus."""
    with file_path.open("r", encoding="utf-8", newline="") as file:
        reader = csv.DictReader(file)
        for row in reader:
            yield cast_csv_row(row)


def read_events(file_path: Path, file_format: str):
    if file_format == "json":
        return read_json_lines(file_path)
    return read_csv_rows(file_path)


# ============================================================================
# CONNEXION AU PRODUCTEUR KAFKA
# ============================================================================

def build_kafka_producer(bootstrap_servers: str):
    try:
        from kafka import KafkaProducer, Serializer
    except ImportError:
        raise SystemExit(
            "ERREUR : 'kafka-python' n'est pas installé.\n"
            "Installez-le avec : pip install kafka-python"
        )

    # kafka-python 3.x attend des objets Serializer avec la signature :
    # serialize(topic, headers, data). Cela évite les DeprecationWarning
    # déclenchés par les anciennes fonctions lambda à un seul argument.
    class SessionKeySerializer(Serializer):
        def serialize(self, topic, headers, data):
            if data is None:
                return None
            return str(data).encode("utf-8")

    class JsonUtf8Serializer(Serializer):
        def serialize(self, topic, headers, data):
            if data is None:
                return None
            return json.dumps(data, ensure_ascii=False).encode("utf-8")

    try:
        return KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            key_serializer=SessionKeySerializer(),
            value_serializer=JsonUtf8Serializer(),
        )
    except Exception as exc:
        raise SystemExit(
            f"ERREUR : impossible de se connecter au broker Kafka "
            f"'{bootstrap_servers}' ({exc}). Vérifiez que Kafka est démarré "
            "et que l'adresse du broker est correcte."
        ) from exc


# ============================================================================
# ENVOI DES ÉVÉNEMENTS
# ============================================================================

def produce_events(producer, events, topic, key_field, batch_size, sleep_seconds):
    sent = 0
    events_in_current_batch = 0
    start_time = time.time()

    for event in events:
        # Le topic ux-events transporte le schéma riche A tel quel (events.jsonl).
        # Aucune conversion n'est effectuée ici : l'événement est envoyé tel quel.
        raw_key = event.get(key_field)
        key = str(raw_key) if raw_key is not None else None
        producer.send(topic, key=key, value=event)
        sent += 1
        events_in_current_batch += 1
        print(
            f"[Événement {sent} → {topic}] "
            f"{json.dumps(event, ensure_ascii=False)}",
            flush=True,
        )

        if sent % 1000 == 0:
            print(f"[Progression] {sent} événements envoyés vers '{topic}'.")

        if batch_size > 0 and events_in_current_batch >= batch_size:
            producer.flush()
            events_in_current_batch = 0
            if sleep_seconds > 0:
                time.sleep(sleep_seconds)

    producer.flush()
    elapsed = time.time() - start_time
    return sent, elapsed


# ============================================================================
# BILAN FINAL
# ============================================================================

def print_summary(sent, elapsed, topic, bootstrap_servers):
    rate = sent / elapsed if elapsed > 0 else float(sent)
    print("\n" + "=" * 56)
    print("RÉSUMÉ DE L'ENVOI KAFKA")
    print("=" * 56)
    print(f"Événements envoyés : {sent}")
    print(f"Durée totale       : {elapsed:.2f} s")
    print(f"Débit moyen        : {rate:.1f} événements/s")
    print(f"Topic              : {topic}")
    print(f"Broker Kafka       : {bootstrap_servers}")
    print("=" * 56)


# ============================================================================
# POINT D'ENTRÉE
# ============================================================================

def main() -> None:
    file_path = Path(INPUT_FILE)
    if not file_path.is_file():
        raise SystemExit(f"ERREUR : fichier source introuvable : {file_path.resolve()}")

    file_format = detect_format(file_path, FILE_FORMAT)
    print(f"Lecture de '{file_path}' (format : {file_format})...")

    # 1. Créer le topic (ou confirmer qu'il existe) AVANT de l'utiliser.
    # ensure_topic_exists(
    #     BOOTSTRAP_SERVERS,
    #     TOPIC,
    #     partitions=TOPIC_PARTITIONS,
    #     replication_factor=TOPIC_REPLICATION_FACTOR,
    # )

    # 2. Se connecter au producteur seulement après la vérification du topic.
    producer = build_kafka_producer(BOOTSTRAP_SERVERS)
    try:
        events = read_events(file_path, file_format)
        print(f"\nEnvoi vers le topic '{TOPIC}' sur {BOOTSTRAP_SERVERS}...\n")
        sent, elapsed = produce_events(
            producer,
            events,
            TOPIC,
            KEY_FIELD,
            BATCH_SIZE,
            SLEEP_SECONDS,
        )
    finally:
        producer.close()

    print_summary(sent, elapsed, TOPIC, BOOTSTRAP_SERVERS)


if __name__ == "__main__":
    main()
