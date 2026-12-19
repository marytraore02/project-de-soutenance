"""Producteur Kafka : rejoue un fichier clean_events (ou son échantillon) vers le topic rees46-events.

C'est un REJEU d'historique, pas une collecte en temps réel. Garanties utiles à Flink :
- les messages partent dans l'ordre chronologique du fichier (instant, rang de l'action, source_row) ;
- la clé du message est user_session : toutes les lignes d'une session vont dans la même partition,
  donc Flink les reçoit dans l'ordre exact du fichier ; avec max_in_flight = 1 l'ordre survit aux
  renvois du producteur ;
- chaque message porte source_row, qui identifie l'événement de façon unique dans le mois
  (un renvoi éventuel est détectable, et dédoublonnable, grâce à lui).

Message JSON (un objet par événement ; valeurs absentes = null) :
    source_row, event_ts_ms (millisecondes UTC), event_type, product_id, category_id,
    category_code, brand, price, user_id, user_session
event_ts_ms remplace l'horodatage texte : pas de format de date à interpréter côté ClickHouse ou Flink.

Usage (depuis le dossier python/) :
    python -m rees46.producer_rees46_events data/processed/clean_events_2019-10_sample2pct.parquet --dry-run
    python -m rees46.producer_rees46_events data/processed/clean_events_2019-10_sample2pct.parquet --create-topic
    python -m rees46.producer_rees46_events <fichier> --speed 3600     # 1 heure d'événements par seconde
Le bilan affiché (lignes, sessions, somme de source_row, période, répartition par type) se compare
directement aux requêtes de clickhouse/sql/rees46_checks.sql.
"""
import argparse
import json
import logging
import os
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd

from rees46 import config
from rees46.load_data import read_parquet

log = logging.getLogger("producer_rees46_events")

SOURCE_COLUMNS = ["source_row", "event_time", "event_type", "product_id", "category_id",
                  "category_code", "brand", "price", "user_id", "user_session"]
REQUIRED_COLUMNS = ["source_row", "event_time", "event_type", "product_id", "category_id", "user_id", "user_session"]
DEFAULT_TOPIC = "rees46-events"
DEFAULT_PARTITIONS = 6          # = nombre de slots du taskmanager Flink local
PROGRESS_EVERY = 100_000


def load_env():
    """Charge python/.env s'il existe (KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC_REES46) ; sans effet sinon."""
    try:
        from dotenv import load_dotenv
    except ImportError:
        return
    load_dotenv(config.PYTHON_DIR / ".env")


def event_ts_ms(df):
    """Horodatage de chaque événement en millisecondes UTC (entiers)."""
    stamps = df["event_time"]
    if stamps.dt.tz is not None:
        stamps = stamps.dt.tz_convert("UTC").dt.tz_localize(None)
    return stamps.to_numpy().astype("datetime64[ms]").astype("int64")


def validate_events(df):
    """Contrôles avant envoi : colonnes présentes, clés non nulles, trié par instant, source_row unique."""
    missing = [name for name in SOURCE_COLUMNS if name not in df.columns]
    if missing:
        raise ValueError(f"colonnes absentes du fichier : {missing}")
    nulls = {name: int(df[name].isna().sum()) for name in REQUIRED_COLUMNS if df[name].isna().any()}
    if nulls:
        raise ValueError(f"valeurs manquantes dans des colonnes obligatoires : {nulls}")
    ts = event_ts_ms(df)
    backward = np.flatnonzero(np.diff(ts) < 0)
    if len(backward):
        raise ValueError(f"fichier non trié par event_time (premier retour en arrière à la ligne {int(backward[0]) + 1})")
    if df["source_row"].duplicated().any():
        raise ValueError("source_row n'est pas unique dans le fichier")
    return ts


def column_values(series):
    """Liste Python d'une colonne ; les valeurs manquantes deviennent None (null en JSON)."""
    return series.astype(object).where(series.notna(), None).tolist()


def build_messages(df, ts):
    """Génère (clé, valeur) en octets pour chaque événement, dans l'ordre du DataFrame."""
    columns = {name: column_values(df[name]) for name in SOURCE_COLUMNS if name != "event_time"}
    for index, stamp in enumerate(ts.tolist()):
        message = {
            "source_row": int(columns["source_row"][index]), "event_ts_ms": stamp,
            "event_type": str(columns["event_type"][index]),
            "product_id": int(columns["product_id"][index]), "category_id": int(columns["category_id"][index]),
            "category_code": columns["category_code"][index], "brand": columns["brand"][index],
            "price": columns["price"][index], "user_id": int(columns["user_id"][index]),
            "user_session": str(columns["user_session"][index]),
        }
        yield message["user_session"].encode("utf-8"), json.dumps(message, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def summary_stats(df, ts):
    """Bilan de ce qui sera envoyé ; les mêmes grandeurs se calculent dans ClickHouse (rees46_checks.sql)."""
    by_type = df["event_type"].astype(str).value_counts().sort_index()
    return {"rows": len(df), "sessions": int(df["user_session"].nunique()), "sum_source_row": int(df["source_row"].sum()),
            "first_event": str(pd.to_datetime(int(ts.min()), unit="ms")), "last_event": str(pd.to_datetime(int(ts.max()), unit="ms")),
            "by_type": {name: int(count) for name, count in by_type.items()}}


def print_stats(stats, title):
    print(f"=== {title} ===")
    print(f"Lignes : {stats['rows']:,}   sessions : {stats['sessions']:,}   somme de source_row : {stats['sum_source_row']:,}")
    print(f"Période (UTC) : {stats['first_event']} -> {stats['last_event']}")
    print("Par type : " + "   ".join(f"{name} {count:,}" for name, count in stats["by_type"].items()))


class Pacer:
    """Fait avancer le temps simulé `speed` fois plus vite que le temps réel ; speed <= 0 : sans attente."""

    def __init__(self, speed, first_ts_ms, clock=time.monotonic, sleep=time.sleep):
        self.speed, self.first_ts_ms, self.clock, self.sleep = speed, first_ts_ms, clock, sleep
        self.start = clock()

    def wait(self, ts_ms):
        if self.speed <= 0:
            return
        ahead = (ts_ms - self.first_ts_ms) / 1000 / self.speed - (self.clock() - self.start)
        if ahead > 0.005:
            self.sleep(ahead)


def send_all(producer, topic, messages, ts, pacer, total):
    """Envoie les messages un à un. Retourne (envoyés, erreurs). `producer` : tout objet avec send() -> futur à add_errback()."""
    errors = []
    sent = 0
    start = time.time()
    for (key, value), stamp in zip(messages, ts.tolist()):
        pacer.wait(stamp)
        producer.send(topic, key=key, value=value).add_errback(errors.append)
        sent += 1
        if sent % PROGRESS_EVERY == 0:
            log.info("%s / %s messages envoyés (%.0f msg/s)", f"{sent:,}", f"{total:,}", sent / max(time.time() - start, 1e-9))
    producer.flush()
    return sent, errors


def build_producer(bootstrap_servers):
    try:
        from kafka import KafkaProducer
    except ImportError as error:
        raise SystemExit("ERREUR : 'kafka-python' n'est pas installé (pip install kafka-python).") from error
    try:
        return KafkaProducer(bootstrap_servers=bootstrap_servers, acks="all", retries=5, linger_ms=20,
                             max_in_flight_requests_per_connection=1)   # 1 requête en vol : l'ordre survit aux renvois
    except Exception as error:
        raise SystemExit(f"ERREUR : connexion impossible au broker '{bootstrap_servers}' ({error}). "
                         "Kafka est-il démarré, et l'adresse correcte (KAFKA_BOOTSTRAP_SERVERS) ?") from error


def create_topic(bootstrap_servers, topic, partitions):
    try:
        from kafka.admin import KafkaAdminClient, NewTopic
        from kafka.errors import TopicAlreadyExistsError
    except ImportError as error:
        raise SystemExit("ERREUR : kafka.admin indisponible ; créer le topic à la main (Kafka UI, port 8040).") from error
    admin = KafkaAdminClient(bootstrap_servers=bootstrap_servers)
    try:
        admin.create_topics([NewTopic(name=topic, num_partitions=partitions, replication_factor=1)])
        log.info("Topic '%s' créé (%d partitions)", topic, partitions)
    except TopicAlreadyExistsError:
        log.info("Le topic '%s' existe déjà", topic)
    finally:
        admin.close()


def topic_message_count(bootstrap_servers, topic):
    """Nombre de messages présents dans le topic ; None si le topic n'existe pas ou si la lecture échoue."""
    try:
        from kafka import KafkaConsumer, TopicPartition
        consumer = KafkaConsumer(bootstrap_servers=bootstrap_servers)
        try:
            partitions = consumer.partitions_for_topic(topic)
            if not partitions:
                return None
            tps = [TopicPartition(topic, p) for p in sorted(partitions)]
            ends, begins = consumer.end_offsets(tps), consumer.beginning_offsets(tps)
            return int(sum(ends[tp] - begins[tp] for tp in tps))
        finally:
            consumer.close()
    except Exception as error:   # contrôle de sécurité : son échec n'empêche pas l'envoi
        log.warning("Impossible de vérifier le contenu du topic : %s", error)
        return None


def main():
    load_env()
    parser = argparse.ArgumentParser(description="Rejoue un clean_events vers Kafka (topic rees46-events).")
    parser.add_argument("events_path", type=Path)
    parser.add_argument("--bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092"))
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC_REES46", DEFAULT_TOPIC))
    parser.add_argument("--partitions", type=int, default=DEFAULT_PARTITIONS, help="partitions à la création du topic")
    parser.add_argument("--create-topic", action="store_true", help="créer le topic s'il n'existe pas")
    parser.add_argument("--speed", type=float, default=0, help="temps simulé / temps réel (0 = le plus vite possible)")
    parser.add_argument("--limit", type=int, default=None, help="n'envoyer que les N premiers événements (essai)")
    parser.add_argument("--dry-run", action="store_true", help="construire et contrôler les messages sans contacter Kafka")
    parser.add_argument("--allow-nonempty", action="store_true", help="envoyer même si le topic contient déjà des messages")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", datefmt="%H:%M:%S")
    logging.getLogger("kafka").setLevel(logging.ERROR)   # kafka-python 3.x journalise chaque connexion et des avertissements sans gravité

    if not args.events_path.is_file():
        log.error("Fichier introuvable : %s", args.events_path)
        sys.exit(1)
    try:
        df = read_parquet(args.events_path, columns=SOURCE_COLUMNS)
        if args.limit:
            df = df.head(args.limit)
        ts = validate_events(df)
    except (OSError, ValueError, KeyError) as error:
        log.error("Fichier inutilisable : %s", error)
        sys.exit(1)
    print_stats(summary_stats(df, ts), f"À envoyer : {args.events_path.name}")

    if args.dry_run:
        for key, value in build_messages(df.head(3), ts[:3]):
            print(f"clé={key.decode()}  message={value.decode()}")
        print("\nDry-run : aucun message envoyé.")
        return

    if args.create_topic:
        create_topic(args.bootstrap_servers, args.topic, args.partitions)
    existing = topic_message_count(args.bootstrap_servers, args.topic)
    if existing and not args.allow_nonempty:
        log.error("Le topic '%s' contient déjà %s messages : un nouvel envoi créerait des doublons. "
                  "Utiliser un autre topic ou --allow-nonempty.", args.topic, f"{existing:,}")
        sys.exit(1)

    producer = build_producer(args.bootstrap_servers)
    start = time.time()
    try:
        sent, errors = send_all(producer, args.topic, build_messages(df, ts), ts, Pacer(args.speed, int(ts[0])), len(df))
    except KeyboardInterrupt:
        producer.close(timeout=5)
        print(f"\nENVOI INTERROMPU : le topic '{args.topic}' contient un envoi PARTIEL. Le supprimer et le recréer avant de relancer "
              "(sinon le producteur refusera de repartir, et ClickHouse aurait des données incomplètes).")
        sys.exit(130)
    producer.close()
    elapsed = time.time() - start
    print(f"\n=== Envoi terminé : {sent:,} messages vers '{args.topic}' ({args.bootstrap_servers}) en {elapsed:.0f} s "
          f"({sent / max(elapsed, 1e-9):,.0f} msg/s) ===")
    if errors:
        log.error("%s messages en erreur (premier : %s)", f"{len(errors):,}", errors[0])
        sys.exit(1)
    print("Aucune erreur d'envoi. Comparer le bilan ci-dessus aux requêtes de rees46_checks.sql une fois l'ingestion ClickHouse terminée.")


if __name__ == "__main__":
    main()
