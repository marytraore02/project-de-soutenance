#!/usr/bin/env python3
"""Rejoue events.jsonl(.gz) vers Kafka (clé = session_id pour conserver l'ordre par session dans une partition).

NE DÉMARRE AUCUN SERVICE : il faut que Kafka tourne déjà. Par défaut le topic est `ux-events`
(différent de `ux-events` pour ne pas mélanger ce schéma avec celui d'un pipeline existant).

Exemples :
  python scripts/replay_to_kafka.py --input data/raw/events.jsonl --dry-run --limit 3
  python scripts/replay_to_kafka.py --input data/raw/events.jsonl --bootstrap localhost:9092 --topic ux-events
  python scripts/replay_to_kafka.py --input data/raw/events.jsonl --speed 60      # rejeu 60x plus rapide que le temps réel
Dépendance (hors dry-run) : pip install kafka-python
"""
import argparse
import gzip
import json
import sys
import time
from datetime import datetime, timezone


def opener(path):
    return gzip.open(path, "rt", encoding="utf-8") if path.endswith(".gz") else open(path, encoding="utf-8")


def to_ms(iso):
    return int(datetime.strptime(iso[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc).timestamp() * 1000) + int(iso[20:23])


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--input", required=True)
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--topic", default="ux-events")
    ap.add_argument("--speed", type=float, default=0.0, help="0 = le plus vite possible ; N>0 = N fois le temps réel (d'après collector_timestamp)")
    ap.add_argument("--limit", type=int, default=0, help="nombre maximal de messages (0 = tous)")
    ap.add_argument("--dry-run", action="store_true", help="affiche les messages au lieu de les envoyer")
    a = ap.parse_args()

    producer = None
    if not a.dry_run:
        try:
            from kafka import KafkaProducer
        except ImportError:
            sys.exit("kafka-python absent : pip install kafka-python (ou utilisez --dry-run)")
        producer = KafkaProducer(bootstrap_servers=a.bootstrap, linger_ms=50, acks="all")

    sent, prev_ts, t0, ts0 = 0, None, time.time(), None
    with opener(a.input) as fh:
        for line in fh:
            rec = json.loads(line)
            key = rec["session_id"].encode()
            if a.speed > 0:
                ts = to_ms(rec["collector_timestamp"])
                ts0 = ts if ts0 is None else ts0
                delay = (ts - ts0) / 1000.0 / a.speed - (time.time() - t0)
                if delay > 0:
                    time.sleep(delay)
            if a.dry_run:
                print(f"key={rec['session_id']} value={line.strip()[:200]}...")
            else:
                producer.send(a.topic, key=key, value=line.strip().encode("utf-8"))
            sent += 1
            if a.limit and sent >= a.limit:
                break
    if producer:
        producer.flush()
    print(f"{sent} message(s) {'affichés' if a.dry_run else 'envoyés'} vers {a.topic}", file=sys.stderr)


if __name__ == "__main__":
    main()
