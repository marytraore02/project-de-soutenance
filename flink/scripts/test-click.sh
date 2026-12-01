#!/usr/bin/env bash
# Envoie des clics rapides sur le même bouton pour déclencher un RAGE_CLICK
set -euo pipefail

KAFKA_CONTAINER="${KAFKA_CONTAINER:-kafka}"
CLICKHOUSE_CONTAINER="${CLICKHOUSE_CONTAINER:-clickhouse-connect-clickhouse-server}"
CH_PORT="${CH_PORT:-9002}"
TOPIC="${TOPIC:-ux-events}"
WAIT_SECONDS="${WAIT_SECONDS:-15}"

NOW=$(date -u +"%Y-%m-%dT%H:%M:%SZ")

# ── Vérifie que les conteneurs tournent ───────────────────────────────────────
for ctr in "$KAFKA_CONTAINER" "$CLICKHOUSE_CONTAINER"; do
  if ! docker ps --format '{{.Names}}' | grep -qx "$ctr"; then
    echo "✘ Conteneur '$ctr' introuvable ou arrêté." >&2
    echo "  Lance-le d'abord (docker compose up -d) puis relance ce script." >&2
    exit 1
  fi
done

docker exec "$KAFKA_CONTAINER" kafka-topics --bootstrap-server kafka:9092 \
  --create --if-not-exists --topic "$TOPIC" --partitions 1 --replication-factor 1

echo "→ Envoi de 4 clics rapides sur le bouton de paiement (/checkout)..."

for i in 1 2 3 4; do
  printf '{"event_id":"e%s","session_id":"s1","user_id":"u1","timestamp_client":"%s","timestamp_server":"%s","platform":"web","device_tier":"high","network_type":"4g","operator":"orange","country":"FR","event_type":"click","page_url":"/checkout","element_id":"btn-pay","load_time_ms":120,"payload_size_kb":2,"http_status":200,"is_offline_buffered":false}\n' \
    "$i" "$NOW" "$NOW"
done | docker exec -i "$KAFKA_CONTAINER" kafka-console-producer \
      --bootstrap-server kafka:9092 --topic "$TOPIC"

echo "✔ 4 clics envoyés avec succès sur le topic '$TOPIC'."

echo "→ Attente de $WAIT_SECONDS secondes avant vérification dans ClickHouse..."
sleep "$WAIT_SECONDS"

echo "→ Requête ClickHouse (port $CH_PORT) :"
docker exec "$CLICKHOUSE_CONTAINER" clickhouse-client --port "$CH_PORT" --query "SELECT * FROM ux_analytics.ux_frictions FORMAT Pretty"