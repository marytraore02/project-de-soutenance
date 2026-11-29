#!/usr/bin/env bash
# Envoie 4 clics rapides sur le même bouton pour déclencher un RAGE_CLICK
set -e
NOW=$(date -u +"%Y-%m-%dT%H:%M:%SZ")
for i in 1 2 3 4; do
  echo "{\"event_id\":\"e$i\",\"session_id\":\"s1\",\"user_id\":\"u1\",\"timestamp_client\":\"$NOW\",\"timestamp_server\":\"$NOW\",\"platform\":\"web\",\"device_tier\":\"high\",\"network_type\":\"4g\",\"operator\":\"orange\",\"country\":\"FR\",\"event_type\":\"click\",\"page_url\":\"/checkout\",\"element_id\":\"btn-pay\",\"load_time_ms\":120,\"payload_size_kb\":2,\"http_status\":200,\"is_offline_buffered\":false}"
done | docker compose exec -T kafka kafka-console-producer \
      --bootstrap-server kafka:9092 --topic ux-events
echo "✔ 4 clics envoyés — vérifiez dans ~10s :"
echo "  docker compose exec clickhouse clickhouse-client --query \"SELECT * FROM ux_analytics.ux_frictions FORMAT Pretty\""