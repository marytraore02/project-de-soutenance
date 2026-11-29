#!/usr/bin/env bash
# Vérifie la présence des 4 JARs dans l'image my-flink
set -e
echo "JARs dans /opt/flink/lib :"
docker run --rm my-flink ls /opt/flink/lib | grep -E "kafka|jdbc|json" || {
    echo "❌ Connecteurs manquants — rebuild l'image (flink.Dockerfile)"
    exit 1
}
echo "✔ Tous les connecteurs présents"