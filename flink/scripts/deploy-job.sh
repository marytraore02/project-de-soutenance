#!/usr/bin/env bash
set -e

JAR="target/flink-1.0-SNAPSHOT.jar"
JAR_NAME="$(basename "$JAR")"
CONTAINER="jobmanager"       # ← corrigé (votre conteneur s'appelle "jobmanager")
MAIN_CLASS="org.apache.flink.UxFrictionJob"


echo "▶ Build…"
mvn clean package -DskipTests -q

echo "▶ Debut suppression du dosier du jar…"
docker exec "$CONTAINER" rm -rf /opt/flink/usrlib
echo "▶Fin suppression du dosier du jar…"

echo "▶Debut creation dossier du jar…"
docker exec "$CONTAINER" mkdir -p /opt/flink/usrlib
echo "▶Fin creation dossier du jar…"

echo "▶ Debut Copie du jar…"
docker cp "$JAR" "$CONTAINER:/opt/flink/usrlib/$JAR_NAME"   # chemin complet explicite
echo "▶Fin Copie du jar…"

echo "▶ Annulation des jobs en cours…"
docker exec "$CONTAINER" flink list -r 2>/dev/null | grep -oE '[0-9a-f]{32}' | while read jid; do
    docker exec "$CONTAINER" flink cancel "$jid" || true
done

echo "▶ Soumission…"
docker exec "$CONTAINER" flink run -d -c "$MAIN_CLASS" "/opt/flink/usrlib/$JAR_NAME"

echo "✔ Terminé — http://localhost:8082"