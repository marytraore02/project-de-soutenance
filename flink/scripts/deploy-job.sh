#!/usr/bin/env bash
set -euo pipefail

JAR="target/flink-1.0-SNAPSHOT.jar"
JAR_NAME="$(basename "$JAR")"
JOBMANAGER="jobmanager"
TASKMANAGER="taskmanager"
MAIN_CLASS="org.apache.flink.UxFrictionJob"
PACKAGES_DIR="packages"

# Copie un fichier dans un conteneur via tar (contourne le bug docker cp)
copy_file() {
    local container="$1" src="$2" dst_dir="$3"
    docker exec "$container" mkdir -p "$dst_dir"
    tar -cf - -C "$(dirname "$src")" "$(basename "$src")" \
        | docker exec -i "$container" tar -xf - -C "$dst_dir"
}

# Copie tous les *.jar de packages/ vers /opt/flink/lib/ du conteneur
copy_packages_to() {
    local container="$1"
    if [[ ! -d "$PACKAGES_DIR" ]]; then
        echo "  ⚠ $PACKAGES_DIR introuvable, ignoré"
        return
    fi
    local jars
    jars=$(find "$PACKAGES_DIR" -type f -name "*.jar" \
        -not -name "*-sources.jar" \
        -not -name "*-javadoc.jar" \
        -not -name "*-tests.jar" \
        -not -path "*/.git/*")
    if [[ -z "$jars" ]]; then
        echo "  (aucun JAR dans $PACKAGES_DIR)"
        return
    fi
    while IFS= read -r jar; do
        copy_file "$container" "$jar" /opt/flink/lib
        echo "  ✓ $container ← $jar"
    done <<< "$jars"
}

echo "▶ Build…"
mvn clean package -DskipTests -q

echo "▶ Copie du JAR principal → $JOBMANAGER:/opt/flink/usrlib/"
copy_file "$JOBMANAGER" "$JAR" /opt/flink/usrlib
echo "  ✓ $JAR_NAME"

echo "▶ Copie des packages → /opt/flink/lib/ (jobmanager + taskmanager)"
copy_packages_to "$JOBMANAGER"
copy_packages_to "$TASKMANAGER"

echo "▶ Annulation des jobs en cours…"
docker exec "$JOBMANAGER" flink list -r 2>/dev/null \
    | grep -oE '[0-9a-f]{32}' \
    | while read jid; do
        docker exec "$JOBMANAGER" flink cancel "$jid" || true
    done || true

echo "▶ Soumission…"
docker exec "$JOBMANAGER" flink run -d -c "$MAIN_CLASS" "/opt/flink/usrlib/$JAR_NAME"

echo "✔ Terminé — http://localhost:8082"