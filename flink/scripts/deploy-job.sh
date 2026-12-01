#!/usr/bin/env bash

# Relancer avec Bash si le script est appelé avec sh
if [ -z "${BASH_VERSION:-}" ]; then
    exec bash "$0" "$@"
fi

set -Eeuo pipefail

trap 'echo -e "\n[ERREUR] Ligne $LINENO : $BASH_COMMAND" >&2' ERR

# ============================================================
# CONFIGURATION
# ============================================================

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
FLINK_DIR="$(dirname "$SCRIPT_DIR")"
ROOT_DIR="$(dirname "$FLINK_DIR")"

cd "$ROOT_DIR"

JOBMANAGER="jobmanager"
TASKMANAGER="taskmanager"
KAFKA="kafka"
CLICKHOUSE="clickhouse-connect-clickhouse-server"

JAR="$FLINK_DIR/target/flink-1.0-SNAPSHOT.jar"
MAIN_CLASS="org.apache.flink.UxFrictionJob"

PACKAGES="$FLINK_DIR/packages"
SQL_DIR="$ROOT_DIR/clickhouse/sql"

CH_PORT=9002
CH_USER="${CLICKHOUSE_USER:-default}"

KAFKA_BOOTSTRAP="kafka:9092"
KAFKA_TOPIC="${KAFKA_TOPIC_UX:-ux-events}"
KAFKA_PARTITIONS="${KAFKA_PARTITIONS:-2}"
KAFKA_REPLICATION="${KAFKA_REPLICATION:-1}"

# ============================================================
# FONCTIONS
# ============================================================

step() {
    echo -e "\n[$1] $2"
}

ok() {
    echo "  ✓ $1"
}

info() {
    echo "  → $1"
}

warn() {
    echo "  ⚠ $1"
}

fail() {
    echo -e "\n✗ $1" >&2
    exit 1
}

copy_file() {
    local container="$1" src="$2" dest="$3"

    docker exec "$container" mkdir -p "$dest"

    tar -cf - -C "$(dirname "$src")" "$(basename "$src")" \
        | docker exec -i "$container" tar -xf - -C "$dest"
}

check_container() {
    local container="$1"

    [[ "$(docker inspect -f '{{.State.Running}}' "$container" 2>/dev/null || true)" == "true" ]] \
        || fail "Conteneur '$container' indisponible."

    ok "$container"
}

kafka_topics() {
    # Le binaire n'est pas au même endroit selon l'image Kafka
    docker exec "$KAFKA" bash -c '
        for bin in kafka-topics.sh kafka-topics \
                   /opt/kafka/bin/kafka-topics.sh \
                   /opt/bitnami/kafka/bin/kafka-topics.sh \
                   /usr/bin/kafka-topics; do
            if command -v "$bin" >/dev/null 2>&1; then
                exec "$bin" "$@"
            fi
        done
        echo "kafka-topics introuvable dans le conteneur" >&2
        exit 127
    ' _ "$@"
}

# ============================================================
# 1. VERIFICATIONS
# ============================================================

step "1/7" "Vérification de l'environnement"

command -v docker >/dev/null || fail "Docker introuvable."
command -v mvn >/dev/null || fail "Maven introuvable."

for container in "$JOBMANAGER" "$TASKMANAGER" "$KAFKA" "$CLICKHOUSE"; do
    check_container "$container"
done

for file in ux_events_schemas.sql ux_friction_schemas.sql table_tampon.sql; do
    [[ -f "$SQL_DIR/$file" ]] || fail "Fichier SQL manquant : $file"
done

ok "Fichiers SQL disponibles."

# Connexion ClickHouse
CH_ARGS=(--host 127.0.0.1 --port "$CH_PORT" --user "$CH_USER")

[[ -z "${CLICKHOUSE_PASSWORD:-}" ]] || \
    CH_ARGS+=(--password "$CLICKHOUSE_PASSWORD")

info "Connexion à ClickHouse sur le port $CH_PORT..."

for attempt in {1..30}; do
    if docker exec "$CLICKHOUSE" clickhouse-client "${CH_ARGS[@]}" \
        --query "SELECT 1" >/dev/null 2>&1; then
        break
    fi

    [[ "$attempt" -lt 30 ]] || fail "ClickHouse ne répond pas."
    sleep 2
done

ok "ClickHouse accessible."

# Vérification DNS Kafka
docker exec "$CLICKHOUSE" getent hosts kafka >/dev/null \
    || fail "Kafka inaccessible depuis ClickHouse."

ok "Communication ClickHouse / Kafka vérifiée."

# ============================================================
# 2. COMPILATION FLINK
# ============================================================

step "2/7" "Compilation du projet Flink"

info "Exécution de Maven..."

mvn -f "$FLINK_DIR/pom.xml" clean package -DskipTests -q

[[ -f "$JAR" ]] || fail "JAR principal introuvable."

ok "Compilation terminée : $(basename "$JAR")"

# ============================================================
# 3. INITIALISATION CLICKHOUSE
# ============================================================

step "3/7" "Initialisation de ClickHouse"

for file in \
    ux_events_schemas.sql \
    ux_friction_schemas.sql \
    table_tampon.sql
do
    info "Exécution de $file..."

    docker exec -i "$CLICKHOUSE" \
        clickhouse-client "${CH_ARGS[@]}" --multiquery \
        < "$SQL_DIR/$file"

    ok "$file"
done

ok "Base ux_analytics et objets SQL initialisés."

info "Attente de la disponibilité du broker Kafka..."

for attempt in {1..30}; do
    if kafka_topics --bootstrap-server "$KAFKA_BOOTSTRAP" --list >/dev/null 2>&1; then
        break
    fi

    [[ "$attempt" -lt 30 ]] || fail "Le broker Kafka ne répond pas."
    sleep 2
done

ok "Broker Kafka accessible."

info "Création du topic '$KAFKA_TOPIC' (si absent)..."

kafka_topics --bootstrap-server "$KAFKA_BOOTSTRAP" \
    --create --if-not-exists \
    --topic "$KAFKA_TOPIC" \
    --partitions "$KAFKA_PARTITIONS" \
    --replication-factor "$KAFKA_REPLICATION" >/dev/null

kafka_topics --bootstrap-server "$KAFKA_BOOTSTRAP" \
    --describe --topic "$KAFKA_TOPIC" >/dev/null \
    || fail "Le topic '$KAFKA_TOPIC' est introuvable après création."

ok "Topic '$KAFKA_TOPIC' prêt (${KAFKA_PARTITIONS} partitions)."

# ============================================================
# 4. COPIE DES DEPENDANCES
# ============================================================

step "4/7" "Déploiement des fichiers Flink"

info "Copie du JAR principal..."

copy_file "$JOBMANAGER" "$JAR" /opt/flink/usrlib

ok "JAR principal copié vers JobManager."

# Recherche des dépendances
JARS=()

if [[ -d "$PACKAGES" ]]; then
    mapfile -d '' -t JARS < <(
        find "$PACKAGES" -type f -name "*.jar" \
            ! -name "*-sources.jar" \
            ! -name "*-javadoc.jar" \
            ! -name "*-tests.jar" \
            -print0
    )
fi

if [[ ${#JARS[@]} -eq 0 ]]; then
    warn "Aucune dépendance supplémentaire trouvée."
else
    for jar in "${JARS[@]}"; do
        info "Installation de $(basename "$jar")..."

        copy_file "$JOBMANAGER" "$jar" /opt/flink/lib
        copy_file "$TASKMANAGER" "$jar" /opt/flink/lib
    done

    ok "${#JARS[@]} dépendance(s) installée(s) sur les deux conteneurs."
fi

# ============================================================
# 5. ARRET DES ANCIENS JOBS
# ============================================================

step "5/7" "Préparation du cluster Flink"

JOBS=$(
    docker exec "$JOBMANAGER" flink list -r 2>/dev/null \
        | grep -oE '[0-9a-f]{32}' || true
)

if [[ -n "$JOBS" ]]; then
    while IFS= read -r jid; do
        [[ -z "$jid" ]] && continue

        info "Annulation du job $jid..."

        docker exec "$JOBMANAGER" flink cancel "$jid"
    done <<< "$JOBS"

    ok "Anciens jobs annulés."
else
    ok "Aucun job en cours."
fi

# ============================================================
# 6. REDEMARRAGE DU CLUSTER SI NECESSAIRE
# ============================================================

step "6/7" "Chargement des dépendances"

if [[ ${#JARS[@]} -gt 0 ]]; then

    info "Redémarrage du TaskManager..."
    docker restart "$TASKMANAGER" >/dev/null
    ok "TaskManager redémarré."

    info "Redémarrage du JobManager..."
    docker restart "$JOBMANAGER" >/dev/null
    ok "JobManager redémarré."

    info "Attente de la disponibilité du cluster..."

    for attempt in {1..30}; do
        if docker exec "$JOBMANAGER" flink list >/dev/null 2>&1; then
            break
        fi

        [[ "$attempt" -lt 30 ]] || fail "JobManager indisponible."
        sleep 2
    done

    ok "Cluster Flink opérationnel."

else
    info "Aucun nouveau JAR à charger, redémarrage non nécessaire."
fi

# ============================================================
# 7. SOUMISSION DU JOB
# ============================================================

step "7/7" "Soumission du job Flink"

info "Classe principale : $MAIN_CLASS"

docker exec "$JOBMANAGER" \
    flink run -d \
    -c "$MAIN_CLASS" \
    "/opt/flink/usrlib/$(basename "$JAR")"

# ============================================================
# FIN
# ============================================================

echo ""
echo "========================================"
echo "       DEPLOIEMENT TERMINE"
echo "========================================"

echo ""
echo "  Base       : ux_analytics"
echo "  Traitement : Flink"
echo "  Streaming  : Kafka"
echo ""
echo "  Flink UI   : http://localhost:8082"
echo "  Kafka UI   : http://localhost:8040"
echo "  Grafana    : http://localhost:3000"
echo ""
