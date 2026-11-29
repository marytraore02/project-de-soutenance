#!/usr/bin/env bash
#
# deploy-job.sh — Build & deploy du job Flink UX Frictions Analyzer
#
# Usage :
#   ./deploy-job.sh              # build + deploy
#   ./deploy-job.sh --build      # build uniquement
#   ./deploy-job.sh --deploy     # deploy uniquement (jar déjà buildé)
#   ./deploy-job.sh --clean      # mvn clean avant build
#   ./deploy-job.sh --cancel     # annule tous les jobs en cours avant deploy
#   ./deploy-job.sh --logs       # suit les logs du JobManager
#   ./deploy-job.sh --status     # liste les jobs en cours
#   ./deploy-job.sh --help

set -euo pipefail

# ─────────────────────────────────────────────────────────────
# Configuration (adaptez si besoin)
# ─────────────────────────────────────────────────────────────
JOBMANAGER_CONTAINER="jobmanager2"
JOBMANAGER_SERVICE="jobmanager"
MAIN_CLASS="org.apache.flink.UxFrictionJob"
JAR_NAME="flink-1.0-SNAPSHOT.jar"
JAR_LOCAL="target/${JAR_NAME}"
JAR_REMOTE="/opt/flink/usrlib/${JAR_NAME}"

# ─────────────────────────────────────────────────────────────
# Couleurs & helpers de log
# ─────────────────────────────────────────────────────────────
GREEN='\033[0;32m'; YELLOW='\033[1;33m'; RED='\033[0;31m'; BLUE='\033[0;34m'; NC='\033[0m'
log()   { echo -e "${BLUE}[$(date +%H:%M:%S)]${NC} $*"; }
ok()    { echo -e "${GREEN}✔${NC} $*"; }
warn()  { echo -e "${YELLOW}⚠${NC} $*"; }
error() { echo -e "${RED}✘${NC} $*" >&2; }

die() { error "$@"; exit 1; }

# ─────────────────────────────────────────────────────────────
# Parse des arguments
# ─────────────────────────────────────────────────────────────
DO_BUILD=true
DO_DEPLOY=true
DO_CLEAN=false
DO_CANCEL=false
DO_LOGS=false
DO_STATUS=false

while [[ $# -gt 0 ]]; do
    case "$1" in
        --build)  DO_DEPLOY=false ;;
        --deploy) DO_BUILD=false ;;
        --clean)  DO_CLEAN=true ;;
        --cancel) DO_CANCEL=true ;;
        --logs)   DO_LOGS=true; DO_BUILD=false; DO_DEPLOY=false ;;
        --status) DO_STATUS=true; DO_BUILD=false; DO_DEPLOY=false ;;
        -h|--help)
            grep '^#' "$0" | sed 's/^#//;s/^ //'
            exit 0
            ;;
        *)
            die "Option inconnue : $1 (essayez --help)"
            ;;
    esac
    shift
done

# ─────────────────────────────────────────────────────────────
# Vérifications préalables
# ─────────────────────────────────────────────────────────────
check_prereqs() {
    command -v mvn     >/dev/null || die "Maven introuvable"
    command -v docker  >/dev/null || die "Docker introuvable"

    if ! docker ps --format '{{.Names}}' | grep -q "^${JOBMANAGER_CONTAINER}$"; then
        die "Conteneur '${JOBMANAGER_CONTAINER}' non démarré. Lancez 'docker compose up -d' d'abord."
    fi
}

# ─────────────────────────────────────────────────────────────
# Actions
# ─────────────────────────────────────────────────────────────
build_jar() {
    log "Build du fat-jar…"
    if [[ "$DO_CLEAN" == true ]]; then
        mvn clean package -DskipTests -q
    else
        mvn package -DskipTests -q
    fi
    [[ -f "$JAR_LOCAL" ]] || die "Jar non trouvé après build : $JAR_LOCAL"
    local size
    size=$(du -h "$JAR_LOCAL" | cut -f1)
    ok "Jar construit : $JAR_LOCAL ($size)"
}

cancel_running_jobs() {
    log "Annulation des jobs en cours…"
    local jobs
    jobs=$(docker exec "$JOBMANAGER_CONTAINER" flink list -r 2>/dev/null \
           | grep -oE '[0-9a-f]{32}' || true)
    if [[ -z "$jobs" ]]; then
        warn "Aucun job en cours"
        return
    fi
    while read -r jid; do
        [[ -z "$jid" ]] && continue
        log "  → cancel $jid"
        docker exec "$JOBMANAGER_CONTAINER" flink cancel "$jid" || warn "Échec cancel $jid"
    done <<< "$jobs"
    ok "Jobs annulés"
}

deploy_jar() {
    [[ -f "$JAR_LOCAL" ]] || die "Jar manquant ($JAR_LOCAL). Lancez d'abord sans --deploy."

    log "Copie du jar vers ${JOBMANAGER_CONTAINER}:${JAR_REMOTE}…"
    docker exec "$JOBMANAGER_CONTAINER" mkdir -p /opt/flink/usrlib
    docker cp "$JAR_LOCAL" "${JOBMANAGER_CONTAINER}:${JAR_REMOTE}"
    ok "Jar copié"

    if [[ "$DO_CANCEL" == true ]]; then
        cancel_running_jobs
    fi

    log "Soumission du job (${MAIN_CLASS})…"
    # -d = detached, on ne bloque pas le terminal sur le client Flink
    docker exec "$JOBMANAGER_CONTAINER" \
        flink run -d -c "$MAIN_CLASS" "$JAR_REMOTE"
    ok "Job soumis"

    log "URL de l'UI : http://localhost:8082"
}

show_status() {
    log "Jobs en cours :"
    docker exec "$JOBMANAGER_CONTAINER" flink list || true
}

follow_logs() {
    log "Suivi des logs JobManager (Ctrl+C pour quitter)…"
    docker compose logs -f "$JOBMANAGER_SERVICE"
}

# ─────────────────────────────────────────────────────────────
# Main
# ─────────────────────────────────────────────────────────────
main() {
    if [[ "$DO_LOGS"   == true ]]; then follow_logs;  exit 0; fi
    if [[ "$DO_STATUS" == true ]]; then show_status;  exit 0; fi

    check_prereqs

    if [[ "$DO_BUILD"  == true ]]; then build_jar;   fi
    if [[ "$DO_DEPLOY" == true ]]; then deploy_jar;  fi

    ok "Terminé."
}

main