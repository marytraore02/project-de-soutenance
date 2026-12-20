#!/usr/bin/env bash
# ============================================================================
# replay-rees46.sh — Rejeu complet de l'échantillon REES46
# ============================================================================
# Objectif : rejouer l'échantillon REES46 de bout en bout :
#   1. Crée le topic Kafka "rees46-events" (6 partitions) s'il n'existe pas
#   2. Crée les tables ClickHouse (schéma REES46)
#   3. Envoie les événements d'un fichier Parquet dans le topic Kafka
#      via le producteur Python rees46.producer_rees46_events
#   4. Contrôle l'ingestion dans ClickHouse et lance les vérifications
#
# À lancer avec l'environnement Python actif (venv).
#   flink/scripts/replay-rees46.sh          # première fois, ou après perte des volumes Docker
#   flink/scripts/replay-rees46.sh --reset  # SUPPRIME le topic et la base, puis rejoue tout
#
# Variables d'environnement optionnelles :
#   SAMPLE                 fichier Parquet à rejouer (défaut : échantillon 2 % d'octobre 2019)
#   CLICKHOUSE_USER        utilisateur ClickHouse (défaut : default)
#   CLICKHOUSE_PASSWORD    mot de passe ClickHouse (défaut : vide)
# ============================================================================

# --- Sécurité d'exécution ---------------------------------------------------
# Si le script est lancé avec sh (pas de BASH_VERSION), on le relance avec bash
if [ -z "${BASH_VERSION:-}" ]; then exec bash "$0" "$@"; fi
# -e : arrêt à la première erreur ; -u : erreur si variable non définie ;
# -o pipefail : échec si un élément d'un tube échoue
set -Eeuo pipefail
# En cas d'erreur, affiche le numéro de ligne et la commande fautive sur stderr
trap 'echo -e "\n[ERREUR] Ligne $LINENO : $BASH_COMMAND" >&2' ERR

# --- Chemins ----------------------------------------------------------------
# SCRIPT_DIR = dossier du script (flink/scripts/)
# ROOT_DIR   = racine du projet (deux niveaux au-dessus du script)
SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"   # dossier du script
ROOT_DIR="$(dirname "$(dirname "$SCRIPT_DIR")")"                    # racine du projet

# --- Paramètres par défaut -----------------------------------------------------
# Fichier Parquet à rejouer (échantillon 2 % d'octobre 2019 par défaut)
SAMPLE="${SAMPLE:-data/processed/clean_events_2019-10_sample2pct.parquet}"
KAFKA="kafka"                                      # conteneur broker Kafka
CLICKHOUSE="clickhouse-connect-clickhouse-server"  # conteneur ClickHouse
TOPIC="rees46-events"                              # topic Kafka cible
# Options de connexion à ClickHouse (port natif + utilisateur)
CH_ARGS=(--port 9002 --user "${CLICKHOUSE_USER:-default}")
# Ajoute le mot de passe seulement s'il est défini
[[ -z "${CLICKHOUSE_PASSWORD:-}" ]] || CH_ARGS+=(--password "$CLICKHOUSE_PASSWORD")

# --- Fonctions d'appel ClickHouse ----------------------------------------------
# ch() : exécute une requête clickhouse-client dans le conteneur ClickHouse
# (stdin passe via -i, pratique pour les scripts SQL en multiquery)
ch() { docker exec -i "$CLICKHOUSE" clickhouse-client "${CH_ARGS[@]}" "$@"; }
# Affiche une erreur et quitte le script immédiatement
fail() { echo -e "\n✗ $1" >&2; exit 1; }

# --- Option --reset : tout supprimer avant de rejouer --------------------------
RESET=false
[[ "${1:-}" == "--reset" ]] && RESET=true

# ============================================================================
# VÉRIFICATIONS PRÉALABLES — échouer vite si l'environnement est mauvais
# ============================================================================
command -v python >/dev/null || fail "python introuvable : activer le venv."
# Le fichier Parquet doit exister (relatif à la racine du projet)
[[ -f "$ROOT_DIR/python/$SAMPLE" ]] || fail "Échantillon introuvable : $ROOT_DIR/python/$SAMPLE"
# Les conteneurs Kafka et ClickHouse doivent être démarrés
for c in "$KAFKA" "$CLICKHOUSE"; do
    [[ "$(docker inspect -f '{{.State.Running}}' "$c" 2>/dev/null || true)" == "true" ]] || fail "Conteneur '$c' indisponible."
done

# ============================================================================
# [0/4] --reset : suppression du topic Kafka et de la base rees46 (optionnel)
# ============================================================================
if $RESET; then
    echo "[0/4] --reset : suppression du topic Kafka et de la base rees46"
    # Supprime le topic Kafka (re-créé à l'étape [1/4])
    docker exec "$KAFKA" kafka-topics --bootstrap-server kafka:9092 --delete --topic "$TOPIC" --if-exists
    # Supprime la base ClickHouse et toutes ses tables
    ch -q "DROP DATABASE IF EXISTS rees46"
    # Laisse le temps aux volumes de se vider avant le rejet
    sleep 5
fi

# ============================================================================
# [1/4] Topic Kafka : création s'il n'existe pas (6 partitions)
# ============================================================================
echo "[1/4] Topic Kafka : création s'il n'existe pas (6 partitions)"
docker exec "$KAFKA" kafka-topics --bootstrap-server kafka:9092 --create --if-not-exists \
    --topic "$TOPIC" --partitions 6 --replication-factor 1

# ============================================================================
# [2/4] Schéma ClickHouse : création des tables avant l'envoi
# ============================================================================
echo "[2/4] Schéma ClickHouse : création des tables avant l'envoi"
# --multiquery : exécute plusieurs requêtes d'affilée dans le fichier SQL
ch --multiquery < "$ROOT_DIR/clickhouse/sql/rees46_schema.sql"

# ============================================================================
# [3/4] Envoi des événements dans Kafka (environ 1 minute 30, ne pas interrompre)
# ============================================================================
echo "[3/4] Envoi des événements dans Kafka (environ 1 minute 30, ne pas interrompre)"
# Le producteur Python lit le Parquet et publie chaque événement sur le topic
(cd "$ROOT_DIR/python" && python -m rees46.producer_rees46_events "$SAMPLE")

# ============================================================================
# [4/4] Contrôles : attente de l'ingestion dans ClickHouse, puis vérifications
# ============================================================================
echo "[4/4] Contrôles : attente de l'ingestion dans ClickHouse, puis vérifications"
# Le consommateur ClickHouse écrit les événements avec un léger décalage.
# On attend jusqu'à 60 secondes que la table events atteigne le seuil attendu.
for attempt in $(seq 1 30); do
    [[ "$(ch -q "SELECT count() FROM rees46.events")" -ge 846131 ]] && break
    sleep 2
done
# Lance les requêtes de vérification (répartitions sessions, événements, doublons…)
ch --multiquery < "$ROOT_DIR/clickhouse/sql/rees46_checks.sql" | head -12
echo -e "\nAttendu : 846131 lignes, 184302 sessions, somme source_row 17973785691018, cart 18062, purchase 14989, view 813080, 0 doublon."
