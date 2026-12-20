#!/usr/bin/env bash
# ============================================================================
# run-rees46-job.sh — Compile et lance le job REES46 sur le cluster Flink local
# ============================================================================
# Objectif : exécuter le job de détection de motifs REES46
# (classe principale : com.demo.flink.rees46.Rees46PatternJob), qui lit les
# événements du topic Kafka "rees46-events", applique la CEP Flink et écrit
# les correspondances trouvées dans la table ClickHouse "rees46.pattern_matches".
#
# Différence essentielle avec deploy-job.sh : ce script N'ANNULE AUCUN job en
# cours, ne redémarre rien et ne touche pas à UxFrictionJob. Il est donc sans
# risque pour les autres jobs qui tournent sur le cluster.
#
# Le job lit tout le topic rees46-events puis SE TERMINE (source bornée) :
# le script attend la fin de l'exécution avant d'afficher les résultats.
#
# Usage : flink/scripts/run-rees46-job.sh [options du job, ex. --parallelism 2 --min-repeat 2]
# Variables d'environnement optionnelles :
#   CLICKHOUSE_USER     (défaut : default)
#   CLICKHOUSE_PASSWORD (défaut : vide)
# ============================================================================

# --- Sécurité d'exécution ---------------------------------------------------
# Si le script est lancé avec sh (pas de BASH_VERSION), on le relance avec bash
if [ -z "${BASH_VERSION:-}" ]; then exec bash "$0" "$@"; fi
# -E : les traps héritent des fonctions ; -e : arrêt à la première erreur ;
# -u : erreur si variable non définie ; -o pipefail : échec si un élément du tube échoue
set -Eeuo pipefail
# En cas d'erreur, affiche le numéro de ligne et la commande fautive sur stderr
trap 'echo -e "\n[ERREUR] Ligne $LINENO : $BASH_COMMAND" >&2' ERR

# --- Chemins ----------------------------------------------------------------
# SCRIPT_DIR = dossier du script ; FLINK_DIR = dossier parent (flink/)
SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
FLINK_DIR="$(dirname "$SCRIPT_DIR")"

# --- Noms des conteneurs Docker (définis dans le docker-compose local) ------
JOBMANAGER="jobmanager"                       # maître Flink : reçoit le job
TASKMANAGER="taskmanager"                    # exécutant Flink : traite les données
KAFKA="kafka"                                 # broker : héberge le topic rees46-events
CLICKHOUSE="clickhouse-connect-clickhouse-server" # base où sont écrites les correspondances

# --- Paramètres de connexion ClickHouse --------------------------------------
CH_PORT=9002                                 # port nat du serveur ClickHouse
CH_USER="${CLICKHOUSE_USER:-default}"        # utilisateur ClickHouse (surchargable)
CH_ARGS=(--port "$CH_PORT" --user "$CH_USER") # arguments communs à clickhouse-client
# Ajoute le mot de passe seulement s'il est défini (sinon connexion sans mdp)
[[ -z "${CLICKHOUSE_PASSWORD:-}" ]] || CH_ARGS+=(--password "$CLICKHOUSE_PASSWORD")

# --- Artefact à déployer ------------------------------------------------------
JAR="$FLINK_DIR/target/flink-1.0-SNAPSHOT.jar" # JAR produit par Maven (étape 2)
MAIN_CLASS="com.demo.flink.rees46.Rees46PatternJob" # point d'entrée du job
# Identifiant unique de cette exécution (horodatage UTC) : sert à isoler les
# lignes écrites par CE run dans ClickHouse (colonne run_id) et permet la
# comparaison avec le moteur Python.
RUN_ID="rees46-$(date -u +%Y%m%d%H%M%S)"

# --- Petites fonctions d'affichage --------------------------------------------
fail() { echo -e "\n✗ $1" >&2; exit 1; } # message d'erreur + arrêt immédiat
ok()   { echo "  ✓ $1"; }                 # coche de validation

# ============================================================================
# [1/5] VÉRIFICATIONS PRÉALABLES — échouer vite si l'environnement est mauvais
# ============================================================================
echo "[1/5] Vérifications"
# Outils requis sur la machine hôte
command -v docker >/dev/null || fail "Docker introuvable."
command -v mvn >/dev/null || fail "Maven introuvable."

# Les 4 conteneurs doivent être démarrés (docker inspect renvoie "true")
for c in "$JOBMANAGER" "$TASKMANAGER" "$KAFKA" "$CLICKHOUSE"; do
    [[ "$(docker inspect -f '{{.State.Running}}' "$c" 2>/dev/null || true)" == "true" ]] || fail "Conteneur '$c' indisponible."
    ok "$c"
done

# La table de sortie doit exister (créée par clickhouse/sql/rees46_schema.sql)
docker exec "$CLICKHOUSE" clickhouse-client "${CH_ARGS[@]}" -q "EXISTS TABLE rees46.pattern_matches" | grep -qx 1 \
    || fail "Table rees46.pattern_matches absente : exécuter clickhouse/sql/rees46_schema.sql."
ok "table rees46.pattern_matches"

# Nombre d'événements déjà chargés : simple rappel, le topic doit avoir été
# rejoué en entier (via replay-rees46.sh) AVANT de lancer ce job
EVENTS=$(docker exec "$CLICKHOUSE" clickhouse-client "${CH_ARGS[@]}" -q "SELECT count() FROM rees46.events")
ok "rees46.events contient $EVENTS événements (le topic doit avoir été rejoué en entier avant ce job)"

# Le JobManager doit pouvoir résoudre kafka et clickhouse par leur nom DNS
# (tous les conteneurs doivent être sur le même réseau Docker)
docker exec "$JOBMANAGER" getent hosts kafka >/dev/null || fail "Le conteneur $JOBMANAGER ne résout pas 'kafka' (réseau Docker différent ?)."
docker exec "$JOBMANAGER" getent hosts "$CLICKHOUSE" >/dev/null || fail "Le conteneur $JOBMANAGER ne résout pas '$CLICKHOUSE' (réseau Docker différent ?)."
ok "résolution réseau depuis Flink (kafka, ClickHouse)"

# Le connecteur Kafka doit être présent dans le classpath de Flink,
# sinon le job ne pourra pas lire le topic
docker exec "$JOBMANAGER" bash -c 'ls /opt/flink/lib | grep -qi kafka' \
    || fail "Aucun connecteur Kafka dans /opt/flink/lib du JobManager (le job lit Kafka)."
ok "connecteur Kafka présent dans /opt/flink/lib"

# ============================================================================
# [2/5] COMPILATION — Maven construit le JAR (tests unitaires ignorés)
# ============================================================================
echo "[2/5] Compilation"
mvn -f "$FLINK_DIR/pom.xml" clean package -DskipTests -q
[[ -f "$JAR" ]] || fail "JAR introuvable : $JAR"
ok "$(basename "$JAR")"

# ============================================================================
# [3/5] COPIE DU JAR DANS LE CONTENEUR JOBMANAGER
# ============================================================================
echo "[3/5] Copie du JAR sur le JobManager"
# /opt/flink/usrlib : emplacement classique pour les JARs applicatifs
docker exec "$JOBMANAGER" mkdir -p /opt/flink/usrlib
# Copie via un tube tar (docker cp marcherait aussi) :
# on crée une archive du JAR sur la machine hôte, qu'on extrait directement
# dans le conteneur — évite de dépendre du chemin exact côté hôte
tar -cf - -C "$(dirname "$JAR")" "$(basename "$JAR")" | docker exec -i "$JOBMANAGER" tar -xf - -C /opt/flink/usrlib
ok "/opt/flink/usrlib/$(basename "$JAR")"

# ============================================================================
# [4/5] LANCEMENT DU JOB — bloquant jusqu'à la fin (source bornée)
# ============================================================================
echo "[4/5] Lancement (run_id = $RUN_ID) — le job se termine tout seul ; suivi : http://localhost:8082"
# On transmet les identifiants ClickHouse au conteneur, puis on lance le job
# avec `flink run` : le --run-id isole les résultats de CETTE exécution ;
# "$@" transmet toutes les options passées au script au job lui-même
# (ex. --parallelism 2 --min-repeat 2).
docker exec -e "CLICKHOUSE_USER=$CH_USER" -e "CLICKHOUSE_PASSWORD=${CLICKHOUSE_PASSWORD:-}" "$JOBMANAGER" \
    flink run -c "$MAIN_CLASS" "/opt/flink/usrlib/$(basename "$JAR")" --run-id "$RUN_ID" "$@"

# ============================================================================
# [5/5] RÉSULTATS — résumé des motifs détectés pour CE run_id
# ============================================================================
echo "[5/5] Résultat dans ClickHouse (run_id = $RUN_ID)"
# Statistiques par motif : nombre total de lignes et nombre de lignes
# avec au moins 2, 3 ou 4 événements dans la session (event_count)
docker exec "$CLICKHOUSE" clickhouse-client "${CH_ARGS[@]}" -q \
    "SELECT pattern_id, count() AS lignes, countIf(event_count >= 2) AS ge2, countIf(event_count >= 3) AS ge3, countIf(event_count >= 4) AS ge4 FROM rees46.pattern_matches WHERE run_id = '$RUN_ID' GROUP BY pattern_id ORDER BY pattern_id FORMAT PrettyCompact"
echo ""
echo "Comparaison exacte avec le moteur Python (depuis python/) :"
echo "  python -m rees46.compare_with_clickhouse data/processed/pattern_matches_clean_events_2019-10_sample2pct.parquet --run-id $RUN_ID"
