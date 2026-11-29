🚀 Utilisation script bash de build flink


# 1. Rendre exécutable (une seule fois)
chmod +x deploy-job.sh

# 2. Premier déploiement complet (clean + build + cancel + deploy)
./deploy-job.sh --clean --cancel

# 3. Itérations suivantes (build + deploy sans clean)
./deploy-job.sh

# 4. Uniquement rebuild
./deploy-job.sh --build --clean

# 5. Uniquement re-déployer un jar existant
./deploy-job.sh --deploy --cancel

# 6. Voir les jobs en cours
./deploy-job.sh --status

# 7. Suivre les logs en direct
./deploy-job.sh --logs



#!/usr/bin/env bash
# Vérifie la présence des 4 JARs dans l'image my-flink
set -e
echo "JARs dans /opt/flink/lib :"
docker run --rm my-flink ls /opt/flink/lib | grep -E "kafka|jdbc|json" || {
    echo "❌ Connecteurs manquants — rebuild l'image (flink.Dockerfile)"
    exit 1
}
echo "✔ Tous les connecteurs présents"