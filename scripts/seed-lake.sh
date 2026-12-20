#!/bin/bash
# Depose l'historique et le referentiel dans la couche Bronze de MinIO.
#
#   python producer/gen_merchants.py
#   python producer/producer.py --mode file --n 50000 \
#       --out data/transactions_history.jsonl --verite data/scenarios_injectes.json
#   ./scripts/seed-lake.sh
set -euo pipefail

RACINE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RESEAU="${RESEAU:-sahlpay}"
UTILISATEUR="${MINIO_ROOT_USER:-minioadmin}"
MOTDEPASSE="${MINIO_ROOT_PASSWORD:-minioadmin}"

for fichier in data/merchants.json data/transactions_history.jsonl; do
  if [ ! -f "${RACINE}/${fichier}" ]; then
    echo "Fichier manquant : ${fichier} (voir l'entete de ce script)" >&2
    exit 1
  fi
done

docker run --rm --network "${RESEAU}" -v "${RACINE}/data:/data:ro" \
  --entrypoint sh minio/mc -c "
    mc alias set local http://minio:9000 ${UTILISATEUR} ${MOTDEPASSE} &&
    mc cp /data/transactions_history.jsonl local/lake/bronze/history/ &&
    mc cp /data/merchants.json local/lake/bronze/history/ &&
    echo '--- contenu du bucket lake ---' &&
    mc ls --recursive local/lake/
  "
