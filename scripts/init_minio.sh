#!/bin/sh
set -e

echo "[minio-init] Configuration de l'alias MinIO 'local'..."
mc alias set local http://minio:9000 "${MINIO_ROOT_USER}" "${MINIO_ROOT_PASSWORD}"

echo "[minio-init] Création du bucket '${MINIO_BUCKET}'..."
mc mb --ignore-existing "local/${MINIO_BUCKET}"

echo "[minio-init] Vérification des buckets:"
mc ls local/
