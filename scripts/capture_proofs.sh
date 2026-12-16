#!/bin/bash
set -e

echo "=== 1. Spark Master JSON API (Workers actifs) ==="
curl -s http://spark-master:8080/json/ | python3 -c "
import sys, json
d = json.load(sys.stdin)
print('Master status:', d.get('status'), '| Active workers:', len([w for w in d.get('workers', []) if w.get('state') == 'ALIVE']))
for w in d.get('workers', []):
    print(' -', w['id'], w['host'], w['cores'], 'cores', w['memory'], 'MB', w['state'])
"

echo ""
echo "=== 2. MinIO Client : mc ls --recursive local/lake/ ==="
mc alias set local http://minio:9000 "${MINIO_ROOT_USER:-minioadmin}" "${MINIO_ROOT_PASSWORD:-minioadmin123}" >/dev/null
mc ls --recursive local/lake/ | head -n 60
