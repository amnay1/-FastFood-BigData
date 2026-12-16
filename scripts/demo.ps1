# Script de lancement et de démonstration FastFood.ma (Windows PowerShell)
param(
    [ValidateSet("up", "init-data", "test-all", "producer", "proofs", "down")]
    [string]$Action = "up"
)

$ErrorActionPreference = "Stop"

switch ($Action) {
    "up" {
        Write-Host "[demo] Construction et démarrage du cluster Big Data..." -ForegroundColor Cyan
        docker compose up -d --build
        Write-Host "`nInterfaces disponibles :" -ForegroundColor Green
        Write-Host "  - Spark Master UI : http://localhost:8080"
        Write-Host "  - Spark Worker 1  : http://localhost:8081"
        Write-Host "  - Spark Worker 2  : http://localhost:8082"
        Write-Host "  - MinIO Console   : http://localhost:9001 (minioadmin / minioadmin123)"
        Write-Host "  - JupyterLab      : http://localhost:8888/?token=fastfood2026"
    }
    "init-data" {
        Write-Host "[demo] Génération des données (200 restaurants + 50 000 événements) et upload MinIO..." -ForegroundColor Cyan
        docker exec fastfood-jupyter python3 /workspace/scripts/upload_to_minio.py
    }
    "producer" {
        Write-Host "[demo] Lancement du producteur Kafka temps réel (20 msg/s)..." -ForegroundColor Cyan
        docker exec -it fastfood-jupyter python3 /workspace/producer.py --mode kafka --rate 20
    }
    "test-all" {
        Write-Host "[demo] Exécution des notebooks 01 à 05 puis du test de reprise Partie 6..." -ForegroundColor Cyan
        foreach ($nb in @("01_cluster.ipynb", "02_spark_rdd.ipynb", "03_spark_sql.ipynb", "04_graphframes.ipynb", "05_streaming.ipynb")) {
            Write-Host " -> Exécution de notebooks/$nb" -ForegroundColor Yellow
            docker exec fastfood-jupyter jupyter nbconvert --to notebook --execute --inplace "/workspace/notebooks/$nb"
        }
        Write-Host " -> Exécution de notebooks/06_pipeline_production.ipynb" -ForegroundColor Yellow
        docker exec fastfood-jupyter jupyter nbconvert --to notebook --execute --inplace /workspace/notebooks/06_pipeline_production.ipynb
    }
    "proofs" {
        Write-Host "[demo] Collecte des preuves MinIO & Kafka..." -ForegroundColor Cyan
        docker exec fastfood-jupyter bash /workspace/scripts/capture_proofs.sh
        docker exec fastfood-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --list
    }
    "down" {
        Write-Host "[demo] Arrêt des conteneurs (volumes conservés)..." -ForegroundColor Yellow
        docker compose down
    }
}
