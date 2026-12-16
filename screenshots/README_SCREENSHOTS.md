# Guide des captures d'écran obligatoires (Section 4.1 du PDF)

Ce dossier centralise les preuves CLI capturées automatiquement (`proofs_*.txt`) et les instructions pour les captures d'écran d'interface graphique (Spark UI, MinIO Console) à intégrer dans le rapport PDF.

## Liste des 8 captures exigées par le cahier des charges

1. **Spark Master UI montrant les 2 Workers actifs**
   - URL : http://localhost:8080
   - Vérifier la section *Workers (2)* affichant `spark-worker-1` et `spark-worker-2` à l'état `ALIVE` (2 cœurs et 2.0 GiB chacun).
   - Preuve JSON associée générée dans `screenshots/01_spark_master.txt`.

2. **DAG et stages dans Spark UI (Parties 2 et 3)**
   - Pendant ou juste après l'exécution des notebooks `02_spark_rdd.ipynb` et `03_spark_sql.ipynb` (avant `spark.stop()`), ouvrir http://localhost:4040 → onglets **Jobs** et **Stages** → cliquer sur **DAG Visualization** (montrant les frontières de shuffle `reduceByKey` / `Exchange` et `BroadcastHashJoin`).

3. **Sortie de `explain(True)` (Partie 3)**
   - Visible directement dans la cellule 8 de `notebooks/03_spark_sql.ipynb` et sauvegardée dans `screenshots/03_explain_true.txt`.

4. **Sink console avec plusieurs micro-batches (Partie 5)**
   - Visible dans la sortie de `notebooks/05_streaming.ipynb` (`Batch: 0`, `Batch: 1`, `Batch: 2`...) et sauvegardée dans `screenshots/05_streaming_batches.txt`.

5. **Résultat de `mc ls --recursive local/lake/`**
   - Commande :
     ```powershell
     docker exec fastfood-jupyter bash /workspace/scripts/capture_proofs.sh
     ```
   - Montre les couches `bronze/`, `silver/`, `gold/` et `checkpoints/`. Sortie sauvegardée dans `screenshots/06_minio_tree.txt`.

6. **Top 10 PageRank et nombre de composantes connexes (Partie 4)**
   - Visible dans `notebooks/04_graphframes.ipynb` et sauvegardé dans `screenshots/04_graphframes_summary.txt`.

7. **Résultat de `DESCRIBE HISTORY` sur la table Delta Gold**
   - Visible dans `notebooks/06_pipeline_production.ipynb` et sauvegardé dans `screenshots/06_delta_history.txt`.

8. **Résultat de `kafka-consumer-groups.sh --describe` (Partie 6)**
   - Commande :
     ```powershell
     docker exec fastfood-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --all-groups --describe
     ```
   - Sortie sauvegardée dans `screenshots/06_kafka_consumer_groups.txt`.
