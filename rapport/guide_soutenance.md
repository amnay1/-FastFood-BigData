# Guide de Soutenance (10 minutes) — FastFood.ma Big Data Pipeline

## 1. Plan chronologique de la présentation (10 min)

| Temps | Séquence | Support / Action |
|---|---|---|
| **0:00 – 1:30** | **Contexte & Architecture** | Présenter FastFood.ma (4 villes), le besoin temps réel (réaffectation des livreurs) et le schéma Kafka KRaft → Spark 3.5.3 → MinIO (Bronze/Silver/Gold Delta Lake). |
| **1:30 – 3:00** | **Parties 1 & 2 (Cluster & SparkCore RDD)** | Montrer Spark Master UI (`http://localhost:8080`, 2 Workers actifs), expliquer Driver/Executors, `reduceByKey` / `aggregateByKey` et le DAG (shuffle + tolérance aux pannes par lineage). |
| **3:00 – 4:30** | **Partie 3 (Spark SQL & Optimisation)** | Montrer `explain(True)` (`BroadcastHashJoin` sur `restaurants`), comparer le benchmark UDF Python vs `when/otherwise` (Catalyst + Tungsten) et le stockage Parquet partitionné. |
| **4:30 – 6:00** | **Partie 4 (GraphFrames)** | Expliquer le graphe Clients → Restaurants, montrer le Top 10 PageRank vs Top 5 volume, les composantes connexes, les motifs `find()` (recommandation) et `aggregateMessages` (Pregel). |
| **6:00 – 8:30** | **Démonstration en direct (Parties 5 & 6)** | Lancer `producer.py --mode kafka --rate 20`, montrer le pipeline Medallion en action, les micro-batches, les fenêtres Tumbling/Sliding/Session, et la table Delta Gold (`DESCRIBE HISTORY`). |
| **8:30 – 10:00** | **Résilience & Questions** | Montrer la reprise sur checkpoint (`offsets/`), expliquer les garanties `exactly-once` et répondre aux questions du jury. |

---

## 2. Commandes prêtes pour la démonstration en direct

### A. Vérification rapide du cluster et des services
```powershell
docker compose ps
docker exec fastfood-jupyter bash /workspace/scripts/capture_proofs.sh
```

### B. Lancement du flux Kafka temps réel (Terminal 1)
```powershell
docker exec -it fastfood-jupyter python3 /workspace/producer.py --mode kafka --rate 20
```

### C. Exécution du pipeline de production / test de reprise (Terminal 2)
```powershell
docker exec fastfood-jupyter python3 /workspace/scripts/run_part6_recovery_test.py
```

### D. Inspection MinIO et Kafka Consumer Groups
```powershell
docker exec fastfood-jupyter mc ls --recursive local/lake/gold/kpi_city_10min/
docker exec fastfood-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --all-groups --describe
```

---

## 3. Questions probables du professeur et réponses synthétiques

1. **Pourquoi `reduceByKey` est-il préférable à `groupByKey` en SparkCore ?**
   `reduceByKey` effectue une pré-agrégation locale côté *Map* (type Combiner) avant le *shuffle*, réduisant fortement le volume réseau et le risque d'OOM sur les Executors.
2. **Pourquoi `when/otherwise` est-il beaucoup plus rapide qu'une UDF Python ?**
   Une UDF Python force la sérialisation ligne par ligne JVM ↔ Python. Les expressions natives Spark SQL restent dans la JVM et bénéficient de l'optimiseur **Catalyst** et du moteur **Tungsten** (*Whole-Stage Codegen*).
3. **Pourquoi utiliser GraphFrames plutôt que GraphX ?**
   GraphX est limité à Scala/Java et à l'API RDD. GraphFrames repose sur les DataFrames (compatible **PySpark**), profite de Catalyst et offre la recherche de motifs déclaratifs (`find`).
4. **Que devient un événement arrivant avec 15 minutes de retard lorsque le watermark est à 10 minutes ?**
   Le watermark vaut `max(event_time) - 10 min`. L'événement à `-15 min` est antérieur au watermark : Spark l'ignore dans les agrégations fenêtrées et le rejette (`numRowsDroppedByWatermark`), libérant la mémoire d'état des anciennes fenêtres.
5. **Quelle est la limite de `dropDuplicates(["order_id", "status"])` avec watermark sous Spark 3.5 ?**
   Sans la colonne de temps événement dans la clé de dédoublonnage, `dropDuplicates` classique ne peut pas purger l'état par le watermark (risque de croissance mémoire infinie). Spark 3.5 introduit `dropDuplicatesWithinWatermark(["order_id", "status"])`, qui borne la rétention d'état à la durée du watermark.
6. **Pourquoi `kafka-consumer-groups.sh --describe` ne reflète-t-il pas les offsets de Spark Structured Streaming ?**
   Par défaut, Spark Structured Streaming ne commit pas ses offsets dans le topic interne Kafka `__consumer_offsets` : il persiste ses plages d'offsets directement dans son propre **checkpoint** (`checkpoints/.../offsets/`), de façon atomique avec l'état et le sink transactionnel (Delta Lake) pour garantir l'*exactly-once*.
7. **Comment évitez-vous de compter plusieurs fois la même commande lors de ses changements de statut (`CREATED`, `PICKED_UP`, `DELIVERED`) ?**
   Les événements étant dédoublonnés par `(order_id, status)`, chaque commande apparaît au plus une fois par statut. Les KPI distinguent explicitement `orders_created` (`status == 'CREATED'`), `orders_delivered` (`status == 'DELIVERED'`) et `orders_cancelled` (`status == 'CANCELLED'`), et le CA n'agrège que `DELIVERED`.
