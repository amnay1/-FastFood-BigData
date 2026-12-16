# Pipeline temps réel avec Spark et Kafka : analyse des commandes FastFood.ma

Projet académique de 5ème année ingénieur **EMSI** — Module **Écosystème Big Data 2** (Année Universitaire 2026-2027).

## 1. Présentation du projet

**FastFood.ma** est une plateforme marocaine fictive de livraison de repas opérant à **Casablanca**, **Rabat**, **Marrakech** et **Tanger**. Ce projet implémente un pipeline Big Data complet (Batch, SQL, Graphes et Temps Réel selon une architecture **Medallion Bronze / Silver / Gold**) permettant de suivre en continu le volume de commandes, le chiffre d'affaires, le taux d'annulation, l'activité des livreurs et les recommandations de restaurants.

> **Note concernant le générateur de données** : Les fichiers originaux `producer.py` et `restaurants.json` du professeur n'étant pas présents dans le workspace initial, `producer.py` et `scripts/generate_restaurants.py` ont été implémentés comme **solution de remplacement** strictement conforme au cahier des charges (`Projet_EcosystemeBigData2.pdf`) : 200 restaurants, transitions cohérentes (`CREATED`, `PICKED_UP`, `DELIVERED`, `CANCELLED`), ~5 % d'événements en retard jusqu'à 15 minutes et ~2 % de doublons.

## 2. Architecture

```text
producer.py (--mode kafka --rate 20)
       │
       ▼
Apache Kafka (KRaft, topic: orders, 3 partitions)
       │
       ▼
Apache Spark 3.5.3 (Master + 2 Workers standalone, Driver Jupyter)
       ├──► Bronze : MinIO s3a://lake/bronze/orders_raw/ (JSON bruts)
       ├──► Silver : MinIO s3a://lake/silver/orders_clean/ (Parquet dédoublonné & enrichi)
       └──► Gold   : MinIO s3a://lake/gold/kpi_city_10min/ (Delta Lake 3.2.0, MERGE ACID)
```

## 3. Technologies et versions vérifiées

| Composant | Version | Rôle |
|---|---|---|
| **Apache Spark** | 3.5.3 (Hadoop 3.3.4, Scala 2.12) | Calcul distribué (Core RDD, SQL, GraphFrames, Streaming) |
| **Python / PySpark** | Python 3.11 / PySpark 3.5.3 | Langage principal dans Driver, Workers et Jupyter |
| **Java** | OpenJDK 17 | Runtime JVM Spark & Kafka |
| **Apache Kafka** | 3.7.1 (mode KRaft) | Bus de messages distribué (sans ZooKeeper) |
| **Delta Lake** | 3.2.0 (`io.delta:delta-spark_2.12:3.2.0`) | Couche Gold ACID (`MERGE`, `DESCRIBE HISTORY`) |
| **GraphFrames** | `0.8.3-spark3.5-s_2.12` | Analyse de graphes (degrés, PageRank, motifs, Pregel) |
| **MinIO** | S3 compatible + client `mc` | Data Lake objet (`bucket lake`) |
| **Hadoop AWS** | `hadoop-aws:3.3.4` + `aws-java-sdk-bundle:1.12.262` | Connecteur `s3a://` vers MinIO |

## 4. Prérequis matériels et logiciels

- Windows 11 avec **Docker Desktop** (backend **WSL2**)
- Recommandé : 16 Go de RAM (le cluster est optimisé pour consommer ~6 à 8 Go au total)

## 5. Installation et lancement

1. Copier `.env.example` vers `.env` si vous souhaitez personnaliser les variables (des valeurs par défaut fonctionnelles sont déjà configurées dans `docker-compose.yml`).
2. Construire et démarrer l'ensemble des conteneurs :
   ```powershell
   docker compose up -d --build
   ```
3. Vérifier que les services sont sains (`healthy`) et que les conteneurs d'initialisation (`kafka-init`, `minio-init`) se sont terminés avec le code `0` :
   ```powershell
   docker compose ps
   ```
4. Interfaces Web disponibles :
   - **Spark Master UI** : http://localhost:8080 (2 Workers actifs)
   - **Spark Worker 1 / 2 UI** : http://localhost:8081 et http://localhost:8082
   - **Spark Driver UI** (pendant l'exécution d'un notebook) : http://localhost:4040
   - **MinIO Console** : http://localhost:9001 (`minioadmin` / `minioadmin123`)
   - **JupyterLab** : http://localhost:8888/?token=fastfood2026

## 6. Préparation des données et exécution des 6 parties

### Génération des données (200 restaurants + 50 000 événements) et upload MinIO
```powershell
docker exec fastfood-jupyter python3 /workspace/scripts/upload_to_minio.py
```
Ou manuellement :
```powershell
docker exec fastfood-jupyter python3 /workspace/producer.py --mode file --n 50000
```

### Exécution des notebooks (dans JupyterLab ou via `nbconvert`)
1. **Partie 1** — [01_cluster.ipynb](notebooks/01_cluster.ipynb) : validation Spark Master + 2 Workers, MinIO S3A et topic Kafka.
2. **Partie 2** — [02_spark_rdd.ipynb](notebooks/02_spark_rdd.ipynb) : RDD (`sc.textFile`, `reduceByKey`, `aggregateByKey`, `takeOrdered`, `toDebugString`).
3. **Partie 3** — [03_spark_sql.ipynb](notebooks/03_spark_sql.ipynb) : schémas `StructType`, SQL, jointure `restaurants`, UDF vs `when/otherwise`, Parquet Silver, `explain(True)`.
4. **Partie 4** — [04_graphframes.ipynb](notebooks/04_graphframes.ipynb) : graphe Clients-Restaurants, `inDegrees`/`outDegrees`, `pageRank`, `connectedComponents`, motifs `find()`, recommandation, `aggregateMessages`.
5. **Partie 5** — [05_streaming.ipynb](notebooks/05_streaming.ipynb) : Kafka → Structured Streaming (`append`, `complete`, Bronze JSON, watermark 10 min et événements à 15 min de retard).
6. **Partie 6** — [06_pipeline_production.ipynb](notebooks/06_pipeline_production.ipynb) : pipeline Medallion complet, `dropDuplicatesWithinWatermark`, fenêtres Tumbling/Sliding/Session, Delta Lake `MERGE`, `DESCRIBE HISTORY`, reprise après arrêt.

## 7. Démonstration et tests automatisés

Un script PowerShell facilite le pilotage sous Windows :
```powershell
.\scripts\demo.ps1 -Action up
.\scripts\demo.ps1 -Action init-data
.\scripts\demo.ps1 -Action test-all
.\scripts\demo.ps1 -Action proofs
```

Test de résilience (arrêt 2 minutes pendant que le producteur tourne, puis reprise sans perte ni doublon) :
```powershell
docker exec fastfood-jupyter python3 /workspace/scripts/run_part6_recovery_test.py
```

## 8. Résolution des problèmes fréquents

- **Docker Desktop non démarré** : vérifier que Docker Desktop (WSL2) est actif avant `docker compose up`.
- **Conflits de mémoire sous WSL2** : si WSL2 limite la RAM, créer `%USERPROFILE%\.wslconfig` avec `memory=10GB`.
- **`Initial job has not accepted any resources`** : vérifier sur http://localhost:8080 que `spark-worker-1` et `spark-worker-2` sont `ALIVE` et qu'aucun autre notebook n'a gardé une `SparkSession` ouverte occupant les 4 cœurs. Penser à exécuter `spark.stop()` à la fin de chaque notebook.
- **Échec S3A (`UnknownHostException: minio`)** : exécuter les scripts PySpark à l'intérieur du conteneur `fastfood-jupyter` sur le réseau Docker `fastfood-net`.
