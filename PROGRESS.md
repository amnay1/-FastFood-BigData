# Journal d'avancement du projet FastFood.ma (Spark + Kafka + MinIO + Delta Lake)

## Statut global
- Phase : Infrastructure et notebooks générés ; démarrage de Docker Desktop en cours pour build et exécution réelle
- Dernière mise à jour : 2026-12-16

## Tâches terminées
- [x] Analyse complète du cahier des charges (`Projet_EcosystemeBigData2.pdf`)
- [x] Création de `.gitignore`, `.env.example`, `requirements.txt`, `spark-defaults.conf`
- [x] Création de `Dockerfile.spark` (Python 3.11 + Java 17 + Spark 3.5.3 + JARs Kafka, Delta Lake 3.2.0, GraphFrames 0.8.3, Hadoop AWS 3.3.4 + `mc`)
- [x] Création de `docker-compose.yml` (Kafka KRaft, `kafka-init`, MinIO, `minio-init`, Spark Master + 2 Workers, JupyterLab)
- [x] Création de `scripts/generate_restaurants.py`, `producer.py`, `scripts/upload_to_minio.py`, `scripts/init_kafka.sh`, `scripts/init_minio.sh`
- [x] Création des 6 notebooks (`01_cluster.ipynb` à `06_pipeline_production.ipynb`)
- [x] Création de `scripts/run_part6_recovery_test.py`, `scripts/capture_proofs.sh`, `scripts/demo.ps1`
- [x] Création de `README.md`, `screenshots/README_SCREENSHOTS.md`, `rapport/guide_soutenance.md`

## Tâches en cours / à réaliser
- [ ] Démarrage de Docker Desktop (`docker desktop start`)
- [ ] `docker compose up -d --build` et vérification de santé de tous les services
- [ ] Génération `data/restaurants.json`, `data/orders_history.jsonl` (50 000 événements) et upload MinIO
- [ ] Exécution et validation réelle des 6 notebooks (Parties 1 à 6) + captures de preuves
- [ ] Test réel d'arrêt/reprise (2 min) Partie 6 (`run_part6_recovery_test.py`)
- [ ] Rédaction finale du rapport académique (`rapport/rapport_projet.md`) avec uniquement les chiffres réels observés
- [ ] Initialisation du dépôt Git local

## Tests réussis
- (En attente du démarrage de Docker Desktop)

## Erreurs / Blocages rencontrés
- Docker Desktop était arrêté ; démarrage lancé via `docker desktop start`.
