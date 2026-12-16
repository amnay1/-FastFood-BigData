#!/bin/bash
set -e

echo "[kafka-init] Attente du broker Kafka..."
/opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list >/dev/null 2>&1

echo "[kafka-init] Création du topic 'orders' avec 3 partitions..."
/opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 \
  --create \
  --if-not-exists \
  --topic orders \
  --partitions 3 \
  --replication-factor 1

echo "[kafka-init] Description du topic 'orders':"
/opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic orders
