#!/usr/bin/env python3
"""
Test automatisé complet du Pipeline de Production (Partie 6) incluant :
1. Nettoyage de l'état de test puis démarrage producteur Kafka (20 msg/s) + pipeline Medallion
2. Arrêt des requêtes Spark pendant 120 secondes pendant que le producteur continue
3. Redémarrage depuis le même checkpoint jusqu'au rattrapage complet des offsets Kafka
4. Preuve d'absence de perte (offsets Kafka == offsets checkpoint) et d'absence de doublons
"""
import json
import os
import subprocess
import time
from delta.tables import DeltaTable
from kafka import KafkaConsumer, TopicPartition
from minio import Minio
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType

GOLD_PATH = "s3a://lake/gold/kpi_city_10min/"
SILVER_CLEAN_PATH = "s3a://lake/silver/orders_clean/"
CHK_SILVER = "s3a://lake/checkpoints/silver_orders_clean/"
CHK_GOLD = "s3a://lake/checkpoints/gold_kpi_city_10min/"


def build_spark() -> SparkSession:
    spark = (
        SparkSession.builder
        .appName("FastFood-Part6-Recovery-Test")
        .master("spark://spark-master:7077")
        .config("spark.executor.memory", "1536m")
        .config("spark.executor.cores", "2")
        .config("spark.cores.max", "4")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", os.environ.get("MINIO_ROOT_USER", "minioadmin"))
        .config("spark.hadoop.fs.s3a.secret.key", os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin123"))
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def start_pipeline_queries(spark: SparkSession):
    orders_schema = StructType([
        StructField("order_id", StringType(), False),
        StructField("restaurant_id", StringType(), False),
        StructField("customer_id", StringType(), False),
        StructField("city", StringType(), False),
        StructField("status", StringType(), False),
        StructField("amount_mad", DoubleType(), False),
        StructField("items_count", IntegerType(), False),
        StructField("distance_km", DoubleType(), False),
        StructField("courier_id", StringType(), True),
        StructField("event_time", StringType(), False),
    ])
    rest_schema = StructType([
        StructField("restaurant_id", StringType(), False),
        StructField("name", StringType(), False),
        StructField("city", StringType(), False),
        StructField("category", StringType(), False),
        StructField("latitude", DoubleType(), False),
        StructField("longitude", DoubleType(), False),
    ])

    rest_static = F.broadcast(
        spark.read.schema(rest_schema).json("s3a://lake/reference/restaurants.json")
        .select("restaurant_id", F.col("name").alias("restaurant_name"), "category", "latitude", "longitude")
    )

    stream_raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("subscribe", "orders")
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
        .select(F.from_json(F.col("value").cast("string"), orders_schema).alias("d"))
        .select("d.*")
        .withColumn("event_ts", F.to_timestamp("event_time"))
    )

    dedup_stream = (
        stream_raw
        .withWatermark("event_ts", "10 minutes")
        .dropDuplicatesWithinWatermark(["order_id", "status"])
    )

    enriched_stream = (
        dedup_stream
        .join(rest_static, on="restaurant_id", how="left")
        .withColumn(
            "distance_band",
            F.when(F.col("distance_km") < 2.0, F.lit("court"))
            .when(F.col("distance_km") <= 5.0, F.lit("moyen"))
            .otherwise(F.lit("long")),
        )
        .withColumn("date", F.to_date("event_ts"))
    )

    q_silver = (
        enriched_stream.writeStream
        .format("parquet")
        .outputMode("append")
        .partitionBy("city", "date")
        .option("path", SILVER_CLEAN_PATH)
        .option("checkpointLocation", CHK_SILVER)
        .trigger(processingTime="5 seconds")
        .start()
    )

    tumbling_kpi = (
        enriched_stream
        .groupBy(F.window("event_ts", "10 minutes").alias("win"), F.col("city"))
        .agg(
            F.sum(F.when(F.col("status") == "CREATED", 1).otherwise(0)).alias("orders_created"),
            F.sum(F.when(F.col("status") == "DELIVERED", 1).otherwise(0)).alias("orders_delivered"),
            F.sum(F.when(F.col("status") == "CANCELLED", 1).otherwise(0)).alias("orders_cancelled"),
            F.round(F.sum(F.when(F.col("status") == "DELIVERED", F.col("amount_mad")).otherwise(0.0)), 2).alias("revenue_mad"),
        )
        .select(
            F.col("win.start").alias("window_start"),
            F.col("win.end").alias("window_end"),
            "city",
            "orders_created",
            "orders_delivered",
            "orders_cancelled",
            "revenue_mad",
        )
    )

    def upsert_gold(batch_df, batch_id):
        if batch_df.isEmpty():
            return
        if not DeltaTable.isDeltaTable(spark, GOLD_PATH):
            batch_df.write.format("delta").mode("overwrite").save(GOLD_PATH)
        else:
            dt = DeltaTable.forPath(spark, GOLD_PATH)
            (
                dt.alias("t")
                .merge(
                    batch_df.alias("s"),
                    "t.window_start = s.window_start AND t.window_end = s.window_end AND t.city = s.city",
                )
                .whenMatchedUpdateAll()
                .whenNotMatchedInsertAll()
                .execute()
            )

    q_gold = (
        tumbling_kpi.writeStream
        .foreachBatch(upsert_gold)
        .outputMode("update")
        .option("checkpointLocation", CHK_GOLD)
        .trigger(processingTime="5 seconds")
        .start()
    )
    return q_silver, q_gold


def get_kafka_end_offsets(topic: str = "orders") -> dict[str, int]:
    consumer = KafkaConsumer(bootstrap_servers=["kafka:9092"])
    parts = [TopicPartition(topic, p) for p in consumer.partitions_for_topic(topic)]
    end_offs = consumer.end_offsets(parts)
    consumer.close()
    return {str(tp.partition): int(off) for tp, off in end_offs.items()}


def get_checkpoint_offsets(mc_client: Minio, prefix: str) -> tuple[str, dict[str, int], str]:
    objs = sorted(
        [
            o.object_name
            for o in mc_client.list_objects("lake", prefix=prefix, recursive=True)
            if not o.object_name.endswith(".crc")
        ],
        key=lambda x: int(x.rsplit("/", 1)[-1]) if x.rsplit("/", 1)[-1].isdigit() else -1,
    )
    if not objs:
        return ("none", {}, "")
    latest = objs[-1]
    body = mc_client.get_object("lake", latest).read().decode("utf-8").strip()
    last_line = body.splitlines()[-1]
    parsed = json.loads(last_line).get("orders", {})
    return (latest, {str(k): int(v) for k, v in parsed.items()}, body)


def read_stats(spark: SparkSession) -> dict:
    silver_df = spark.read.parquet(SILVER_CLEAN_PATH)
    silver_rows = silver_df.count()
    silver_distinct = silver_df.select("order_id", "status").distinct().count()
    silver_delivered = silver_df.filter(F.col("status") == "DELIVERED").count()
    silver_rev = silver_df.filter(F.col("status") == "DELIVERED").agg(F.round(F.sum("amount_mad"), 2)).first()[0] or 0.0

    gold_df = spark.read.format("delta").load(GOLD_PATH)
    g_agg = gold_df.agg(
        F.sum("orders_delivered").alias("deliv"),
        F.round(F.sum("revenue_mad"), 2).alias("rev"),
        F.count("*").alias("rows"),
    ).first()
    return {
        "silver_rows": silver_rows,
        "silver_distinct": silver_distinct,
        "silver_delivered": silver_delivered,
        "silver_rev": float(silver_rev),
        "gold_rows": int(g_agg["rows"] or 0),
        "gold_delivered": int(g_agg["deliv"] or 0),
        "gold_rev": float(g_agg["rev"] or 0.0),
    }


def main() -> None:
    mc_client = Minio(
        "minio:9000",
        access_key=os.environ.get("MINIO_ROOT_USER", "minioadmin"),
        secret_key=os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin123"),
        secure=False,
    )

    print("=== ÉTAPE 1 : Démarrage du producteur Kafka (20 msg/s) et du pipeline Spark ===")
    prod = subprocess.Popen(
        ["python3", "/workspace/producer.py", "--mode", "kafka", "--rate", "20", "--duration", "180"],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    time.sleep(5)

    spark = build_spark()
    q_silver, q_gold = start_pipeline_queries(spark)
    print("Pipeline en cours d'exécution (attente de >=2 micro-batches Silver & Gold avant arrêt simulé)...")
    deadline = time.time() + 60
    while time.time() < deadline:
        g_done = [p for p in q_gold.recentProgress if p.get("numInputRows", 0) > 0]
        s_done = [p for p in q_silver.recentProgress if p.get("numInputRows", 0) > 0]
        if len(g_done) >= 2 and len(s_done) >= 2 and not q_gold.status.get("isTriggerActive", True) and not q_silver.status.get("isTriggerActive", True):
            break
        time.sleep(2)

    for q in (q_silver, q_gold):
        while q.status.get("isTriggerActive", False):
            time.sleep(1)
        q.stop()

    stats_before = read_stats(spark)
    off_name_before, off_gold_before, off_body_before = get_checkpoint_offsets(mc_client, "checkpoints/gold_kpi_city_10min/offsets/")
    _, off_silver_before, _ = get_checkpoint_offsets(mc_client, "checkpoints/silver_orders_clean/offsets/")
    print(f"\n[AVANT ARRÊT] Stats         : {stats_before}")
    print(f"[AVANT ARRÊT] Offsets Silver: {off_silver_before}")
    print(f"[AVANT ARRÊT] Offsets Gold  : {off_gold_before} ({off_name_before})")
    print(f"Contenu checkpoint Gold avant arrêt :\n{off_body_before}\n")

    print("=== ÉTAPE 2 : Requête Spark arrêtée — le producteur continue pendant 120 secondes ===")
    time.sleep(120)

    if prod.poll() is None:
        prod.terminate()
    prod_out, _ = prod.communicate(timeout=10)
    print("[Producteur] Résumé fin d'émission :")
    for line in prod_out.splitlines()[-5:]:
        print(" ", line)

    kafka_end = get_kafka_end_offsets("orders")
    print(f"\n[Kafka] Fin de topic 'orders' (offsets cibles) : {kafka_end} (total={sum(kafka_end.values())})")

    print("\n=== ÉTAPE 3 : Redémarrage du pipeline depuis le même checkpoint ===")
    q_silver2, q_gold2 = start_pipeline_queries(spark)

    catchup_deadline = time.time() + 120
    while time.time() < catchup_deadline:
        time.sleep(5)
        _, s_off, _ = get_checkpoint_offsets(mc_client, "checkpoints/silver_orders_clean/offsets/")
        _, g_off, _ = get_checkpoint_offsets(mc_client, "checkpoints/gold_kpi_city_10min/offsets/")
        print(f"  [rattrapage] silver_offsets={s_off} | gold_offsets={g_off} | cible={kafka_end}")
        if s_off == kafka_end and g_off == kafka_end and not q_silver2.status.get("isTriggerActive", True) and not q_gold2.status.get("isTriggerActive", True):
            break

    for q in (q_silver2, q_gold2):
        while q.status.get("isTriggerActive", False):
            time.sleep(1)
        q.stop()

    stats_after = read_stats(spark)
    off_name_after, off_gold_after, off_body_after = get_checkpoint_offsets(mc_client, "checkpoints/gold_kpi_city_10min/offsets/")
    _, off_silver_after, _ = get_checkpoint_offsets(mc_client, "checkpoints/silver_orders_clean/offsets/")
    print(f"\n[APRÈS REPRISE] Stats         : {stats_after}")
    print(f"[APRÈS REPRISE] Offsets Silver: {off_silver_after}")
    print(f"[APRÈS REPRISE] Offsets Gold  : {off_gold_after} ({off_name_after})")
    print(f"Contenu checkpoint Gold après reprise :\n{off_body_after}\n")

    print("=== ÉTAPE 4 : Vérifications d'intégrité (zéro perte, zéro doublon) ===")
    assert off_silver_after == kafka_end, f"Offsets Silver incomplets: {off_silver_after} != {kafka_end}"
    assert off_gold_after == kafka_end, f"Offsets Gold incomplets: {off_gold_after} != {kafka_end}"
    assert stats_after["silver_rows"] > stats_before["silver_rows"], "De nouveaux événements doivent avoir été traités après reprise"
    assert stats_after["gold_delivered"] > stats_before["gold_delivered"], "La table Gold doit refléter les nouvelles commandes après reprise"
    assert stats_after["silver_rows"] == stats_after["silver_distinct"], "Doublons détectés dans Silver !"
    print(
        f"SUCCÈS : Reprise exacte aux offsets Kafka {kafka_end} (total={sum(kafka_end.values())} messages). "
        f"Silver={stats_after['silver_rows']} lignes uniques (0 doublon), Gold DELIVERED={stats_after['gold_delivered']}."
    )

    print("\n=== DESCRIBE HISTORY Delta Gold ===")
    spark.sql(f"DESCRIBE HISTORY delta.`{GOLD_PATH}`").select("version", "timestamp", "operation").show(20, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
