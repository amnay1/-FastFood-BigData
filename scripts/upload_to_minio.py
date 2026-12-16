#!/usr/bin/env python3
"""
Prépare data/restaurants.json et data/orders_history.jsonl (50 000 événements)
et les transfère dans MinIO (lake/reference/ et lake/bronze/history/).
"""
import os
from pathlib import Path
import sys

ROOT_DIR = Path("/workspace") if Path("/workspace").exists() else Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from minio import Minio
from scripts.generate_restaurants import generate_restaurants
from producer import run_file_mode


def main() -> None:
    root = Path("/workspace") if Path("/workspace").exists() else Path(__file__).resolve().parent.parent
    rest_path = root / "data" / "restaurants.json"
    hist_path = root / "data" / "orders_history.jsonl"

    if not rest_path.exists():
        generate_restaurants(str(rest_path), seed=42)
        print(f"[upload] Généré {rest_path}")
    else:
        print(f"[upload] Référentiel existant trouvé : {rest_path}")

    if not hist_path.exists():
        run_file_mode(50000, str(hist_path), str(rest_path), seed=42)
    else:
        print(f"[upload] Historique existant trouvé : {hist_path}")

    endpoint = os.environ.get("MINIO_ENDPOINT", "http://minio:9000").replace("http://", "").replace("https://", "")
    user = os.environ.get("MINIO_ROOT_USER", "minioadmin")
    password = os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin123")
    bucket = os.environ.get("MINIO_BUCKET", "lake")

    client = Minio(endpoint, access_key=user, secret_key=password, secure=False)
    if not client.bucket_exists(bucket):
        client.make_bucket(bucket)

    client.fput_object(bucket, "reference/restaurants.json", str(rest_path))
    print(f"[upload] Transféré -> s3a://{bucket}/reference/restaurants.json")

    client.fput_object(bucket, "bronze/history/orders_history.jsonl", str(hist_path))
    print(f"[upload] Transféré -> s3a://{bucket}/bronze/history/orders_history.jsonl")


if __name__ == "__main__":
    main()
