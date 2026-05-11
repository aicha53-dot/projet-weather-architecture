import os
from io import BytesIO

import boto3
import pandas as pd
from dotenv import load_dotenv


load_dotenv()


MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY")

BRONZE_BUCKET = os.getenv("BRONZE_BUCKET", "bronze")
SILVER_BUCKET = os.getenv("SILVER_BUCKET", "silver")
GOLD_BUCKET = os.getenv("GOLD_BUCKET", "gold")

BRONZE_PREFIX = os.getenv("BRONZE_PREFIX", "weather_raw/")
SILVER_PREFIX = os.getenv("SILVER_PREFIX", "weather_clean/")
GOLD_PREFIX = os.getenv("GOLD_PREFIX", "weather_analytics/")


def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        region_name="us-east-1",
    )


def list_files(s3, bucket, prefix):
    response = s3.list_objects_v2(Bucket=bucket, Prefix=prefix)
    return response.get("Contents", [])


def get_latest_file(s3, bucket, prefix, extension):
    files = [
        obj for obj in list_files(s3, bucket, prefix)
        if obj["Key"].endswith(extension)
    ]

    if not files:
        raise FileNotFoundError(
            f"Aucun fichier {extension} trouvé dans {bucket}/{prefix}"
        )

    latest = max(files, key=lambda obj: obj["LastModified"])
    return latest["Key"]


def read_parquet(s3, bucket, key):
    response = s3.get_object(Bucket=bucket, Key=key)
    content = response["Body"].read()
    return pd.read_parquet(BytesIO(content))


def check_bronze_exists(s3):
    print("Test Bronze : existence des fichiers bruts")

    files = list_files(s3, BRONZE_BUCKET, BRONZE_PREFIX)

    assert len(files) > 0, "Erreur : aucun fichier trouvé dans Bronze."

    weather_folders = [
        "dakhla_weather",
        "essaouira_weather",
        "marrakech_weather",
        "tanger_weather",
    ]

    keys = [obj["Key"] for obj in files]

    for folder in weather_folders:
        assert any(folder in key for key in keys), f"Erreur : dossier manquant {folder}"

    print("Test Bronze OK")


def check_silver_quality(s3):
    print("Test Silver : types et valeurs")

    key = get_latest_file(s3, SILVER_BUCKET, SILVER_PREFIX, ".parquet")
    df = read_parquet(s3, SILVER_BUCKET, key)

    required_columns = [
        "city",
        "temperature",
        "humidity",
        "wind_speed",
        "event_timestamp",
        "ingestion_timestamp",
    ]

    for col in required_columns:
        assert col in df.columns, f"Colonne manquante dans Silver : {col}"

    assert df["city"].notna().all(), "Erreur : city contient des valeurs nulles."
    assert df["temperature"].notna().all(), "Erreur : temperature contient des valeurs nulles."
    assert df["humidity"].between(0, 100).all(), "Erreur : humidity hors intervalle."
    assert (df["wind_speed"] >= 0).all(), "Erreur : wind_speed négatif."

    print("Test Silver OK")


def check_gold_kpi(s3):
    print("Test Gold : KPI météo")

    key = get_latest_file(s3, GOLD_BUCKET, GOLD_PREFIX, ".parquet")
    df = read_parquet(s3, GOLD_BUCKET, key)

    required_columns = [
        "city",
        "weather_score",
        "city_rank",
        "is_best_city",
        "date",
    ]

    for col in required_columns:
        assert col in df.columns, f"Colonne manquante dans Gold : {col}"

    assert df["weather_score"].between(0, 100).all(), "Erreur : score météo hors intervalle."
    assert df["city_rank"].min() == 1, "Erreur : aucun classement numéro 1."
    assert df["is_best_city"].sum() >= 1, "Erreur : aucune meilleure ville identifiée."

    print("Test Gold OK")


def main():
    print("Début des tests qualité")

    s3 = get_s3_client()

    check_bronze_exists(s3)
    check_silver_quality(s3)
    check_gold_kpi(s3)

    print("Tous les tests qualité sont validés avec succès.")


if __name__ == "__main__":
    main()