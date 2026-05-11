import os
from io import BytesIO
from datetime import datetime

import boto3
import pandas as pd
from dotenv import load_dotenv


load_dotenv()


MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY")

SILVER_BUCKET = os.getenv("SILVER_BUCKET", "silver")
GOLD_BUCKET = os.getenv("GOLD_BUCKET", "gold")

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


def ensure_bucket_exists(s3, bucket_name):
    buckets = s3.list_buckets()
    existing_buckets = [bucket["Name"] for bucket in buckets["Buckets"]]

    if bucket_name not in existing_buckets:
        s3.create_bucket(Bucket=bucket_name)
        print(f"Bucket créé : {bucket_name}")
    else:
        print(f"Bucket déjà existant : {bucket_name}")


def get_latest_silver_file(s3):
    response = s3.list_objects_v2(
        Bucket=SILVER_BUCKET,
        Prefix=SILVER_PREFIX,
    )

    files = [
        obj for obj in response.get("Contents", [])
        if obj["Key"].endswith(".parquet")
    ]

    if not files:
        raise FileNotFoundError("Aucun fichier Silver .parquet trouvé.")

    latest_file = max(files, key=lambda obj: obj["LastModified"])
    return latest_file["Key"]


def read_parquet_from_minio(s3, bucket, key):
    response = s3.get_object(Bucket=bucket, Key=key)
    content = response["Body"].read()
    return pd.read_parquet(BytesIO(content))


def calculate_weather_score(row):
    """
    Score météo simple sur 100.
    Plus le score est élevé, plus la météo est favorable.

    Critères :
    - Température idéale proche de 24°C
    - Humidité modérée
    - Vent faible à moyen
    """

    temp = row["temperature"]
    humidity = row["humidity"]
    wind = row["wind_speed"]

    temp_score = max(0, 40 - abs(temp - 24) * 2)
    humidity_score = max(0, 30 - abs(humidity - 50) * 0.5)
    wind_score = max(0, 30 - wind * 2)

    total_score = temp_score + humidity_score + wind_score

    return round(min(total_score, 100), 2)


def build_gold_dataframe(df):
    df["weather_score"] = df.apply(calculate_weather_score, axis=1)
    df["date"] = pd.to_datetime(df["event_timestamp"]).dt.date

    gold_df = df[
        [
            "date",
            "city",
            "temperature",
            "humidity",
            "wind_speed",
            "weather_main",
            "weather_description",
            "weather_score",
            "event_timestamp",
            "ingestion_timestamp",
        ]
    ].copy()

    gold_df = gold_df.sort_values(
        by="weather_score",
        ascending=False
    ).reset_index(drop=True)

    gold_df["city_rank"] = gold_df["weather_score"].rank(
        method="dense",
        ascending=False
    ).astype(int)

    gold_df["is_best_city"] = gold_df["city_rank"] == 1

    return gold_df


def write_gold_to_minio(s3, df):
    now = datetime.now()
    filename_parquet = f"weather_analytics_{now.strftime('%Y_%m_%d_%H_%M_%S')}.parquet"
    filename_csv = f"weather_analytics_{now.strftime('%Y_%m_%d_%H_%M_%S')}.csv"

    parquet_key = f"{GOLD_PREFIX}{filename_parquet}"
    csv_key = f"{GOLD_PREFIX}{filename_csv}"

    parquet_buffer = BytesIO()
    df.to_parquet(parquet_buffer, index=False)
    parquet_buffer.seek(0)

    csv_buffer = BytesIO()
    df.to_csv(csv_buffer, index=False)
    csv_buffer.seek(0)

    s3.put_object(
        Bucket=GOLD_BUCKET,
        Key=parquet_key,
        Body=parquet_buffer.getvalue(),
    )

    s3.put_object(
        Bucket=GOLD_BUCKET,
        Key=csv_key,
        Body=csv_buffer.getvalue(),
    )

    print(f"Fichier Gold Parquet écrit : {GOLD_BUCKET}/{parquet_key}")
    print(f"Fichier Gold CSV écrit : {GOLD_BUCKET}/{csv_key}")


def main():
    print("Début transformation Silver -> Gold")

    s3 = get_s3_client()
    ensure_bucket_exists(s3, GOLD_BUCKET)

    latest_silver_key = get_latest_silver_file(s3)
    print(f"Dernier fichier Silver utilisé : {latest_silver_key}")

    silver_df = read_parquet_from_minio(s3, SILVER_BUCKET, latest_silver_key)

    print("Données Silver :")
    print(silver_df.head())

    gold_df = build_gold_dataframe(silver_df)

    print("Données Gold :")
    print(gold_df.head())

    best_city = gold_df.iloc[0]["city"]
    best_score = gold_df.iloc[0]["weather_score"]

    print(f"Meilleure ville : {best_city} avec un score de {best_score}")

    write_gold_to_minio(s3, gold_df)

    print("Transformation Gold terminée avec succès.")


if __name__ == "__main__":
    main()