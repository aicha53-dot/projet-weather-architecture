import os
import json
from io import BytesIO
from datetime import datetime, timezone

import boto3
import pandas as pd
from dotenv import load_dotenv


load_dotenv()


MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY")

BRONZE_BUCKET = os.getenv("BRONZE_BUCKET", "bronze")
SILVER_BUCKET = os.getenv("SILVER_BUCKET", "silver")

BRONZE_PREFIX = os.getenv("BRONZE_PREFIX", "weather_raw/")
SILVER_PREFIX = os.getenv("SILVER_PREFIX", "weather_clean/")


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


def list_bronze_files(s3):
    response = s3.list_objects_v2(
        Bucket=BRONZE_BUCKET,
        Prefix=BRONZE_PREFIX,
    )

    files = []

    for obj in response.get("Contents", []):
        key = obj["Key"]
        if key.endswith(".jsonl") or key.endswith(".json"):
            files.append(key)

    return files


def read_jsonl_from_minio(s3, key):
    response = s3.get_object(Bucket=BRONZE_BUCKET, Key=key)
    content = response["Body"].read().decode("utf-8")

    records = []

    for line in content.splitlines():
        if line.strip():
            records.append(json.loads(line))

    return records


def extract_weather_record(raw_record):
    """
    Airbyte stocke souvent les données utiles dans _airbyte_data.
    Si le champ n'existe pas, on lit directement le JSON.
    """
    data = raw_record.get("_airbyte_data", raw_record)

    city = data.get("name")

    main = data.get("main", {})
    weather_list = data.get("weather", [])
    wind = data.get("wind", {})

    weather_info = weather_list[0] if weather_list else {}

    event_timestamp = data.get("dt")

    if event_timestamp is not None:
        event_timestamp = datetime.fromtimestamp(
            int(event_timestamp),
            tz=timezone.utc
        )
    else:
        event_timestamp = None

    ingestion_timestamp = raw_record.get("_airbyte_extracted_at")

    if ingestion_timestamp is not None:
        if isinstance(ingestion_timestamp, (int, float)):
            ingestion_timestamp = pd.to_datetime(
                ingestion_timestamp,
                unit="ms",
                errors="coerce",
                utc=True
            )
        else:
            ingestion_timestamp = pd.to_datetime(
                ingestion_timestamp,
                errors="coerce",
                utc=True
            )
    else:
        ingestion_timestamp = datetime.now(timezone.utc)

    return {
        "city": city,
        "temperature": main.get("temp"),
        "feels_like": main.get("feels_like"),
        "pressure": main.get("pressure"),
        "humidity": main.get("humidity"),
        "weather_main": weather_info.get("main"),
        "weather_description": weather_info.get("description"),
        "wind_speed": wind.get("speed"),
        "wind_degree": wind.get("deg"),
        "event_timestamp": event_timestamp,
        "ingestion_timestamp": ingestion_timestamp,
    }


def clean_dataframe(df):
    df["city"] = df["city"].astype("string")

    city_mapping = {
        "Marrakesh": "Marrakech",
        "Tangier": "Tanger",
        "Mogador": "Essaouira",
        "Dakhla": "Dakhla"
    }

    df["city"] = df["city"].replace(city_mapping)

    df["weather_main"] = df["weather_main"].astype("string")
    df["weather_description"] = df["weather_description"].astype("string")

    numeric_columns = [
        "temperature",
        "feels_like",
        "pressure",
        "humidity",
        "wind_speed",
        "wind_degree",
    ]

    for col in numeric_columns:
        df[col] = pd.to_numeric(df[col], errors="coerce")

    df["event_timestamp"] = pd.to_datetime(
        df["event_timestamp"],
        errors="coerce",
        utc=True
    )

    df["ingestion_timestamp"] = pd.to_datetime(
        df["ingestion_timestamp"],
        errors="coerce",
        utc=True
    )

    df = df.dropna(subset=["city", "temperature", "humidity", "wind_speed"])

    df = df[
        (df["humidity"] >= 0)
        & (df["humidity"] <= 100)
        & (df["temperature"] > -50)
        & (df["temperature"] < 60)
        & (df["wind_speed"] >= 0)
    ]

    df = df.drop_duplicates()

    return df


def write_silver_to_minio(s3, df):
    now = datetime.now()
    filename = f"weather_clean_{now.strftime('%Y_%m_%d_%H_%M_%S')}.parquet"
    key = f"{SILVER_PREFIX}{filename}"

    buffer = BytesIO()
    df.to_parquet(buffer, index=False)
    buffer.seek(0)

    s3.put_object(
        Bucket=SILVER_BUCKET,
        Key=key,
        Body=buffer.getvalue(),
    )

    print(f"Fichier Silver écrit dans MinIO : {SILVER_BUCKET}/{key}")


def main():
    print("Début transformation Bronze -> Silver")

    s3 = get_s3_client()
    ensure_bucket_exists(s3, SILVER_BUCKET)

    files = list_bronze_files(s3)

    if not files:
        raise FileNotFoundError("Aucun fichier JSON/JSONL trouvé dans Bronze.")

    print(f"Nombre de fichiers Bronze trouvés : {len(files)}")

    all_records = []

    for key in files:
        print(f"Lecture fichier : {key}")
        raw_records = read_jsonl_from_minio(s3, key)

        for raw_record in raw_records:
            extracted = extract_weather_record(raw_record)
            all_records.append(extracted)

    df = pd.DataFrame(all_records)

    print("Données extraites :")
    print(df.head())

    df_clean = clean_dataframe(df)

    print("Données nettoyées :")
    print(df_clean.head())
    print(df_clean.info())

    write_silver_to_minio(s3, df_clean)

    print("Transformation Silver terminée avec succès.")


if __name__ == "__main__":
    main()