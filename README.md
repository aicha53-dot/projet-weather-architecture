# Projet Weather Architecture

Pipeline d'architecture des donnees pour collecter, transformer, controler et valoriser des donnees meteo via une architecture medallion Bronze / Silver / Gold.

## Problematique

L'objectif du projet est de construire une chaine de traitement fiable pour exploiter des donnees meteo de villes marocaines. La pipeline automatise l'ingestion, le nettoyage, l'enrichissement analytique et les controles qualite afin de produire un fichier Gold pret a etre utilise dans Power BI.

## Architecture Generale

Flux principal :

```text
OpenWeather API -> Airbyte -> MinIO Bronze -> Python Silver -> Python Gold -> Tests qualite -> Airflow -> Power BI
```

## Role Des Outils

- OpenWeather API : source des donnees meteo brutes.
- Airbyte : ingestion des donnees depuis l'API vers le stockage objet.
- MinIO : stockage compatible S3 utilise pour les buckets Bronze, Silver et Gold.
- Python : transformations de donnees et controles qualite.
- Airflow : orchestration de la pipeline avec un DAG dedie.
- Power BI : visualisation finale a partir du fichier CSV Gold.
- Docker : execution locale des services, notamment Airflow et MinIO.

## Couches Bronze, Silver, Gold

- Bronze : donnees brutes ingerees par Airbyte dans `bronze/weather_raw/`.
- Silver : donnees nettoyees par `src/silver_transform.py`, ecrites dans `silver/weather_clean/`.
- Gold : donnees analytiques produites par `src/gold_transform.py`, avec `weather_score`, `city_rank` et `is_best_city`, ecrites dans `gold/weather_analytics/`.

## Structure Du Projet

```text
.
|-- dags/
|   |-- weather_pipeline_dag.py
|   |-- silver_transform.py
|   |-- gold_transform.py
|   `-- quality_checks.py
|-- src/
|   |-- silver_transform.py
|   |-- gold_transform.py
|   `-- quality_checks.py
|-- data/
|   `-- README.md
|-- captures/
|   `-- README.md
|-- docker-compose.yaml
|-- requirements.txt
|-- .env.example
`-- README.md
```

## Lancement Manuel De La Pipeline

Installer les dependances Python :

```bash
pip install -r requirements.txt
```

Executer les etapes manuellement :

```bash
python src/silver_transform.py
python src/gold_transform.py
python src/quality_checks.py
```

## Lancement Avec Airflow

Demarrer les services :

```bash
docker compose up -d
```

Le DAG Airflow s'appelle `weather_medallion_pipeline` et contient trois taches principales :

- `transform_bronze_to_silver`
- `transform_silver_to_gold`
- `run_quality_checks`

## URL Utiles

- MinIO Console : http://localhost:9001
- Airflow UI : http://localhost:8080

## Identifiants Locaux Par Defaut

- MinIO : `minioadmin` / `minioadmin`
- Airflow : `airflow` / `airflow`

## Configuration

Copier le fichier d'exemple puis adapter les valeurs si necessaire :

```bash
cp .env.example .env
```

Variables attendues :

```env
MINIO_ENDPOINT=http://host.docker.internal:9000
MINIO_ACCESS_KEY=minioadmin
MINIO_SECRET_KEY=minioadmin
BRONZE_BUCKET=bronze
SILVER_BUCKET=silver
GOLD_BUCKET=gold
BRONZE_PREFIX=weather_raw/
SILVER_PREFIX=weather_clean/
GOLD_PREFIX=weather_analytics/
AIRFLOW_UID=50000
```

Le fichier `.env` ne doit jamais etre pousse sur GitHub.

## Dashboard Power BI Attendu

Le dashboard Power BI sera construit par Malak a partir du fichier CSV Gold telecharge depuis MinIO. Il doit permettre de visualiser :

- la temperature par ville ;
- le classement des villes selon le score meteo ;
- la meilleure ville identifiee par `is_best_city` ;
- une carte du Maroc avec les villes analysees.

## Livrables Finaux

- Code source de la pipeline Bronze / Silver / Gold.
- DAG Airflow fonctionnel.
- Tests qualite executables.
- Fichier `.env.example` sans secrets reels.
- Captures MinIO Bronze, Silver et Gold.
- Capture des tests qualite OK.
- Capture du DAG Airflow vert.
- Dashboard Power BI final.
- Repository GitHub partage avec la binome.

