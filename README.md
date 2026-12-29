# Smog Early Warning System (Smog-EWS)

A Docker-first big-data pipeline for air-quality and weather ingestion, streaming data processing, six-hour-ahead PM2.5 forecasting, and experimental early-warning alerts for five major cities in Pakistan.

> **Project status:** The core Docker Compose system has been run and functionally verified in the development environment. This is an academic/portfolio prototype, not a certified public-health monitoring or advisory service.

## Overview

Smog-EWS collects air-quality and weather data from [Open-Meteo](https://open-meteo.com/), publishes observations to Apache Kafka, processes the event stream with Apache Spark Structured Streaming, and prepares cleaned Parquet data for machine-learning workflows. A Spark MLlib Random Forest model generates six-hour-ahead PM2.5 forecasts. A Flask API exposes predictions and experimental alert information, while a Streamlit dashboard presents the results.

**Cities:** Lahore, Karachi, Islamabad, Faisalabad, and Peshawar.

## Architecture

```mermaid
flowchart LR
    A[Open-Meteo AQ + Weather APIs] --> B[Python Producer]
    B --> C[Apache Kafka]
    C --> D[Spark Structured Streaming]
    D --> E[Cleaned Parquet on persistent Spark volume]
    E --> F[Hadoop HDFS historical / analytical storage]
    E --> G[Spark MLlib Random Forest]
    F --> G
    G --> H[Six-hour PM2.5 forecasts]
    H --> I[Flask API + Alert Engine]
    I --> J[Streamlit Dashboard]
```

The current Compose setup keeps the live cleaned streaming output and model/prediction artifacts on a persistent Spark volume. HDFS is also included for distributed storage and historical analytical data.

## Technology stack

- **Ingestion:** Python, Open-Meteo APIs, `confluent-kafka`
- **Streaming:** Apache Kafka 4.3.2, Apache Spark 4.2.1 Structured Streaming
- **Storage:** Parquet, Hadoop HDFS 3.5.0, persistent Docker volumes
- **Machine learning:** PySpark MLlib, Random Forest regression
- **API:** Flask
- **Dashboard:** Streamlit, pandas
- **Runtime:** Docker Compose

## Forecast model evaluation

The initial Random Forest baseline was evaluated using a chronological split of six-hour training pairs. Recorded metrics:

| Metric | Result |
|---|---:|
| RMSE | 63.8092 |
| MAE | 39.6116 |
| R² | 0.4735 |

Validation comparison recorded a 10.70% MAE improvement over the persistence baseline. These results indicate a preliminary model with substantial remaining error; they do **not** establish reliable public-health prediction performance. Further validation, tuning, and independent ground-station comparison are required.

## Data-source limitation

Open-Meteo air-quality values are model-based estimates. They should not be described as direct measurements from local ground-monitoring stations unless independently validated. Forecasts and alert categories in this project are experimental and are not official health advisories.

## Run with Docker Compose

Prerequisites: Docker Desktop (or Docker Engine) with Docker Compose, and sufficient memory for Kafka, Spark, HDFS, the API, and dashboard. The original development environment used an ARM64 Docker engine; image/platform compatibility may differ on other machines.

1. Clone the repository:

   ```bash
   git clone https://github.com/MahadAli24/smog-early-warning-system.git
   cd smog-early-warning-system
   ```

2. Optionally create a local environment file from the example if you intend to configure notification credentials:

   ```bash
   cp .env.example .env
   ```

   Keep real credentials private. Do not commit `.env`.

3. Build and start the services:

   ```bash
   docker compose up --build -d
   ```

4. Inspect service status and logs:

   ```bash
   docker compose ps
   docker compose logs -f
   ```

5. Open the interfaces:

   - Streamlit dashboard: `http://localhost:8501`
   - Flask health endpoint: `http://localhost:5000/health`
   - Flask predictions: `http://localhost:5000/api/predictions`
   - Hadoop NameNode UI: `http://localhost:9870`

The first build may take time because Spark downloads its Kafka connector dependencies. The full pipeline also depends on fresh source observations and persistent volume state.

## Repository structure

```text
.
├── backend/       # Flask API, alert evaluation, SQLite alert history
├── dashboard/     # Streamlit dashboard and visual asset
├── docs/          # Architecture and project notes
├── hadoop/        # HDFS configuration and startup scripts
├── ml/            # Feature preparation, training, validation, inference
├── producer/      # Open-Meteo ingestion, Kafka publishing, backfill
├── spark/         # Structured Streaming application and image
├── compose.yaml   # Multi-service Docker Compose deployment
└── .env.example   # Safe environment-variable template
```

## API endpoints

| Endpoint | Purpose |
|---|---|
| `GET /health` | Backend health and prediction availability |
| `GET /api/predictions` | Latest forecasts for all cities |
| `GET /api/predictions/<city>` | Forecast for one city |
| `GET /api/alerts` | Current freshness-aware experimental alert classifications |
| `GET /api/alerts/history?limit=10` | Recent saved alert history |

## Responsible-use notes

- Forecast quality is preliminary and should not be used as a substitute for official monitoring or health guidance.
- The Compose configuration is a single-node development topology with replication factor 1; it is not a highly available production cluster.
- Review resource requirements and service configuration before deploying on a different architecture or in production.
- Never commit secrets, local `.env` files, generated datasets, model binaries, databases, or runtime checkpoints.

## Contributors

Developed as a Big Data Analytics academic project at the University of Central Punjab (UCP).

## License

No license has been assigned yet. All rights are reserved unless a license is added to this repository.
