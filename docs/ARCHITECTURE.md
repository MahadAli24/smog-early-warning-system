# Architecture Notes

## Data flow

1. The Python producer polls Open-Meteo air-quality and weather endpoints for five Pakistani cities.
2. Producer-side state/checkpointing helps avoid republishing already handled city/observation combinations.
3. Apache Kafka provides the event-stream transport.
4. Spark Structured Streaming parses, validates, deduplicates, and writes cleaned Parquet records. Its checkpoint is persisted on a Docker named volume.
5. The scheduler checks whether all five cities have fresh observations newer than the last successful forecast signature. It reuses the streaming application's SparkSession to generate forecasts.
6. Spark MLlib loads the saved Random Forest model and generates a six-hour-ahead PM2.5 forecast for each city.
7. The Flask backend reads the published predictions and evaluates project-defined alert severity and freshness. Alert history is stored in SQLite on a separate persistent volume.
8. The Streamlit dashboard calls the Flask API and presents forecasts and alerts.

## Main services

| Service | Responsibility |
|---|---|
| `producer` | Open-Meteo polling and Kafka publishing |
| `kafka` | Event transport |
| `spark` | Streaming cleaning and scheduled ML inference |
| `namenode`, `datanode` | HDFS storage services |
| `backend` | Prediction API, alert evaluation, alert history |
| `dashboard` | User-facing Streamlit application |

## Persistent state

Docker named volumes persist Kafka data, producer state, Spark output/checkpoints/model artifacts, HDFS NameNode and DataNode data, and alert-history database. Do not remove these volumes as part of routine code updates.
