# Project Status

**Last updated:** 29 December 2026

## Verified system capabilities

- Docker Compose starts the Kafka, producer, Spark, HDFS NameNode/DataNode, Flask backend, and Streamlit dashboard services.
- The Python producer retrieves air-quality and weather observations for Lahore, Karachi, Islamabad, Faisalabad, and Peshawar and publishes records to Kafka.
- Spark Structured Streaming consumes Kafka events, validates and deduplicates records, and writes cleaned Parquet output to persistent storage.
- The Spark application includes an automatic prediction scheduler that reuses the existing Spark session and waits for fresh observations from all five cities to advance.
- A Spark MLlib Random Forest baseline generates six-hour-ahead PM2.5 forecasts.
- The Flask backend exposes prediction, alert, and alert-history endpoints.
- The Streamlit dashboard displays the five-city forecasts and alert information.
- A controlled Spark restart test confirmed that the streaming query and scheduler resumed using persistent checkpoint and scheduler state; the scheduler waited for newer observations rather than immediately duplicating the previous forecast.
- The prediction API and dashboard were confirmed working after the restart test.

## Model evaluation

Recorded initial metrics: RMSE 63.8092, MAE 39.6116, and R² 0.4735. The validation MAE was 39.3853 versus 44.1045 for the persistence baseline (10.70% improvement). The model remains experimental and requires further evaluation.

## Data caveats

Open-Meteo air-quality data are model-based estimates, not direct local ground-station measurements. The system's alert thresholds are project-defined experimental categories and are not official health categories or advisories.

## Deployment caveats

The current Compose topology is a single-node development setup. HDFS replication is configured to 1, so it does not provide replica redundancy. The current live cleaned Parquet output is stored on the persistent Spark volume; HDFS is included for historical and analytical storage.
