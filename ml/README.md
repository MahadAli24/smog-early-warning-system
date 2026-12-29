# Smog-EWS — PM2.5 Forecasting (Spark MLlib)

This folder contains the first complete batch-training and batch-prediction implementation for the Smog Early Warning System.

## What it does

- Reads the cleaned Parquet dataset from HDFS: `/smog-ews/cleaned-data`.
- Creates labels by matching each city's observation at time **T** to its PM2.5 value at **T + 6 hours**. It does not assume six rows always represent six hours.
- Uses only features available at time T, including PM2.5, other air-quality values, weather, location, city, and cyclical time features.
- Uses a chronological train/test split to reduce temporal leakage.
- Trains a Spark MLlib Gradient-Boosted Tree regression pipeline.
- Reports MAE and RMSE and compares them with a persistence baseline (forecast = current PM2.5).
- Saves the fitted pipeline to HDFS.
- Predicts six hours ahead for the latest available observation in each city and saves results to HDFS.

## Files

- `common.py` — shared data flattening, feature engineering, and latest-observation selection.
- `train_model.py` — labelled-pair construction, chronological evaluation, training, and model saving.
- `predict.py` — latest-per-city six-hour forecasts using the saved model.
- `requirements.txt` — documents that PySpark is supplied by the existing Spark image.

## One Compose mount is required

In the existing `spark` service in `compose.yaml`, add this line under its `volumes` list:

```yaml
      - ./ml:/opt/spark-ml:ro
```

Keep the existing Spark data volume and Hadoop XML mounts. Do not replace them.

Validate the Compose file:

```powershell
docker compose config --quiet
```

No image rebuild is needed for this bind mount. The Spark container must be running before using `docker compose exec`.

## Train the model

From `C:\Smog-EWS`:

```powershell
docker compose exec spark /opt/spark/bin/spark-submit --master "local[2]" --driver-memory 1g --conf spark.hadoop.fs.defaultFS=file:/// --conf spark.hadoop.dfs.replication=1 /opt/spark-ml/train_model.py
```

Expected artifacts:

- Model: `hdfs://namenode:8020/smog-ews/models/pm25_gbt_v1`
- Metrics: `hdfs://namenode:8020/smog-ews/models/pm25_gbt_v1_metrics`

The script prints `TRAINING_COMPLETE` only after the model and metrics are saved.

## Generate forecasts

After training succeeds:

```powershell
docker compose exec spark /opt/spark/bin/spark-submit --master "local[2]" --driver-memory 1g --conf spark.hadoop.fs.defaultFS=file:/// --conf spark.hadoop.dfs.replication=1 /opt/spark-ml/predict.py
```

Output:

`hdfs://namenode:8020/smog-ews/predictions/latest`

The prediction job overwrites only this dedicated `latest` output directory. It does not overwrite the source cleaned dataset or trained model.

## Important interpretation notes

- This is a **batch** training and prediction workflow. It is not yet an automated six-hour rolling inference service, Telegram alert system, Flask API, or dashboard integration.
- Open-Meteo air-quality values are model-based estimates, not direct local ground-station measurements unless independently validated.
- A forecast model is not automatically good because it trains successfully. Review test MAE/RMSE against the persistence baseline. If it does not beat the baseline, do not present it as a useful forecasting improvement.
- The source dataset must contain sufficiently continuous hourly records for exact T-to-T+6-hour pairs. The training script stops with an explanatory error if it cannot build enough pairs.
- The model is trained on the currently available historical data. Re-train when the source dataset is updated and a new model version is intended.

## Resource note

The commands use the existing Spark container and its `local[2]` execution mode. They do not start another Spark service or require another large image. Model training can use noticeable CPU and memory on a 16 GB laptop; run it while other heavy workloads are idle.
