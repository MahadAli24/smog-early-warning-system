import json
import os
import sys
import threading
from datetime import datetime
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp, isnan
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
)
from pyspark.sql.streaming import StreamingQueryListener


# ============================================================
# CONFIGURATION
# ============================================================

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS", "kafka:19092"
)

KAFKA_TOPIC = os.getenv(
    "KAFKA_TOPIC", "smog-ews-air-quality"
)

CHECKPOINT_LOCATION = os.getenv(
    "SPARK_CHECKPOINT_LOCATION",
    "/opt/spark-data/checkpoints/cleaned-parquet-v2"
)

OUTPUT_PATH = os.getenv(
    "SPARK_OUTPUT_PATH",
    "/opt/spark-data/cleaned-data-v2"
)

ML_PATH = os.getenv("SPARK_ML_PATH", "/opt/spark-ml")

INPUT_PATH = os.getenv(
    "PREDICTION_INPUT_PATH",
    "file:///opt/spark-data/cleaned-data-v2",
)

MODEL_PATH = os.getenv(
    "PREDICTION_MODEL_PATH",
    "file:///opt/spark-data/models/pm25-random-forest",
)

PREDICTIONS_PATH = os.getenv(
    "PREDICTIONS_PATH",
    "file:///opt/spark-data/predictions/latest",
)

MAX_OBSERVATION_AGE_HOURS = int(
    os.getenv("PREDICTION_MAX_OBSERVATION_AGE_HOURS", "3")
)

SCHEDULER_STATE_PATH = Path(
    os.getenv(
        "PREDICTION_SCHEDULER_STATE",
        "/opt/spark-data/scheduler/last_successful_forecast.json",
    )
)

ALLOWED_CITIES = [
    "Lahore",
    "Karachi",
    "Islamabad",
    "Faisalabad",
    "Peshawar",
]


# Make the existing ML files importable.
if ML_PATH not in sys.path:
    sys.path.insert(0, ML_PATH)

from common import (  # noqa: E402
    REQUIRED_CITIES,
    NUMERIC_FEATURES,
    latest_city_rows,
    load_feature_frame,
)

from predict import (  # noqa: E402
    generate_forecasts,
    validate_latest_observations,
)


# ============================================================
# SPARK SESSION
# ============================================================

spark = (
    SparkSession.builder
    .appName("Smog-EWS-Data-Cleaning")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# ============================================================
# SCHEDULER STATE
# ============================================================

scheduler_wakeup = threading.Event()
scheduler_shutdown = threading.Event()


def load_previous_signature():
    """Read the last successfully forecasted observation signature."""

    if not SCHEDULER_STATE_PATH.exists():
        return None

    with SCHEDULER_STATE_PATH.open("r", encoding="utf-8") as file:
        state = json.load(file)

    signature = state.get("signature")

    if not isinstance(signature, dict):
        raise RuntimeError("Invalid prediction scheduler state file.")

    return signature


def save_successful_signature(signature):
    """Persist the signature only after forecast publication succeeds."""

    SCHEDULER_STATE_PATH.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    temporary_path = SCHEDULER_STATE_PATH.with_suffix(".tmp")

    state = {
        "signature": signature,
        "saved_at": datetime.utcnow().isoformat(),
    }

    with temporary_path.open("w", encoding="utf-8") as file:
        json.dump(state, file, indent=2)
        file.flush()
        os.fsync(file.fileno())

    os.replace(temporary_path, SCHEDULER_STATE_PATH)


# ============================================================
# INPUT READINESS
# ============================================================

def get_latest_observation_signature():
    """Get the latest valid observation timestamp for every city."""

    features = load_feature_frame(spark, INPUT_PATH)

    latest = latest_city_rows(
        features.filter(col("city").isin(REQUIRED_CITIES))
    ).dropna(subset=NUMERIC_FEATURES)

    # Reuse the same freshness validation as the prediction pipeline.
    validate_latest_observations(
        latest,
        expected_cities=REQUIRED_CITIES,
        max_age_hours=MAX_OBSERVATION_AGE_HOURS,
    )

    rows = latest.select(
        "city",
        "feature_timestamp",
    ).collect()

    signature = {
        row["city"]: row["feature_timestamp"].isoformat()
        for row in rows
    }

    if set(signature) != set(REQUIRED_CITIES):
        raise RuntimeError(
            "Not all five cities have valid observations."
        )

    return signature


def all_cities_advanced(current, previous):
    """Require every city's observation to advance since last forecast."""

    if not previous:
        return True

    for city in REQUIRED_CITIES:
        if city not in previous or city not in current:
            return False

        previous_time = datetime.fromisoformat(previous[city])
        current_time = datetime.fromisoformat(current[city])

        if current_time <= previous_time:
            return False

    return True


# ============================================================
# PREDICTION SCHEDULER
# ============================================================

def run_scheduled_prediction():
    """Run one forecast when all five cities have new, fresh data."""

    print(
        "\n[SCHEDULER] Checking for new committed observations...",
        flush=True,
    )

    current_signature = get_latest_observation_signature()
    previous_signature = load_previous_signature()

    if not all_cities_advanced(
        current_signature,
        previous_signature,
    ):
        print(
            "[SCHEDULER] Waiting for newer observations from all five cities.",
            flush=True,
        )
        return

    print(
        "[SCHEDULER] All five cities have fresh, advanced observations.",
        flush=True,
    )

    # Reuse the existing SparkSession.
    # generate_forecasts does not stop the session.
    result = generate_forecasts(
        spark,
        input_path=INPUT_PATH,
        model_path=MODEL_PATH,
        output_path=PREDICTIONS_PATH,
        max_observation_age_hours=MAX_OBSERVATION_AGE_HOURS,
        expected_cities=REQUIRED_CITIES,
    )

    # Save scheduler state only after successful publication.
    save_successful_signature(current_signature)

    print(
        "[SCHEDULER] Forecast completed successfully: "
        f"{result['forecast_count']} cities.",
        flush=True,
    )


def scheduler_worker():
    """Background worker; never run Spark jobs in the listener callback."""

    print("[SCHEDULER] Background worker started.", flush=True)

    while not scheduler_shutdown.is_set():

        scheduler_wakeup.wait()

        if scheduler_shutdown.is_set():
            break

        scheduler_wakeup.clear()

        try:
            run_scheduled_prediction()

        except Exception as error:
            print(
                f"[SCHEDULER] Prediction attempt failed: {error}",
                flush=True,
            )

            # A later successful streaming batch will trigger another attempt.


# ============================================================
# STREAMING QUERY LISTENER
# ============================================================

class PredictionTriggerListener(StreamingQueryListener):
    """Signal the worker after a successful streaming micro-batch."""

    def __init__(self):
        super().__init__()

    def onQueryStarted(self, event):
        print(
            f"[STREAM] Query started: {event.id}",
            flush=True,
        )

    def onQueryProgress(self, event):
        try:
            progress = event.progress

            if progress.numInputRows > 0:
                print(
                    "[STREAM] Committed micro-batch "
                    f"{progress.batchId}; "
                    f"input rows={progress.numInputRows}",
                    flush=True,
                )

                scheduler_wakeup.set()

        except Exception as error:
            print(
                f"[STREAM] Progress listener error: {error}",
                flush=True,
            )

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        print(
            f"[STREAM] Query terminated: {event.id}",
            flush=True,
        )


# ============================================================
# DATA SCHEMAS
# ============================================================

air_quality_schema = StructType([
    StructField("pm2_5", DoubleType(), True),
    StructField("pm10", DoubleType(), True),
    StructField("carbon_monoxide", DoubleType(), True),
    StructField("nitrogen_dioxide", DoubleType(), True),
    StructField("sulphur_dioxide", DoubleType(), True),
    StructField("ozone", DoubleType(), True),
    StructField("us_aqi", DoubleType(), True),
])

weather_schema = StructType([
    StructField("temperature_2m", DoubleType(), True),
    StructField("relative_humidity_2m", DoubleType(), True),
    StructField("precipitation", DoubleType(), True),
    StructField("wind_speed_10m", DoubleType(), True),
    StructField("wind_direction_10m", DoubleType(), True),
    StructField("surface_pressure", DoubleType(), True),
])

record_schema = StructType([
    StructField("schema_version", StringType(), True),
    StructField("source", StringType(), True),
    StructField("city", StringType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
    StructField("observed_at", StringType(), True),
    StructField("fetched_at", StringType(), True),
    StructField("data_type", StringType(), True),
    StructField("air_quality_source", StringType(), True),
    StructField("weather_source", StringType(), True),
    StructField("air_quality", air_quality_schema, True),
    StructField("weather", weather_schema, True),
])


# ============================================================
# START STREAMING
# ============================================================

print("\nStarting Smog-EWS streaming pipeline...", flush=True)
print(f"Kafka broker: {KAFKA_BOOTSTRAP_SERVERS}", flush=True)
print(f"Kafka topic: {KAFKA_TOPIC}", flush=True)
print(f"Parquet output: {OUTPUT_PATH}", flush=True)
print(f"Checkpoint: {CHECKPOINT_LOCATION}", flush=True)
print(f"ML directory: {ML_PATH}", flush=True)
print(f"Prediction model: {MODEL_PATH}", flush=True)
print(f"Prediction output: {PREDICTIONS_PATH}", flush=True)


# Read Kafka records.
kafka_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "earliest")
    .load()
)


# Parse JSON.
records = (
    kafka_stream
    .selectExpr("CAST(value AS STRING) AS json_value")
    .select(
        from_json(col("json_value"), record_schema).alias("record")
    )
    .select("record.*")
)


# Parse observation timestamps.
records = records.withColumn(
    "observed_timestamp",
    to_timestamp(col("observed_at")),
)


# Validate records.
valid_records = records.filter(
    col("city").isin(ALLOWED_CITIES)
    & col("observed_timestamp").isNotNull()
    & col("latitude").between(-90, 90)
    & col("longitude").between(-180, 180)
    & col("air_quality").isNotNull()
    & col("air_quality.pm2_5").isNotNull()
    & (~isnan(col("air_quality.pm2_5")))
    & col("air_quality.pm2_5").between(0, 1000)
    & (
        col("air_quality.pm10").isNull()
        | (
            (~isnan(col("air_quality.pm10")))
            & col("air_quality.pm10").between(0, 2000)
        )
    )
    & (
        col("air_quality.us_aqi").isNull()
        | (
            (~isnan(col("air_quality.us_aqi")))
            & (col("air_quality.us_aqi") >= 0)
        )
    )
    & (
        col("weather.relative_humidity_2m").isNull()
        | col("weather.relative_humidity_2m").between(0, 100)
    )
    & (
        col("weather.wind_speed_10m").isNull()
        | col("weather.wind_speed_10m").between(0, 500)
    )
)


# Flag AQI values above the conventional US AQI scale.
valid_records = valid_records.withColumn(
    "aqi_out_of_scale",
    col("air_quality.us_aqi") > 500,
)


# Preserve historical out-of-order data; no watermark.
deduplicated_records = valid_records.dropDuplicates(
    ["city", "observed_at"]
)


# Register listener before starting the streaming query.
listener = PredictionTriggerListener()
spark.streams.addListener(listener)


# Start background scheduler worker.
worker = threading.Thread(
    target=scheduler_worker,
    name="smog-ews-prediction-scheduler",
    daemon=True,
)
worker.start()
# Evaluate existing cleaned data once at startup.
scheduler_wakeup.set()


# Write cleaned Parquet data using the EXISTING checkpoint.
query = (
    deduplicated_records.writeStream
    .format("parquet")
    .outputMode("append")
    .option("path", OUTPUT_PATH)
    .option("checkpointLocation", CHECKPOINT_LOCATION)
    .start()
)


print(
    "\n[STREAM] Cleaning pipeline is running.",
    flush=True,
)

print(
    "[SCHEDULER] Automatic prediction scheduling is enabled.",
    flush=True,
)


try:
    query.awaitTermination()

finally:
    scheduler_shutdown.set()
    scheduler_wakeup.set()

    try:
        spark.streams.removeListener(listener)
    except Exception:
        pass

    worker.join(timeout=10)

    spark.stop()