
"""Shared feature preparation for Smog-EWS Spark MLlib jobs."""

from pyspark.sql import functions as F
from pyspark.sql.window import Window


# ============================================================
# DEFAULT PATHS
# ============================================================

INPUT_DEFAULT = "file:///opt/spark-data/cleaned-data-v2"

MODEL_DEFAULT = "file:///opt/spark-data/models/pm25-random-forest"

PREDICTIONS_DEFAULT = "file:///opt/spark-data/predictions/latest"

REQUIRED_CITIES = [
    "Lahore",
    "Karachi",
    "Islamabad",
    "Faisalabad",
    "Peshawar",
]


# These MUST match train_model.py exactly.
NUMERIC_FEATURES = [
    "current_pm25",
    "current_pm10",
    "current_aqi",
    "temperature",
    "relative_humidity",
    "wind_speed",
    "wind_direction",
    "precipitation",
]


def load_feature_frame(spark, input_path=INPUT_DEFAULT):
    """
    Read cleaned Parquet data and prepare features using
    exactly the same names and transformations as training.
    """

    raw = spark.read.parquet(input_path)

    required_columns = {
        "city",
        "observed_timestamp",
        "air_quality",
        "weather",
    }

    missing = required_columns.difference(raw.columns)

    if missing:
        raise ValueError(
            f"Input is missing required columns: {sorted(missing)}"
        )

    def nested(struct_name, field_name):
        return F.col(
            f"{struct_name}.{field_name}"
        ).cast("double")

    frame = raw.select(
        F.col("city").cast("string").alias("city"),

        F.to_timestamp(
            F.col("observed_timestamp")
        ).alias("feature_timestamp"),

        # Air quality
        nested("air_quality", "pm2_5").alias("current_pm25"),
        nested("air_quality", "pm10").alias("current_pm10"),
        nested("air_quality", "us_aqi").alias("current_aqi"),

        # Weather
        nested("weather", "temperature_2m").alias("temperature"),
        nested("weather", "relative_humidity_2m").alias(
            "relative_humidity"
        ),
        nested("weather", "wind_speed_10m").alias("wind_speed"),
        nested("weather", "wind_direction_10m").alias(
            "wind_direction"
        ),
        nested("weather", "precipitation").alias("precipitation"),

        # Original names retained for readable forecast output
        nested("air_quality", "us_aqi").alias("us_aqi"),
        nested("weather", "temperature_2m").alias("temperature_2m"),
        nested("weather", "relative_humidity_2m").alias(
            "relative_humidity_2m"
        ),
        nested("weather", "wind_speed_10m").alias("wind_speed_10m"),
    ).filter(
        F.col("city").isNotNull()
        & F.col("feature_timestamp").isNotNull()
    )

    return frame


def latest_city_rows(frame):
    """Return the latest available observation for each city."""

    window = Window.partitionBy("city").orderBy(
        F.col("feature_timestamp").desc()
    )

    return (
        frame
        .withColumn(
            "_row_number",
            F.row_number().over(window)
        )
        .filter(F.col("_row_number") == 1)
        .drop("_row_number")
    )
