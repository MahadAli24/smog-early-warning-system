"""Generate six-hour-ahead PM2.5 forecasts for Smog-EWS.

The reusable ``generate_forecasts`` function accepts an existing SparkSession,
so the streaming application can invoke prediction without starting a second
Spark driver. Running this file directly retains the existing CLI workflow.
"""
import shutil
import uuid
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import unquote, urlparse

import argparse
import os

from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from common import (
    INPUT_DEFAULT,
    MODEL_DEFAULT,
    PREDICTIONS_DEFAULT,
    NUMERIC_FEATURES,
    REQUIRED_CITIES,
    latest_city_rows,
    load_feature_frame,
)

DEFAULT_MAX_OBSERVATION_AGE_HOURS = 3
DEFAULT_FUTURE_TOLERANCE_MINUTES = 15


def validate_latest_observations(
    latest,
    expected_cities=REQUIRED_CITIES,
    max_age_hours=DEFAULT_MAX_OBSERVATION_AGE_HOURS,
    future_tolerance_minutes=DEFAULT_FUTURE_TOLERANCE_MINUTES,
):
    """Require one complete, sufficiently recent observation per city."""

    if max_age_hours <= 0:
        raise ValueError("max_age_hours must be greater than zero")
    if future_tolerance_minutes < 0:
        raise ValueError("future_tolerance_minutes cannot be negative")

    checked = latest.select(
        "city",
        "feature_timestamp",
        (
            F.col("feature_timestamp")
            >= F.current_timestamp() - F.expr(f"INTERVAL {int(max_age_hours)} HOURS")
        ).alias("within_max_age"),
        (
            F.col("feature_timestamp")
            <= F.current_timestamp()
            + F.expr(f"INTERVAL {int(future_tolerance_minutes)} MINUTES")
        ).alias("not_too_far_in_future"),
    ).collect()

    by_city = {row["city"]: row for row in checked}
    missing = sorted(set(expected_cities) - set(by_city))
    stale = sorted(
        city for city, row in by_city.items()
        if not row["within_max_age"]
    )
    future = sorted(
        city for city, row in by_city.items()
        if not row["not_too_far_in_future"]
    )

    if missing or stale or future:
        problems = []
        if missing:
            problems.append(f"missing valid observations for: {', '.join(missing)}")
        if stale:
            problems.append(
                f"observations older than {max_age_hours} hours for: {', '.join(stale)}"
            )
        if future:
            problems.append(
                "observation timestamps too far in the future for: "
                + ", ".join(future)
            )
        raise RuntimeError("Prediction input validation failed: " + "; ".join(problems))

    return {
        "city_count": len(by_city),
        "cities": sorted(by_city),
        "latest_observation_times": {
            city: str(by_city[city]["feature_timestamp"])
            for city in sorted(by_city)
        },
    }


def local_path_from_uri(path):
    """Convert a local path or file URI into a pathlib Path."""
    parsed = urlparse(path)

    if parsed.scheme == "file":
        return Path(unquote(parsed.path))

    if parsed.scheme:
        raise ValueError(
            f"Forecast publication requires a local filesystem path: {path}"
        )

    return Path(path).resolve()


def publish_forecasts(spark, forecasts, output_path, expected_cities):
    """Stage, validate, and publish forecasts through an atomic symlink."""

    destination = local_path_from_uri(output_path)
    parent = destination.parent

    parent.mkdir(parents=True, exist_ok=True)

    versions_dir = parent / f"{destination.name}_versions"
    versions_dir.mkdir(parents=True, exist_ok=True)

    version_id = (
        datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
        + "_"
        + uuid.uuid4().hex[:8]
    )

    staging_dir = parent / f".{destination.name}_staging_{version_id}"
    version_dir = versions_dir / version_id
    temporary_link = parent / f".{destination.name}_link_{version_id}"

    legacy_dir = None

    try:
        # Write to staging; never overwrite the currently published forecasts.
        print(f"Writing staging forecasts: {staging_dir}", flush=True)
        forecasts.write.mode("errorifexists").parquet(staging_dir.as_uri())

        # Read the staged output back and verify its contents.
        staged = spark.read.parquet(staging_dir.as_uri())
        rows = staged.select("city").collect()
        cities = sorted(row["city"] for row in rows)

        if (
            len(rows) != len(expected_cities)
            or set(cities) != set(expected_cities)
        ):
            raise RuntimeError(
                f"Staged forecast validation failed: {cities}"
            )

        # Move the completed staging directory into permanent version storage.
        staging_dir.rename(version_dir)

        # First publication: preserve an existing real 'latest' directory.
        if destination.exists() and not destination.is_symlink():
            legacy_dir = versions_dir / f"legacy_{version_id}"
            destination.rename(legacy_dir)

        # Create a relative symlink so both Spark and Flask can resolve it.
        relative_target = Path(versions_dir.name) / version_id
        temporary_link.symlink_to(relative_target, target_is_directory=True)

        # Replacing a symlink is atomic on the same filesystem.
        temporary_link.replace(destination)

        print(f"FORECASTS_PUBLISHED: {version_dir}", flush=True)

        return {
            "forecast_count": len(rows),
            "cities": cities,
            "output_path": output_path,
            "version_path": str(version_dir),
        }

    except Exception:
        # Remove a newly created destination link if publication failed.
        if destination.is_symlink():
            destination.unlink()

        # Restore the previous real latest directory.
        if (
            legacy_dir is not None
            and legacy_dir.exists()
            and not destination.exists()
        ):
            legacy_dir.rename(destination)

        raise

    finally:
        # Remove only this run's temporary artifacts.
        if staging_dir.exists():
            shutil.rmtree(staging_dir, ignore_errors=True)

        if temporary_link.is_symlink():
            temporary_link.unlink()


def generate_forecasts(
    spark,
    input_path=INPUT_DEFAULT,
    model_path=MODEL_DEFAULT,
    output_path=PREDICTIONS_DEFAULT,
    max_observation_age_hours=None,
    expected_cities=REQUIRED_CITIES,
):
    """Generate and save forecasts using a caller-owned SparkSession.

    This function deliberately does not stop ``spark``. The caller owns the
    SparkSession lifecycle. The output is only overwritten after all input
    validation and forecast-result checks have succeeded.
    """

    if max_observation_age_hours is None:
        max_observation_age_hours = int(os.getenv(
            "PREDICTION_MAX_OBSERVATION_AGE_HOURS",
            str(DEFAULT_MAX_OBSERVATION_AGE_HOURS),
        ))

    print(f"\nLoading trained model: {model_path}", flush=True)
    model = PipelineModel.load(model_path)
    print("MODEL_LOADED_SUCCESSFULLY", flush=True)

    print(f"\nReading cleaned data: {input_path}", flush=True)
    features = load_feature_frame(spark, input_path)
    latest = latest_city_rows(features).dropna(subset=NUMERIC_FEATURES)

    input_summary = validate_latest_observations(
        latest,
        expected_cities=expected_cities,
        max_age_hours=max_observation_age_hours,
    )
    print(
        "Validated fresh observations for: "
        + ", ".join(input_summary["cities"]),
        flush=True,
    )

    print("\nGenerating six-hour-ahead PM2.5 forecasts...", flush=True)
    predictions = model.transform(latest)
    forecasts = (
        predictions
        .select(
            "city",
            F.col("feature_timestamp").alias("observation_time"),
            (
                F.col("feature_timestamp") + F.expr("INTERVAL 6 HOURS")
            ).alias("forecast_for"),
            F.col("current_pm25"),
            F.greatest(F.col("prediction"), F.lit(0.0)).alias("predicted_pm25"),
            "us_aqi",
            "temperature_2m",
            "relative_humidity_2m",
            "wind_speed_10m",
        )
        .withColumn("forecast_horizon_hours", F.lit(6))
        .withColumn("model_name", F.lit("pm25_random_forest_v1"))
        .withColumn("generated_at", F.current_timestamp())
    )

    forecast_rows = forecasts.collect()
    forecast_cities = sorted(row["city"] for row in forecast_rows)
    if len(forecast_rows) != len(expected_cities) or set(forecast_cities) != set(expected_cities):
        raise RuntimeError(
            "Forecast output validation failed. Expected exactly these five cities: "
            + ", ".join(expected_cities)
            + f"; received: {', '.join(forecast_cities)}"
        )

    print("\n========== PM2.5 FORECASTS ==========", flush=True)
    forecasts.orderBy("city").show(truncate=False)

    print(f"\nPublishing forecasts to: {output_path}", flush=True)

    publication = publish_forecasts(
        spark,
        forecasts,
        output_path,
        expected_cities,
    )

    result = {
        **publication,
        "input_summary": input_summary,
    }
    print(
        f"PREDICTION_COMPLETE: {result['forecast_count']} city forecasts saved.",
        flush=True,
    )
    print(f"Output: {output_path}", flush=True)
    return result


def main():
    parser = argparse.ArgumentParser(
        description="Generate Smog-EWS six-hour PM2.5 forecasts."
    )
    parser.add_argument("--input", default=INPUT_DEFAULT)
    parser.add_argument("--model", default=MODEL_DEFAULT)
    parser.add_argument("--output", default=PREDICTIONS_DEFAULT)
    parser.add_argument(
        "--max-observation-age-hours",
        type=int,
        default=int(os.getenv(
            "PREDICTION_MAX_OBSERVATION_AGE_HOURS",
            str(DEFAULT_MAX_OBSERVATION_AGE_HOURS),
        )),
    )
    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("SmogEWS-PM25-Forecast")
        .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        generate_forecasts(
            spark,
            input_path=args.input,
            model_path=args.model,
            output_path=args.output,
            max_observation_age_hours=args.max_observation_age_hours,
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
