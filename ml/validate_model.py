
"""Compare the saved Random Forest against a persistence baseline."""

import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml import PipelineModel
from pyspark.ml.evaluation import RegressionEvaluator

from common import (
    INPUT_DEFAULT,
    MODEL_DEFAULT,
    NUMERIC_FEATURES,
)


LABEL_HORIZON_HOURS = 6
TEST_FRACTION = 0.20


def build_labelled_data(spark, input_path):
    """Recreate the same six-hour labels used during training."""

    raw = spark.read.parquet(input_path)

    features = raw.select(
        F.col("city").cast("string").alias("city"),
        F.to_timestamp("observed_timestamp").alias(
            "feature_timestamp"
        ),
        F.col("air_quality.pm2_5").cast("double").alias(
            "current_pm25"
        ),
        F.col("air_quality.pm10").cast("double").alias(
            "current_pm10"
        ),
        F.col("air_quality.us_aqi").cast("double").alias(
            "current_aqi"
        ),
        F.col("weather.temperature_2m").cast("double").alias(
            "temperature"
        ),
        F.col("weather.relative_humidity_2m").cast("double").alias(
            "relative_humidity"
        ),
        F.col("weather.wind_speed_10m").cast("double").alias(
            "wind_speed"
        ),
        F.col("weather.wind_direction_10m").cast("double").alias(
            "wind_direction"
        ),
        F.col("weather.precipitation").cast("double").alias(
            "precipitation"
        ),
    )

    features = features.dropna(
        subset=["city", "feature_timestamp"] + NUMERIC_FEATURES
    )

    future = features.select(
        F.col("city").alias("future_city"),
        (
            F.col("feature_timestamp")
            - F.expr(f"INTERVAL {LABEL_HORIZON_HOURS} HOURS")
        ).alias("target_feature_timestamp"),
        F.col("current_pm25").alias("label"),
    )

    labelled = (
        features.alias("current")
        .join(
            future.alias("future"),
            (
                F.col("current.city")
                == F.col("future.future_city")
            )
            & (
                F.col("current.feature_timestamp")
                == F.col("future.target_feature_timestamp")
            ),
            "inner",
        )
        .select(
            "current.*",
            F.col("future.label").alias("label"),
        )
    )

    return labelled.filter(
        F.col("label").isNotNull()
        & (F.col("label") >= 0)
        & (F.col("label") <= 1000)
    )


def evaluate(predictions, prediction_column):
    """Calculate comparable regression metrics."""

    rmse = RegressionEvaluator(
        labelCol="label",
        predictionCol=prediction_column,
        metricName="rmse",
    ).evaluate(predictions)

    mae = RegressionEvaluator(
        labelCol="label",
        predictionCol=prediction_column,
        metricName="mae",
    ).evaluate(predictions)

    return rmse, mae


def main():
    parser = argparse.ArgumentParser(
        description="Validate Smog-EWS PM2.5 forecasts."
    )

    parser.add_argument("--input", default=INPUT_DEFAULT)
    parser.add_argument("--model", default=MODEL_DEFAULT)

    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("SmogEWS-Forecast-Validation")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:
        print("Loading labelled data:", args.input, flush=True)

        labelled = build_labelled_data(spark, args.input)

        total = labelled.count()
        print(f"Valid six-hour pairs: {total}", flush=True)

        if total < 100:
            raise ValueError("Not enough labelled records for validation.")

        # Recreate the original training cutoff.
        cutoff_values = labelled.select(
            F.col("feature_timestamp").cast("long").alias(
                "timestamp_epoch"
            )
        ).approxQuantile(
            "timestamp_epoch",
            [1.0 - TEST_FRACTION],
            0.01,
        )

        if not cutoff_values:
            raise ValueError("Could not calculate validation cutoff.")

        cutoff_epoch = float(cutoff_values[0])

        cutoff = F.to_timestamp(
            F.lit(cutoff_epoch).cast("long")
        )

        # The training labels can extend six hours beyond the
        # original feature-time cutoff. Start validation after
        # that six-hour boundary to avoid overlapping label periods.
        validation_start = cutoff + F.expr("INTERVAL 6 HOURS")

        test_df = labelled.filter(
            F.col("feature_timestamp") >= validation_start
        )

        test_count = test_df.count()

        print(
            f"Original time cutoff: {cutoff_epoch}",
            flush=True,
        )
        print(
            "Validation starts six hours after the cutoff.",
            flush=True,
        )
        print(f"Validation records: {test_count}", flush=True)

        if test_count == 0:
            raise ValueError(
                "No validation records remain after the six-hour gap."
            )

        print("Loading saved model:", args.model, flush=True)

        model = PipelineModel.load(args.model)

        # Generate Random Forest predictions.
        predictions = model.transform(test_df)

        # Persistence baseline: future PM2.5 = current PM2.5.
        predictions = predictions.withColumn(
            "baseline_prediction",
            F.col("current_pm25"),
        )

        # Both methods are evaluated on exactly the same rows.
        predictions.select(
            "city",
            "feature_timestamp",
            "current_pm25",
            "label",
            "prediction",
            "baseline_prediction",
        ).orderBy(
            "feature_timestamp",
            "city",
        ).show(30, truncate=False)

        rf_rmse, rf_mae = evaluate(predictions, "prediction")

        baseline_rmse, baseline_mae = evaluate(
            predictions,
            "baseline_prediction",
        )

        print("\n========== VALIDATION RESULTS ==========", flush=True)

        print(
            f"Random Forest RMSE: {rf_rmse:.4f}",
            flush=True,
        )
        print(
            f"Random Forest MAE : {rf_mae:.4f}",
            flush=True,
        )
        print(
            f"Persistence RMSE  : {baseline_rmse:.4f}",
            flush=True,
        )
        print(
            f"Persistence MAE   : {baseline_mae:.4f}",
            flush=True,
        )

        if baseline_mae > 0:
            mae_improvement = (
                (baseline_mae - rf_mae) / baseline_mae
            ) * 100

            print(
                f"MAE improvement   : {mae_improvement:.2f}%",
                flush=True,
            )

        if rf_mae < baseline_mae and rf_rmse < baseline_rmse:
            print(
                "RESULT: Random Forest outperformed persistence "
                "on both metrics.",
                flush=True,
            )
        elif rf_mae > baseline_mae and rf_rmse > baseline_rmse:
            print(
                "RESULT: Persistence outperformed Random Forest "
                "on both metrics.",
                flush=True,
            )
        else:
            print(
                "RESULT: Mixed performance. Compare both metrics "
                "before choosing a model.",
                flush=True,
            )

        print("VALIDATION_COMPLETE", flush=True)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()

