from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import RandomForestRegressor
from pyspark.ml.evaluation import RegressionEvaluator


# ============================================================
# CONFIGURATION
# ============================================================

APP_NAME = "SmogEWS-PM25-Model-Training"

INPUT_PATH = "hdfs://namenode:8020/smog-ews/cleaned-data"

# Keep model output on the mounted Spark data volume.
MODEL_OUTPUT_PATH = "file:///opt/spark-data/models/pm25-random-forest"

LABEL_HORIZON_HOURS = 6

TEST_FRACTION = 0.20
RANDOM_SEED = 42

FEATURE_COLUMNS = [
    "current_pm25",
    "current_pm10",
    "current_aqi",
    "temperature",
    "relative_humidity",
    "wind_speed",
    "wind_direction",
    "precipitation",
]


# ============================================================
# HELPER: FIND A NUMERIC VALUE IN A NESTED STRUCT
# ============================================================

def find_numeric_column(df, candidates):
    """
    Find the first existing numeric column from a list of
    possible nested or top-level column names.
    """

    available = set(df.columns)

    for candidate in candidates:
        if candidate in available:
            return F.col(candidate).cast(DoubleType())

    raise ValueError(
        "Could not find any of these columns: "
        + ", ".join(candidates)
    )


def find_nested_numeric_column(df, struct_name, candidates):
    """
    Find a numeric field inside a nested struct.
    """

    if struct_name not in df.columns:
        raise ValueError(
            f"Required nested struct '{struct_name}' is missing."
        )

    nested_fields = {
        field.name
        for field in df.schema[struct_name].dataType.fields
    }

    for candidate in candidates:
        if candidate in nested_fields:
            return F.col(
                f"{struct_name}.{candidate}"
            ).cast(DoubleType())

    raise ValueError(
        f"Could not find any of {candidates} "
        f"inside {struct_name}."
    )


# ============================================================
# START SPARK
# ============================================================

spark = (
    SparkSession.builder
    .appName(APP_NAME)
    .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


try:

    # ========================================================
    # 1. READ CLEANED DATA
    # ========================================================

    print("\nReading cleaned data:", INPUT_PATH)

    df = spark.read.parquet(INPUT_PATH)

    print("\nInput schema:")
    df.printSchema()

    print("\nTotal input records:", df.count())


    # ========================================================
    # 2. EXTRACT FEATURES
    # ========================================================

    # Air-quality measurements are stored in the nested
    # air_quality struct.

    current_pm25 = find_nested_numeric_column(
        df,
        "air_quality",
        ["pm2_5", "pm25", "pm2_5_value"]
    )

    current_pm10 = find_nested_numeric_column(
        df,
        "air_quality",
        ["pm10"]
    )

    current_aqi = find_nested_numeric_column(
        df,
        "air_quality",
        ["us_aqi", "aqi"]
    )

    # Weather measurements are stored in the nested weather
    # struct.

    temperature = find_nested_numeric_column(
        df,
        "weather",
        ["temperature_2m", "temperature"]
    )

    relative_humidity = find_nested_numeric_column(
        df,
        "weather",
        ["relative_humidity_2m", "relative_humidity"]
    )

    wind_speed = find_nested_numeric_column(
        df,
        "weather",
        ["wind_speed_10m", "wind_speed"]
    )

    wind_direction = find_nested_numeric_column(
        df,
        "weather",
        ["wind_direction_10m", "wind_direction"]
    )

    precipitation = find_nested_numeric_column(
        df,
        "weather",
        ["precipitation"]
    )

    features = df.select(
        F.col("city"),
        F.to_timestamp(
            F.col("observed_timestamp")
        ).alias("feature_timestamp"),

        current_pm25.alias("current_pm25"),
        current_pm10.alias("current_pm10"),
        current_aqi.alias("current_aqi"),

        temperature.alias("temperature"),
        relative_humidity.alias("relative_humidity"),
        wind_speed.alias("wind_speed"),
        wind_direction.alias("wind_direction"),
        precipitation.alias("precipitation"),
    )

    # Remove rows with missing values in required fields.

    features = features.dropna(
        subset=["city", "feature_timestamp"] + FEATURE_COLUMNS
    )

    print("\nValid feature records:", features.count())


    # ========================================================
    # 3. CREATE SIX-HOUR FUTURE LABEL
    # ========================================================

    print(
        f"\nCreating PM2.5 labels "
        f"{LABEL_HORIZON_HOURS} hours into the future..."
    )

    future = features.select(
        F.col("city").alias("future_city"),

        (
            F.col("feature_timestamp")
            - F.expr(f"INTERVAL {LABEL_HORIZON_HOURS} HOURS")
        ).alias("target_feature_timestamp"),

        F.col("current_pm25").alias("label")
    )

    current = features.alias("current")
    future = future.alias("future")

    # IMPORTANT:
    # Select current.* and only future.label.
    # This prevents duplicate feature_timestamp columns.

    labelled = (
        current.join(
            future,
            (
                F.col("current.city")
                == F.col("future.future_city")
            )
            &
            (
                F.col("current.feature_timestamp")
                == F.col("future.target_feature_timestamp")
            ),
            "inner"
        )
        .select(
            "current.*",
            F.col("future.label").alias("label")
        )
    )

    # Keep only valid future PM2.5 labels.

    labelled = labelled.filter(
        F.col("label").isNotNull()
        & (F.col("label") >= 0)
        & (F.col("label") <= 1000)
    )

    print(
        "\nValid six-hour training pairs:",
        labelled.count()
    )


    # ========================================================
    # 4. CHECK TRAINING DATA
    # ========================================================

    if labelled.count() < 100:
        raise ValueError(
            "Not enough valid training records. "
            "At least 100 records are required."
        )

    print("\nTraining data sample:")

    labelled.select(
        "city",
        "feature_timestamp",
        "current_pm25",
        "label"
    ).show(10, truncate=False)

    print("\nLabel statistics:")

    labelled.select(
        F.min("label").alias("minimum_pm25"),
        F.max("label").alias("maximum_pm25"),
        F.avg("label").alias("average_pm25")
    ).show()


    # ========================================================
    # 5. TIME-BASED TRAIN / TEST SPLIT
    # ========================================================

    print("\nCreating time-based training and testing sets...")

    cutoff_values = labelled.select(
        F.col("feature_timestamp").cast("long").alias("timestamp_epoch")
    ).approxQuantile(
        "timestamp_epoch",
        [1.0 - TEST_FRACTION],
        0.01
    )

    if not cutoff_values:
        raise ValueError(
            "Could not calculate the training/testing cutoff."
        )

    # approxQuantile returns a list of quantile values.
    # Handle both a numeric value and a nested result safely.

    cutoff_timestamp = cutoff_values[0]

    if isinstance(cutoff_timestamp, (list, tuple)):
        cutoff_timestamp = cutoff_timestamp[0]

    if cutoff_timestamp is None:
        raise ValueError("Training/testing cutoff is None.")

    cutoff_timestamp = float(cutoff_timestamp)

    cutoff = F.to_timestamp(
        F.lit(cutoff_timestamp).cast("long")
    )

    train_df = labelled.filter(
        F.col("feature_timestamp") < cutoff
    )

    test_df = labelled.filter(
        F.col("feature_timestamp") >= cutoff
    )

    train_count = train_df.count()
    test_count = test_df.count()

    print("\nTraining records:", train_count)
    print("Testing records:", test_count)

    if train_count == 0 or test_count == 0:
        raise ValueError(
            "Training or testing dataset is empty. "
            "Check the timestamps and data distribution."
        )


    # ========================================================
    # 6. ASSEMBLE FEATURES
    # ========================================================

    print("\nAssembling ML features...")

    assembler = VectorAssembler(
        inputCols=FEATURE_COLUMNS,
        outputCol="features",
        handleInvalid="skip"
    )


    # ========================================================
    # 7. RANDOM FOREST REGRESSION MODEL
    # ========================================================

    print("\nConfiguring Random Forest Regressor...")

    random_forest = RandomForestRegressor(
        featuresCol="features",
        labelCol="label",
        predictionCol="prediction",
        numTrees=50,
        maxDepth=8,
        seed=RANDOM_SEED
    )

    pipeline = Pipeline(
        stages=[
            assembler,
            random_forest
        ]
    )


    # ========================================================
    # 8. TRAIN MODEL
    # ========================================================

    print("\nStarting model training...")

    model = pipeline.fit(train_df)

    print("\nModel training completed successfully.")


    # ========================================================
    # 9. EVALUATE MODEL
    # ========================================================

    print("\nGenerating predictions...")

    predictions = model.transform(test_df)

    print("\nPrediction sample:")

    predictions.select(
        "city",
        "feature_timestamp",
        "label",
        "prediction"
    ).show(20, truncate=False)

    rmse_evaluator = RegressionEvaluator(
        labelCol="label",
        predictionCol="prediction",
        metricName="rmse"
    )

    mae_evaluator = RegressionEvaluator(
        labelCol="label",
        predictionCol="prediction",
        metricName="mae"
    )

    r2_evaluator = RegressionEvaluator(
        labelCol="label",
        predictionCol="prediction",
        metricName="r2"
    )

    rmse = rmse_evaluator.evaluate(predictions)
    mae = mae_evaluator.evaluate(predictions)
    r2 = r2_evaluator.evaluate(predictions)

    print("\n===================================")
    print("       MODEL EVALUATION")
    print("===================================")

    print(f"RMSE: {rmse:.4f}")
    print(f"MAE : {mae:.4f}")
    print(f"R2  : {r2:.4f}")

    print("===================================")


    # ========================================================
    # 10. SAVE TRAINED MODEL
    # ========================================================

    print("\nSaving trained model...")

    model.write().overwrite().save(
        MODEL_OUTPUT_PATH
    )

    print("\nModel saved successfully:")
    print(MODEL_OUTPUT_PATH)

    print("\n===================================")
    print("       TRAINING COMPLETE")
    print("===================================")


finally:

    spark.stop()