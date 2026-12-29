
import math
import os
from datetime import datetime, timezone


def get_thresholds():
    """Load provisional PM2.5 thresholds."""
    thresholds = {
        "elevated": float(os.getenv("ALERT_PM25_ELEVATED", "15")),
        "high": float(os.getenv("ALERT_PM25_HIGH", "35")),
        "very_high": float(os.getenv("ALERT_PM25_VERY_HIGH", "55")),
    }

    values = list(thresholds.values())

    if not all(math.isfinite(v) and v > 0 for v in values):
        raise ValueError("Alert thresholds must be positive finite numbers")

    if values != sorted(values) or len(set(values)) != len(values):
        raise ValueError("Alert thresholds must be strictly increasing")

    return thresholds


def parse_timestamp(value):
    """Parse an ISO timestamp. Naive timestamps are assumed to be UTC."""
    if not value:
        return None

    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))

        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)

        return parsed.astimezone(timezone.utc)

    except (TypeError, ValueError):
        return None


def mark_stale(result, reason):
    result.update({
        "severity": "STALE",
        "alert": False,
        "stale": True,
        "alert_message": f"Forecast unavailable for active alerts: {reason}",
        "signal_type": "experimental_model_forecast",
    })
    return result


def evaluate_prediction(prediction, now=None):
    """Evaluate one city's forecast, including freshness."""
    result = dict(prediction)
    city = prediction.get("city", "Unknown")

    now = now or datetime.now(timezone.utc)

    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)

    now = now.astimezone(timezone.utc)

    generated_at = parse_timestamp(prediction.get("generated_at"))
    forecast_for = parse_timestamp(prediction.get("forecast_for"))

    if generated_at is None or forecast_for is None:
        return mark_stale(result, "Missing or invalid forecast timestamps.")

    max_age = float(os.getenv("ALERT_MAX_FORECAST_AGE_HOURS", "12"))

    if not math.isfinite(max_age) or max_age <= 0:
        raise ValueError("Maximum forecast age must be positive and finite")

    age_hours = (now - generated_at).total_seconds() / 3600

    if age_hours < 0:
        return mark_stale(result, "Forecast generation time is in the future.")

    if age_hours > max_age:
        return mark_stale(result, "Forecast is older than the allowed age.")

    if forecast_for <= now:
        return mark_stale(result, "Forecast target time has already passed.")

    raw_value = prediction.get("predicted_pm25")

    try:
        predicted_pm25 = float(raw_value)

        if not math.isfinite(predicted_pm25):
            raise ValueError

    except (TypeError, ValueError):
        result.update({
            "severity": "UNKNOWN",
            "alert": False,
            "stale": False,
            "alert_message": "A valid PM2.5 forecast is unavailable.",
        })
        return result

    thresholds = get_thresholds()

    if predicted_pm25 >= thresholds["very_high"]:
        severity = "VERY_HIGH"
    elif predicted_pm25 >= thresholds["high"]:
        severity = "HIGH"
    elif predicted_pm25 >= thresholds["elevated"]:
        severity = "ELEVATED"
    else:
        severity = "NORMAL"

    result.update({
        "severity": severity,
        "alert": severity != "NORMAL",
        "stale": False,
        "alert_message": (
            f"{severity.replace('_', ' ').title()} experimental "
            f"PM2.5 forecast signal for {city}."
            if severity != "NORMAL"
            else f"No elevated experimental signal for {city}."
        ),
        "alert_thresholds": thresholds,
        "signal_type": "experimental_model_forecast",
    })

    return result


def evaluate_predictions(predictions, now=None):
    """Evaluate forecasts for all available cities."""
    return [
        evaluate_prediction(prediction, now=now)
        for prediction in predictions
    ]
