
import os
from datetime import date, datetime
from pathlib import Path

import pyarrow.parquet as pq
from flask import Flask, jsonify, request

from alert_engine import evaluate_predictions
from alert_history import record_new_alerts, get_alert_history

app = Flask(__name__)

PREDICTIONS_PATH = Path(
    os.getenv(
        "PREDICTIONS_PATH",
        "/data/predictions/latest"
    )
)


def convert_values(value):
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    return value


def load_predictions():
    if not PREDICTIONS_PATH.exists():
        raise FileNotFoundError("Prediction directory not found")

    files = list(PREDICTIONS_PATH.glob("*.parquet"))
    if not files:
        raise FileNotFoundError("No Parquet prediction files found")

    table = pq.read_table(str(PREDICTIONS_PATH))
    return [
        {key: convert_values(value) for key, value in row.items()}
        for row in table.to_pylist()
    ]


@app.get("/health")
def health():
    return jsonify({
        "status": "ok",
        "predictions_available": PREDICTIONS_PATH.exists()
    })


@app.get("/api/predictions")
def all_predictions():
    try:
        return jsonify(load_predictions())
    except Exception as error:
        app.logger.exception("Could not load predictions")
        return jsonify({"error": str(error)}), 500


@app.get("/api/predictions/<city>")
def city_prediction(city):
    try:
        rows = load_predictions()
        matches = [
            row for row in rows
            if row.get("city", "").lower() == city.lower()
        ]

        if not matches:
            return jsonify({"error": "City not found"}), 404

        return jsonify(matches)
    except Exception as error:
        app.logger.exception("Could not load city prediction")
        return jsonify({"error": str(error)}), 500


@app.get("/api/alerts")
def all_alerts():
    try:
        predictions = load_predictions()
        alerts = evaluate_predictions(predictions)
        new_alerts = record_new_alerts(alerts)

        fresh_count = sum(
            1 for item in alerts
            if not item.get("stale", False)
            and item.get("severity") != "UNKNOWN"
        )

        stale_count = sum(
            1 for item in alerts
            if item.get("stale", False)
        )

        invalid_count = sum(
            1 for item in alerts
            if item.get("severity") == "UNKNOWN"
        )

        return jsonify({
            "status": "ok",
            "signal_type": "experimental_model_forecast",
            "total_cities": len(alerts),
            "alert_count": sum(
                1 for item in alerts if item["alert"]
            ),
            "fresh_count": fresh_count,
            "stale_count": stale_count,
            "invalid_count": invalid_count,
            "alerts": alerts,

            "new_alert_count": len(new_alerts),
            "new_alerts": new_alerts,
        })

    except Exception as error:
        app.logger.exception("Could not generate alerts")
        return jsonify({"error": str(error)}), 500

@app.route("/api/alerts/history", methods=["GET"])
def alert_history():
    try:
        limit = request.args.get("limit", default=50, type=int)
        history = get_alert_history(limit)

        return jsonify({
            "status": "ok",
            "count": len(history),
            "alerts": history
        })
    except Exception as error:
        return jsonify({
            "status": "error",
            "message": str(error)
        }), 500

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000)
