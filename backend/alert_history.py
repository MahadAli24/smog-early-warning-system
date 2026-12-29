import os
import sqlite3
from datetime import datetime, timezone
from pathlib import Path


def get_db_path():
    return os.getenv(
        "ALERT_HISTORY_DB",
        "/var/lib/smog-ews/alerts.db"
    )


def record_new_alerts(alerts):
    db_path = Path(get_db_path())
    db_path.parent.mkdir(parents=True, exist_ok=True)

    new_alerts = []

    with sqlite3.connect(db_path) as connection:
        connection.execute("""
            CREATE TABLE IF NOT EXISTS alerts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                city TEXT NOT NULL,
                forecast_for TEXT NOT NULL,
                severity TEXT NOT NULL,
                model_name TEXT NOT NULL,
                predicted_pm25 REAL NOT NULL,
                generated_at TEXT,
                detected_at TEXT NOT NULL,
                UNIQUE(city, forecast_for, severity, model_name)
            )
        """)

        for alert in alerts:
            if not alert.get("alert") or alert.get("stale"):
                continue

            if alert.get("severity") not in {
                "ELEVATED", "HIGH", "VERY_HIGH"
            }:
                continue

            detected_at = datetime.now(timezone.utc).isoformat()

            values = (
                alert.get("city"),
                alert.get("forecast_for"),
                alert.get("severity"),
                alert.get("model", "unknown"),
                float(alert["predicted_pm25"]),
                alert.get("generated_at"),
                detected_at,
            )

            cursor = connection.execute("""
                INSERT OR IGNORE INTO alerts (
                    city, forecast_for, severity, model_name,
                    predicted_pm25, generated_at, detected_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?)
            """, values)

            if cursor.rowcount == 1:
                new_alerts.append({
                    "city": values[0],
                    "forecast_for": values[1],
                    "severity": values[2],
                    "model": values[3],
                    "predicted_pm25": values[4],
                    "generated_at": values[5],
                    "detected_at": values[6],
                })

    return new_alerts


def get_alert_history(limit=50):
    limit = max(1, min(int(limit), 100))
    db_path = Path(get_db_path())

    if not db_path.exists():
        return []

    with sqlite3.connect(db_path) as connection:
        connection.row_factory = sqlite3.Row

        rows = connection.execute("""
            SELECT *
            FROM alerts
            ORDER BY id DESC
            LIMIT ?
        """, (limit,)).fetchall()

    return [dict(row) for row in rows]