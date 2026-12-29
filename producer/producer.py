
import json
import logging
import os
import sqlite3
import time
from datetime import datetime, timezone

import requests
from confluent_kafka import Producer

KAFKA_BROKER = "kafka:19092"
TOPIC = "smog-ews-air-quality"
POLL_INTERVAL_SECONDS = 15 * 60

AIR_QUALITY_URL = "https://air-quality-api.open-meteo.com/v1/air-quality"
WEATHER_URL = "https://api.open-meteo.com/v1/forecast"

DATABASE_PATH = "/app/state/checkpoints.sqlite3"

CITIES = {
    "Lahore": {"latitude": 31.5204, "longitude": 74.3587},
    "Karachi": {"latitude": 24.8607, "longitude": 67.0011},
    "Islamabad": {"latitude": 33.6844, "longitude": 73.0479},
    "Faisalabad": {"latitude": 31.4504, "longitude": 73.1350},
    "Peshawar": {"latitude": 34.0151, "longitude": 71.5249},
}

AIR_QUALITY_VARIABLES = [
    "pm2_5", "pm10", "carbon_monoxide", "nitrogen_dioxide",
    "sulphur_dioxide", "ozone", "us_aqi",
]

WEATHER_VARIABLES = [
    "temperature_2m", "relative_humidity_2m", "precipitation",
    "wind_speed_10m", "wind_direction_10m", "surface_pressure",
]

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)


def connect_database():
    os.makedirs(os.path.dirname(DATABASE_PATH), exist_ok=True)

    connection = sqlite3.connect(DATABASE_PATH, timeout=30)
    connection.execute("PRAGMA busy_timeout = 30000")

    connection.execute("""
        CREATE TABLE IF NOT EXISTS published_records (
            city TEXT NOT NULL,
            observed_at TEXT NOT NULL,
            payload TEXT NOT NULL,
            status TEXT NOT NULL,
            PRIMARY KEY (city, observed_at)
        )
    """)

    connection.commit()
    return connection


def fetch_hourly_data(url, latitude, longitude, variables):
    params = {
        "latitude": latitude,
        "longitude": longitude,
        "hourly": ",".join(variables),
        "past_days": 1,
        "forecast_days": 1,
        "timezone": "UTC",
    }

    response = requests.get(url, params=params, timeout=30)
    response.raise_for_status()

    data = response.json()

    if data.get("error"):
        raise RuntimeError(data.get("reason", "Open-Meteo API error"))

    if "hourly" not in data:
        raise ValueError("API response does not contain hourly data")

    return data["hourly"]


def collect_city_records(city, coordinates):
    latitude = coordinates["latitude"]
    longitude = coordinates["longitude"]

    air_data = fetch_hourly_data(
        AIR_QUALITY_URL, latitude, longitude, AIR_QUALITY_VARIABLES
    )

    weather_data = fetch_hourly_data(
        WEATHER_URL, latitude, longitude, WEATHER_VARIABLES
    )

    air_times = air_data["time"]
    weather_times = weather_data["time"]

    weather_index = {
        timestamp: index
        for index, timestamp in enumerate(weather_times)
    }

    current_time = datetime.now(timezone.utc).replace(tzinfo=None)
    fetched_at = datetime.now(timezone.utc).isoformat()

    records = []

    for air_index, timestamp in enumerate(air_times):
        observed_time = datetime.fromisoformat(timestamp)

        if observed_time > current_time:
            continue

        if timestamp not in weather_index:
            continue

        weather_position = weather_index[timestamp]

        air_quality = {
            variable: air_data.get(
                variable, [None] * len(air_times)
            )[air_index]
            for variable in AIR_QUALITY_VARIABLES
        }

        weather = {
            variable: weather_data.get(
                variable, [None] * len(weather_times)
            )[weather_position]
            for variable in WEATHER_VARIABLES
        }

        records.append({
            "schema_version": "1.0",
            "source": "Open-Meteo",
            "city": city,
            "latitude": latitude,
            "longitude": longitude,
            "observed_at": timestamp,
            "fetched_at": fetched_at,
            "air_quality": air_quality,
            "weather": weather,
        })

    return records


def save_pending_record(connection, record):
    payload = json.dumps(record, allow_nan=False)

    connection.execute("""
        INSERT OR IGNORE INTO published_records
        (city, observed_at, payload, status)
        VALUES (?, ?, ?, 'pending')
    """, (
        record["city"],
        record["observed_at"],
        payload,
    ))

    connection.commit()


def mark_as_sent(connection, city, observed_at):
    connection.execute("""
        UPDATE published_records
        SET status = 'sent'
        WHERE city = ? AND observed_at = ?
    """, (city, observed_at))

    connection.commit()


def delivery_report(connection, city, observed_at):
    def callback(error, message):
        if error is not None:
            logging.error(
                "Delivery failed for %s %s: %s",
                city, observed_at, error
            )
            return

        mark_as_sent(connection, city, observed_at)

        logging.info(
            "Delivered city=%s topic=%s partition=%s offset=%s",
            city,
            message.topic(),
            message.partition(),
            message.offset(),
        )

    return callback


def publish_pending_records(producer, connection):
    rows = connection.execute("""
        SELECT city, observed_at, payload
        FROM published_records
        WHERE status = 'pending'
        ORDER BY observed_at, city
    """).fetchall()

    for city, observed_at, payload in rows:
        while True:
            try:
                producer.produce(
                    topic=TOPIC,
                    key=f"{city}:{observed_at}",
                    value=payload,
                    callback=delivery_report(
                        connection, city, observed_at
                    ),
                )
                break

            except BufferError:
                producer.poll(1)

    remaining = producer.flush(timeout=60)

    if remaining:
        logging.warning(
            "%s message(s) remain undelivered", remaining
        )

    pending_count = connection.execute("""
        SELECT COUNT(*)
        FROM published_records
        WHERE status = 'pending'
    """).fetchone()[0]

    logging.info("Pending messages remaining: %s", pending_count)


def main():
    connection = connect_database()

    producer = Producer({
        "bootstrap.servers": KAFKA_BROKER
    })

    logging.info("Smog-EWS Open-Meteo producer starting")
    logging.info("Kafka broker: %s", KAFKA_BROKER)
    logging.info("Kafka topic: %s", TOPIC)
    logging.info("Persistent database: %s", DATABASE_PATH)

    try:
        while True:
            cycle_start = time.monotonic()
            new_records = 0

            for city, coordinates in CITIES.items():
                try:
                    records = collect_city_records(city, coordinates)

                    for record in records:
                        before = connection.total_changes

                        save_pending_record(connection, record)

                        if connection.total_changes > before:
                            new_records += 1

                    logging.info(
                        "%s: collected %s hourly records",
                        city, len(records)
                    )

                except Exception:
                    logging.exception(
                        "Failed to collect data for %s", city
                    )

            publish_pending_records(producer, connection)

            logging.info(
                "Collection cycle finished. New records: %s",
                new_records
            )

            elapsed = time.monotonic() - cycle_start
            sleep_seconds = max(
                0, POLL_INTERVAL_SECONDS - elapsed
            )

            logging.info(
                "Next collection cycle in %.1f minutes",
                sleep_seconds / 60
            )

            time.sleep(sleep_seconds)

    finally:
        producer.flush(timeout=10)
        connection.close()


if __name__ == "__main__":
    main()
