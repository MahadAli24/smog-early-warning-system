
import logging
import os
import sqlite3
import time
import json
from datetime import date, datetime, timedelta, timezone

import requests
from confluent_kafka import Producer

KAFKA_BROKER = "kafka:19092"
TOPIC = "smog-ews-air-quality"
DATABASE_PATH = "/app/state/checkpoints.sqlite3"

DAYS_TO_FETCH = 60
ERA5_DELAY_DAYS = 5

AIR_QUALITY_URL = (
    "https://air-quality-api.open-meteo.com/v1/air-quality"
)
WEATHER_URL = "https://archive-api.open-meteo.com/v1/archive"

CITIES = {
    "Lahore": {"latitude": 31.5204, "longitude": 74.3587},
    "Karachi": {"latitude": 24.8607, "longitude": 67.0011},
    "Islamabad": {"latitude": 33.6844, "longitude": 73.0479},
    "Faisalabad": {"latitude": 31.4504, "longitude": 73.1350},
    "Peshawar": {"latitude": 34.0151, "longitude": 71.5249},
}

AIR_VARIABLES = [
    "pm2_5", "pm10", "carbon_monoxide",
    "nitrogen_dioxide", "sulphur_dioxide",
    "ozone", "us_aqi",
]

WEATHER_VARIABLES = [
    "temperature_2m", "relative_humidity_2m",
    "precipitation", "wind_speed_10m",
    "wind_direction_10m", "surface_pressure",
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


def fetch_api_data(url, latitude, longitude, variables,
                   start_date, end_date):
    params = {
        "latitude": latitude,
        "longitude": longitude,
        "hourly": ",".join(variables),
        "start_date": start_date,
        "end_date": end_date,
        "timezone": "UTC",
    }

    for attempt in range(1, 6):
        try:
            response = requests.get(
                url, params=params, timeout=90
            )
            response.raise_for_status()

            data = response.json()

            if data.get("error"):
                raise RuntimeError(
                    data.get("reason", "API error")
                )

            if "hourly" not in data:
                raise ValueError(
                    "API response has no hourly data"
                )

            return data["hourly"]

        except (requests.RequestException, ValueError,
                RuntimeError) as error:
            logging.warning(
                "API attempt %s/5 failed: %s",
                attempt, error
            )

            if attempt == 5:
                raise

            time.sleep(attempt * 5)


def collect_city_records(city, coordinates,
                         start_date, end_date):
    latitude = coordinates["latitude"]
    longitude = coordinates["longitude"]

    logging.info("Fetching historical data for %s", city)

    air_data = fetch_api_data(
        AIR_QUALITY_URL,
        latitude,
        longitude,
        AIR_VARIABLES,
        start_date,
        end_date,
    )

    weather_data = fetch_api_data(
        WEATHER_URL,
        latitude,
        longitude,
        WEATHER_VARIABLES,
        start_date,
        end_date,
    )

    air_times = air_data["time"]
    weather_times = weather_data["time"]

    weather_index = {
        timestamp: index
        for index, timestamp in enumerate(weather_times)
    }

    fetched_at = datetime.now(timezone.utc).isoformat()
    records = []

    for air_index, timestamp in enumerate(air_times):
        if timestamp not in weather_index:
            continue

        weather_position = weather_index[timestamp]

        air_quality = {
            variable: air_data.get(
                variable, [None] * len(air_times)
            )[air_index]
            for variable in AIR_VARIABLES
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
            "data_type": "historical",
            "air_quality_source": "Open-Meteo Air Quality API",
            "weather_source": "Open-Meteo Historical Weather API (ERA5)",
            "air_quality": air_quality,
            "weather": weather,
        })

    return records


def delivery_callback(connection, city, observed_at):
    def callback(error, message):
        if error:
            logging.error(
                "Delivery failed: %s %s: %s",
                city, observed_at, error
            )
            return

        connection.execute("""
            UPDATE published_records
            SET status = 'sent'
            WHERE city = ? AND observed_at = ?
        """, (city, observed_at))

        connection.commit()

    return callback


def publish_records(producer, connection, records):
    new_count = 0

    for record in records:
        payload = json.dumps(record, allow_nan=False)

        cursor = connection.execute("""
            INSERT OR IGNORE INTO published_records
            (city, observed_at, payload, status)
            VALUES (?, ?, ?, 'pending')
        """, (
            record["city"],
            record["observed_at"],
            payload,
        ))

        if cursor.rowcount == 1:
            new_count += 1

        connection.commit()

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
                    callback=delivery_callback(
                        connection, city, observed_at
                    ),
                )
                break

            except BufferError:
                producer.poll(1)

    remaining = producer.flush(timeout=120)

    if remaining:
        raise RuntimeError(
            f"{remaining} Kafka messages remain undelivered"
        )

    pending = connection.execute("""
        SELECT COUNT(*)
        FROM published_records
        WHERE status = 'pending'
    """).fetchone()[0]

    if pending:
        raise RuntimeError(
            f"{pending} records are still pending"
        )

    return new_count


def main():
    today_utc = datetime.now(timezone.utc).date()

    # Exclude the latest five days because ERA5
    # reanalysis data is not immediately available.
    end_day = today_utc - timedelta(days=ERA5_DELAY_DAYS)

    # Exactly 60 completed calendar days.
    start_day = end_day - timedelta(days=DAYS_TO_FETCH - 1)

    start_date = start_day.isoformat()
    end_date = end_day.isoformat()

    logging.info("Historical backfill starting")
    logging.info("Date range: %s to %s", start_date, end_date)
    logging.info("Target: %s days across %s cities",
                 DAYS_TO_FETCH, len(CITIES))
    logging.info("Kafka topic: %s", TOPIC)

    connection = connect_database()

    producer = Producer({
        "bootstrap.servers": KAFKA_BROKER
    })

    total_new = 0

    try:
        for city, coordinates in CITIES.items():
            try:
                records = collect_city_records(
                    city, coordinates, start_date, end_date
                )

                new_count = publish_records(
                    producer, connection, records
                )

                total_new += new_count

                logging.info(
                    "%s completed: %s matched hourly records, "
                    "%s new records published",
                    city, len(records), new_count
                )

            except Exception:
                logging.exception(
                    "Backfill failed for %s", city
                )
                raise

        logging.info(
            "Historical backfill completed successfully"
        )
        logging.info(
            "Total new records published: %s", total_new
        )

    finally:
        producer.flush(timeout=10)
        connection.close()


if __name__ == "__main__":
    main()
