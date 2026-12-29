
import json
import os
import sqlite3

from confluent_kafka import Consumer, TopicPartition

KAFKA_BROKER = "kafka:19092"
TOPIC = "smog-ews-air-quality"
DATABASE_PATH = "/app/state/checkpoints.sqlite3"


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


def main():
    connection = connect_database()

    consumer = Consumer({
        "bootstrap.servers": KAFKA_BROKER,
        "group.id": "smog-ews-dedupe-bootstrap",
        "enable.auto.commit": False,
        "enable.partition.eof": True,
    })

    scanned = 0
    imported = 0

    try:
        metadata = consumer.list_topics(
            topic=TOPIC, timeout=15
        )

        topic_metadata = metadata.topics.get(TOPIC)

        if topic_metadata is None or topic_metadata.error:
            raise RuntimeError(
                f"Could not find Kafka topic: {TOPIC}"
            )

        for partition_id in sorted(topic_metadata.partitions):
            low, high = consumer.get_watermark_offsets(
                TopicPartition(TOPIC, partition_id),
                timeout=15,
            )

            print(
                f"Scanning partition {partition_id}: "
                f"offsets {low} to {high}"
            )

            if low == high:
                continue

            next_offset = low

            consumer.assign([
                TopicPartition(TOPIC, partition_id, low)
            ])

            while next_offset < high:
                message = consumer.poll(1.0)

                if message is None:
                    continue

                if message.error():
                    if message.error().code() == -191:
                        continue
                    raise RuntimeError(str(message.error()))

                next_offset = message.offset() + 1
                scanned += 1

                record = json.loads(
                    message.value().decode("utf-8")
                )

                city = record["city"]
                observed_at = record["observed_at"]
                payload = message.value().decode("utf-8")

                cursor = connection.execute("""
                    INSERT OR IGNORE INTO published_records
                    (city, observed_at, payload, status)
                    VALUES (?, ?, ?, 'sent')
                """, (city, observed_at, payload))

                if cursor.rowcount == 1:
                    imported += 1

                if scanned % 100 == 0:
                    connection.commit()

            connection.commit()

        print(f"Messages scanned: {scanned}")
        print(f"New checkpoint entries imported: {imported}")

        total = connection.execute("""
            SELECT COUNT(*)
            FROM published_records
            WHERE status = 'sent'
        """).fetchone()[0]

        print(f"Total sent records in checkpoint: {total}")

    finally:
        consumer.close()
        connection.close()


if __name__ == "__main__":
    main()
