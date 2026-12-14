"""Kafka consumer that reads weather readings and stores them in PostgreSQL."""

from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import sys
import time
from typing import Any

import psycopg2
from confluent_kafka import Consumer, KafkaError, KafkaException
from dotenv import load_dotenv
from psycopg2.extensions import connection as PgConnection
from psycopg2.extras import Json

load_dotenv()

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("weather-consumer")

INSERT_READING_SQL = """
INSERT INTO weather_readings (
    city,
    country,
    temperature_c,
    feels_like_c,
    temp_min_c,
    temp_max_c,
    humidity,
    pressure_hpa,
    wind_speed_mps,
    wind_deg,
    weather_main,
    weather_description,
    cloudiness_pct,
    recorded_at,
    raw_payload
) VALUES (
    %(city)s,
    %(country)s,
    %(temperature_c)s,
    %(feels_like_c)s,
    %(temp_min_c)s,
    %(temp_max_c)s,
    %(humidity)s,
    %(pressure_hpa)s,
    %(wind_speed_mps)s,
    %(wind_deg)s,
    %(weather_main)s,
    %(weather_description)s,
    %(cloudiness_pct)s,
    %(recorded_at)s,
    %(raw_payload)s
)
ON CONFLICT (city, recorded_at) DO NOTHING;
"""

_running = True


def _handle_shutdown(signum: int, _frame: Any) -> None:
    """Stop the consumer loop cleanly on SIGINT/SIGTERM."""
    global _running
    logger.info("Received signal %s; shutting down consumer...", signum)
    _running = False


def connect_postgres(max_retries: int = 10, retry_delay_s: float = 3.0) -> PgConnection:
    """Establish a PostgreSQL connection with bounded retries on startup."""
    host = os.getenv("POSTGRES_HOST", "localhost")
    port = int(os.getenv("POSTGRES_PORT", "5433"))
    dbname = os.getenv("POSTGRES_DB", "weather_db")
    user = os.getenv("POSTGRES_USER", "weather_user")
    password = os.getenv("POSTGRES_PASSWORD", "weather_pass")

    for attempt in range(1, max_retries + 1):
        try:
            conn = psycopg2.connect(
                host=host,
                port=port,
                dbname=dbname,
                user=user,
                password=password,
            )
            conn.autocommit = False
            logger.info("Connected to PostgreSQL at %s:%s/%s", host, port, dbname)
            return conn
        except psycopg2.OperationalError as exc:
            if attempt == max_retries:
                raise
            logger.warning(
                "PostgreSQL connection attempt %d/%d failed (%s); retrying in %.1fs...",
                attempt,
                max_retries,
                exc,
                retry_delay_s,
            )
            time.sleep(retry_delay_s)

    raise RuntimeError("Unable to connect to PostgreSQL.")


def build_consumer(bootstrap_servers: str, group_id: str, topic: str) -> Consumer:
    """Create and subscribe a Confluent Kafka Consumer with manual offset commits."""
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([topic])
    return consumer


def persist_reading(conn: PgConnection, payload: dict[str, Any]) -> bool:
    """Insert a single weather reading into PostgreSQL; return True if newly inserted."""
    params = {
        "city": payload["city"],
        "country": payload.get("country", "IN"),
        "temperature_c": float(payload["temperature_c"]),
        "feels_like_c": float(payload["feels_like_c"]) if payload.get("feels_like_c") is not None else None,
        "temp_min_c": float(payload["temp_min_c"]) if payload.get("temp_min_c") is not None else None,
        "temp_max_c": float(payload["temp_max_c"]) if payload.get("temp_max_c") is not None else None,
        "humidity": int(payload["humidity"]),
        "pressure_hpa": int(payload["pressure_hpa"]) if payload.get("pressure_hpa") is not None else None,
        "wind_speed_mps": float(payload["wind_speed_mps"]),
        "wind_deg": int(payload["wind_deg"]) if payload.get("wind_deg") is not None else None,
        "weather_main": payload.get("weather_main"),
        "weather_description": payload.get("weather_description"),
        "cloudiness_pct": int(payload["cloudiness_pct"]) if payload.get("cloudiness_pct") is not None else None,
        "recorded_at": payload["recorded_at"],
        "raw_payload": Json(payload.get("raw_payload")) if payload.get("raw_payload") is not None else None,
    }

    with conn.cursor() as cursor:
        cursor.execute(INSERT_READING_SQL, params)
        inserted = cursor.rowcount > 0
    conn.commit()
    return inserted


def main() -> int:
    """Entry point for the weather readings Kafka-to-PostgreSQL consumer."""
    parser = argparse.ArgumentParser(description="Consume weather readings from Kafka into PostgreSQL.")
    parser.add_argument(
        "--max-messages",
        type=int,
        default=0,
        help="Optional limit on number of messages to process before exiting (0 = run continuously).",
    )
    args = parser.parse_args()

    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094")
    topic = os.getenv("KAFKA_TOPIC", "weather-readings")
    group_id = os.getenv("KAFKA_CONSUMER_GROUP", "weather-postgres-consumer")

    signal.signal(signal.SIGINT, _handle_shutdown)
    signal.signal(signal.SIGTERM, _handle_shutdown)

    conn = connect_postgres()
    consumer = build_consumer(bootstrap_servers, group_id, topic)
    logger.info(
        "Started weather consumer (bootstrap_servers=%s, topic=%s, group_id=%s)",
        bootstrap_servers,
        topic,
        group_id,
    )

    processed = 0
    try:
        while _running:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                logger.error("Kafka consumer error: %s", msg.error())
                continue

            try:
                payload = json.loads(msg.value().decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                logger.error(
                    "Skipping malformed JSON at partition=%d offset=%d: %s",
                    msg.partition(),
                    msg.offset(),
                    exc,
                )
                consumer.commit(message=msg, asynchronous=False)
                continue

            try:
                if conn.closed:
                    conn = connect_postgres()
                inserted = persist_reading(conn, payload)
                consumer.commit(message=msg, asynchronous=False)
                processed += 1
                action = "Inserted" if inserted else "Skipped duplicate"
                logger.info(
                    "%s reading for %s (recorded_at=%s, partition=%d, offset=%d)",
                    action,
                    payload.get("city"),
                    payload.get("recorded_at"),
                    msg.partition(),
                    msg.offset(),
                )
            except (KeyError, ValueError, TypeError) as exc:
                conn.rollback()
                logger.error(
                    "Invalid reading schema at partition=%d offset=%d: %s",
                    msg.partition(),
                    msg.offset(),
                    exc,
                )
                consumer.commit(message=msg, asynchronous=False)
            except psycopg2.Error as exc:
                if not conn.closed:
                    conn.rollback()
                logger.error("PostgreSQL error persisting message; will reconnect: %s", exc)
                if not conn.closed:
                    conn.close()
                time.sleep(2)
            except KafkaException as exc:
                logger.error("Failed to commit Kafka offset: %s", exc)

            if args.max_messages > 0 and processed >= args.max_messages:
                logger.info("Reached --max-messages=%d; exiting.", args.max_messages)
                break
    finally:
        consumer.close()
        if not conn.closed:
            conn.close()
        logger.info("Weather consumer stopped (processed=%d).", processed)

    return 0


if __name__ == "__main__":
    sys.exit(main())
