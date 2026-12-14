"""Kafka producer that fetches real weather readings from OpenWeatherMap API."""

from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import sys
import time
from datetime import datetime, timezone
from typing import Any

import requests
from confluent_kafka import KafkaError, KafkaException, Producer
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("weather-producer")

OPENWEATHER_URL = "https://api.openweathermap.org/data/2.5/weather"
DEFAULT_CITIES = ("Chennai", "Bangalore", "Mumbai", "Delhi", "Hyderabad")

_running = True


def _handle_shutdown(signum: int, _frame: Any) -> None:
    """Stop the polling loop cleanly on SIGINT/SIGTERM."""
    global _running
    logger.info("Received signal %s; shutting down producer...", signum)
    _running = False


def parse_cities(raw_cities: str | None) -> list[str]:
    """Parse comma-separated city names from environment configuration."""
    if not raw_cities:
        return list(DEFAULT_CITIES)
    cities = [city.strip() for city in raw_cities.split(",") if city.strip()]
    return cities or list(DEFAULT_CITIES)


def fetch_city_weather(city: str, api_key: str, session: requests.Session) -> dict[str, Any]:
    """Fetch current weather data for a single Indian city from OpenWeatherMap."""
    response = session.get(
        OPENWEATHER_URL,
        params={"q": f"{city},IN", "appid": api_key, "units": "metric"},
        timeout=15,
    )
    response.raise_for_status()
    payload = response.json()

    weather_items = payload.get("weather") or [{}]
    weather_info = weather_items[0]
    main_info = payload["main"]
    wind_info = payload.get("wind", {})
    clouds_info = payload.get("clouds", {})
    sys_info = payload.get("sys", {})

    recorded_dt = datetime.fromtimestamp(int(payload["dt"]), tz=timezone.utc)
    reading = {
        "city": city,
        "country": sys_info.get("country", "IN"),
        "temperature_c": float(main_info["temp"]),
        "feels_like_c": float(main_info["feels_like"]),
        "temp_min_c": float(main_info["temp_min"]),
        "temp_max_c": float(main_info["temp_max"]),
        "humidity": int(main_info["humidity"]),
        "pressure_hpa": int(main_info["pressure"]),
        "wind_speed_mps": float(wind_info.get("speed", 0.0)),
        "wind_deg": int(wind_info["deg"]) if wind_info.get("deg") is not None else None,
        "weather_main": weather_info.get("main"),
        "weather_description": weather_info.get("description"),
        "cloudiness_pct": int(clouds_info["all"]) if clouds_info.get("all") is not None else None,
        "recorded_at": recorded_dt.isoformat(),
        "raw_payload": payload,
    }
    logger.info(
        "OpenWeatherMap API HTTP %d for %s: temp=%.2fC, humidity=%d%%, wind=%.2fm/s, condition=%s (%s), recorded_at=%s",
        response.status_code,
        city,
        reading["temperature_c"],
        reading["humidity"],
        reading["wind_speed_mps"],
        reading["weather_main"],
        reading["weather_description"],
        reading["recorded_at"],
    )
    return reading


def build_producer(bootstrap_servers: str) -> Producer:
    """Create a configured Confluent Kafka Producer with idempotent delivery."""
    return Producer(
        {
            "bootstrap.servers": bootstrap_servers,
            "acks": "all",
            "enable.idempotence": True,
            "retries": 5,
            "retry.backoff.ms": 500,
        }
    )


def _delivery_callback(err: KafkaError | None, msg: Any) -> None:
    """Log delivery outcome for each produced Kafka message."""
    if err is not None:
        logger.error("Failed to deliver message to %s: %s", msg.topic(), err)
    else:
        key = msg.key().decode("utf-8") if msg.key() else "unknown"
        logger.info(
            "Delivered reading for %s -> topic=%s partition=%d offset=%d",
            key,
            msg.topic(),
            msg.partition(),
            msg.offset(),
        )


def produce_batch(
    producer: Producer,
    topic: str,
    cities: list[str],
    api_key: str,
    session: requests.Session,
) -> int:
    """Fetch weather for all configured cities and publish each reading to Kafka."""
    confirmed_count = 0

    def _on_delivery(err: KafkaError | None, msg: Any) -> None:
        nonlocal confirmed_count
        _delivery_callback(err, msg)
        if err is None:
            confirmed_count += 1

    for city in cities:
        if not _running:
            break
        try:
            reading = fetch_city_weather(city, api_key, session)
            producer.produce(
                topic=topic,
                key=city.encode("utf-8"),
                value=json.dumps(reading).encode("utf-8"),
                on_delivery=_on_delivery,
            )
            producer.poll(0)
        except requests.HTTPError as exc:
            status = exc.response.status_code if exc.response is not None else "unknown"
            body = exc.response.text if exc.response is not None else str(exc)
            logger.error("OpenWeatherMap HTTP error (%s) for %s: %s", status, city, body)
        except (requests.RequestException, KeyError, ValueError) as exc:
            logger.error("Error fetching/parsing weather for %s: %s", city, exc)
        except KafkaException as exc:
            logger.error("Kafka error producing reading for %s: %s", city, exc)

    remaining = producer.flush(timeout=15)
    if remaining > 0:
        logger.warning("%d Kafka message(s) were not confirmed before flush timeout.", remaining)
    return confirmed_count


def main() -> int:
    """Entry point for the OpenWeatherMap Kafka producer."""
    parser = argparse.ArgumentParser(description="Fetch live OpenWeatherMap readings into Kafka.")
    parser.add_argument(
        "--once",
        action="store_true",
        help="Fetch and publish one batch for all cities, then exit.",
    )
    args = parser.parse_args()

    api_key = os.getenv("OPENWEATHER_API_KEY", "").strip()
    if not api_key or api_key == "your_openweathermap_api_key_here":
        logger.error(
            "OPENWEATHER_API_KEY is missing or unset. Set a valid OpenWeatherMap API key in .env or the environment."
        )
        return 1

    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094")
    topic = os.getenv("KAFKA_TOPIC", "weather-readings")
    interval_seconds = int(os.getenv("FETCH_INTERVAL_SECONDS", "300"))
    cities = parse_cities(os.getenv("CITIES"))

    signal.signal(signal.SIGINT, _handle_shutdown)
    signal.signal(signal.SIGTERM, _handle_shutdown)

    logger.info(
        "Starting weather producer (bootstrap_servers=%s, topic=%s, cities=%s, interval=%ss)",
        bootstrap_servers,
        topic,
        cities,
        interval_seconds,
    )

    exit_code = 0
    producer = build_producer(bootstrap_servers)
    with requests.Session() as session:
        while _running:
            count = produce_batch(producer, topic, cities, api_key, session)
            logger.info("Published %d/%d city weather readings.", count, len(cities))
            if args.once:
                if count == 0:
                    exit_code = 1
                break
            if not _running:
                break

            slept = 0
            while _running and slept < interval_seconds:
                time.sleep(min(1, interval_seconds - slept))
                slept += 1

    producer.flush(timeout=10)
    logger.info("Weather producer stopped.")
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
