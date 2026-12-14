"""Flask backend and UI server for the Weather Dashboard."""

from __future__ import annotations

import os
from datetime import date, datetime
from typing import Any

import psycopg2
from dotenv import load_dotenv
from flask import Flask, jsonify, render_template
from psycopg2.extras import RealDictCursor

load_dotenv()

app = Flask(__name__)

DEFAULT_CITIES = ("Chennai", "Bangalore", "Mumbai", "Delhi", "Hyderabad")


def get_cities() -> list[str]:
    """Return configured city list in display order."""
    raw = os.getenv("CITIES", "")
    cities = [c.strip() for c in raw.split(",") if c.strip()]
    return cities or list(DEFAULT_CITIES)


def get_db_connection():
    """Create a PostgreSQL connection using environment variables."""
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5433")),
        dbname=os.getenv("POSTGRES_DB", "weather_db"),
        user=os.getenv("POSTGRES_USER", "weather_user"),
        password=os.getenv("POSTGRES_PASSWORD", "weather_pass"),
        connect_timeout=5,
    )


def _serialize_row(row: dict[str, Any]) -> dict[str, Any]:
    """Convert date/datetime fields in a DB row to ISO-8601 strings."""
    out: dict[str, Any] = {}
    for key, value in row.items():
        if isinstance(value, (datetime, date)):
            out[key] = value.isoformat()
        else:
            out[key] = value
    return out


@app.get("/")
def index():
    """Serve the Weather Dashboard page."""
    return render_template("index.html", cities=get_cities())


@app.get("/health")
def health():
    """Check application and PostgreSQL database connectivity."""
    try:
        with get_db_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1;")
        return jsonify({"status": "ok", "database": "connected"}), 200
    except Exception as exc:
        return jsonify({"status": "error", "database": "unavailable", "detail": str(exc)}), 503


@app.get("/api/weather")
def get_weather():
    """Return latest city readings, daily averages, and recent readings from PostgreSQL."""
    cities = get_cities()
    try:
        with get_db_connection() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT DISTINCT ON (city)
                        id, city, country, temperature_c, feels_like_c,
                        temp_min_c, temp_max_c, humidity, pressure_hpa,
                        wind_speed_mps, wind_deg, weather_main,
                        weather_description, cloudiness_pct, recorded_at, ingested_at
                    FROM weather_readings
                    WHERE city = ANY(%s)
                    ORDER BY city, recorded_at DESC;
                    """,
                    (cities,),
                )
                latest_rows = {_row["city"]: _serialize_row(dict(_row)) for _row in cur.fetchall()}

                cur.execute(
                    """
                    SELECT DISTINCT ON (city)
                        id, city, weather_date, avg_temperature_c, avg_humidity,
                        avg_wind_speed_mps, min_temperature_c, max_temperature_c,
                        reading_count, calculated_at
                    FROM daily_weather_averages
                    WHERE city = ANY(%s)
                    ORDER BY city, weather_date DESC, calculated_at DESC;
                    """,
                    (cities,),
                )
                avg_rows = {_row["city"]: _serialize_row(dict(_row)) for _row in cur.fetchall()}

                cur.execute(
                    """
                    SELECT
                        id, city, temperature_c, feels_like_c, humidity,
                        wind_speed_mps, weather_main, weather_description, recorded_at
                    FROM weather_readings
                    WHERE city = ANY(%s)
                    ORDER BY recorded_at DESC, id DESC
                    LIMIT 25;
                    """,
                    (cities,),
                )
                recent_readings = [_serialize_row(dict(row)) for row in cur.fetchall()]
    except psycopg2.Error as exc:
        return (
            jsonify(
                {
                    "error": "Unable to load weather data from PostgreSQL.",
                    "detail": str(exc),
                }
            ),
            503,
        )

    city_cards = [
        {
            "city": city,
            "current": latest_rows.get(city),
            "daily_average": avg_rows.get(city),
        }
        for city in cities
    ]

    timestamps = [
        row["recorded_at"]
        for row in latest_rows.values()
        if row.get("recorded_at")
    ]
    avg_timestamps = [
        row["calculated_at"]
        for row in avg_rows.values()
        if row.get("calculated_at")
    ]

    return jsonify(
        {
            "cities": city_cards,
            "recent_readings": recent_readings,
            "last_reading_at": max(timestamps) if timestamps else None,
            "last_average_at": max(avg_timestamps) if avg_timestamps else None,
        }
    )


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.getenv("DASHBOARD_PORT", "5000")))
