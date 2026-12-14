"""Airflow DAG to compute daily per-city weather averages from PostgreSQL."""

from __future__ import annotations

import logging
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from typing import Any

from airflow import DAG
from airflow.providers.postgres.hooks.postgres import PostgresHook

try:
    from airflow.providers.standard.operators.python import PythonOperator
except ImportError:
    from airflow.operators.python import PythonOperator

logger = logging.getLogger(__name__)

POSTGRES_CONN_ID = "weather_postgres_conn"

FETCH_READINGS_SQL = """
SELECT
    city,
    temperature_c,
    humidity,
    wind_speed_mps
FROM weather_readings
WHERE DATE(recorded_at AT TIME ZONE 'UTC') = %s
ORDER BY city, recorded_at;
"""

UPSERT_AVERAGES_SQL = """
INSERT INTO daily_weather_averages (
    city,
    weather_date,
    avg_temperature_c,
    avg_humidity,
    avg_wind_speed_mps,
    min_temperature_c,
    max_temperature_c,
    reading_count,
    calculated_at
) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, NOW())
ON CONFLICT (city, weather_date) DO UPDATE SET
    avg_temperature_c = EXCLUDED.avg_temperature_c,
    avg_humidity = EXCLUDED.avg_humidity,
    avg_wind_speed_mps = EXCLUDED.avg_wind_speed_mps,
    min_temperature_c = EXCLUDED.min_temperature_c,
    max_temperature_c = EXCLUDED.max_temperature_c,
    reading_count = EXCLUDED.reading_count,
    calculated_at = NOW();
"""


def _resolve_target_date(context: dict[str, Any]) -> str:
    """Resolve target UTC date from dag_run.conf['target_date'] or logical_date."""
    dag_run = context.get("dag_run")
    if dag_run and dag_run.conf and dag_run.conf.get("target_date"):
        return str(dag_run.conf["target_date"])
    logical_date: datetime = context["logical_date"]
    return logical_date.astimezone(timezone.utc).strftime("%Y-%m-%d")


def fetch_weather_readings(**context: Any) -> dict[str, Any]:
    """Read raw weather readings from PostgreSQL for the target UTC date."""
    target_date = _resolve_target_date(context)
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    rows = hook.get_records(FETCH_READINGS_SQL, parameters=(target_date,))

    records = [
        {
            "city": row[0],
            "temperature_c": float(row[1]),
            "humidity": int(row[2]),
            "wind_speed_mps": float(row[3]),
        }
        for row in rows
    ]
    logger.info("Fetched %d weather reading(s) from PostgreSQL for %s.", len(records), target_date)
    return {"target_date": target_date, "records": records}


def calculate_daily_averages(**context: Any) -> dict[str, Any]:
    """Calculate per-city average temperature, humidity, and wind speed."""
    ti = context["ti"]
    extracted = ti.xcom_pull(task_ids="fetch_weather_readings") or {}
    target_date = extracted.get("target_date") or _resolve_target_date(context)
    records = extracted.get("records", [])

    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for record in records:
        grouped[record["city"]].append(record)

    averages: list[dict[str, Any]] = []
    for city, city_records in sorted(grouped.items()):
        count = len(city_records)
        temps = [item["temperature_c"] for item in city_records]
        humidities = [item["humidity"] for item in city_records]
        wind_speeds = [item["wind_speed_mps"] for item in city_records]

        summary = {
            "city": city,
            "weather_date": target_date,
            "avg_temperature_c": round(sum(temps) / count, 2),
            "avg_humidity": round(sum(humidities) / count, 2),
            "avg_wind_speed_mps": round(sum(wind_speeds) / count, 2),
            "min_temperature_c": round(min(temps), 2),
            "max_temperature_c": round(max(temps), 2),
            "reading_count": count,
        }
        averages.append(summary)
        logger.info(
            "Calculated %s (%s): avg_temp=%.2fC, avg_humidity=%.2f%%, avg_wind=%.2fm/s (n=%d)",
            city,
            target_date,
            summary["avg_temperature_c"],
            summary["avg_humidity"],
            summary["avg_wind_speed_mps"],
            count,
        )

    return {"target_date": target_date, "averages": averages}


def save_daily_averages(**context: Any) -> int:
    """Upsert calculated daily averages into the daily_weather_averages table."""
    ti = context["ti"]
    calculated = ti.xcom_pull(task_ids="calculate_daily_averages") or {}
    target_date = calculated.get("target_date") or _resolve_target_date(context)
    averages = calculated.get("averages", [])

    if not averages:
        logger.warning("No weather readings found for %s; skipping database upsert.", target_date)
        return 0

    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    conn = hook.get_conn()
    try:
        with conn.cursor() as cursor:
            rows = [
                (
                    item["city"],
                    item["weather_date"],
                    item["avg_temperature_c"],
                    item["avg_humidity"],
                    item["avg_wind_speed_mps"],
                    item["min_temperature_c"],
                    item["max_temperature_c"],
                    item["reading_count"],
                )
                for item in averages
            ]
            cursor.executemany(UPSERT_AVERAGES_SQL, rows)
        conn.commit()
        logger.info("Saved %d daily city average row(s) for %s.", len(averages), target_date)
        return len(averages)
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


default_args = {
    "owner": "weather-dashboard",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="daily_weather_average",
    description="Calculate daily average temperature, humidity, and wind speed per city from PostgreSQL",
    default_args=default_args,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule="@daily",
    catchup=False,
    tags=["weather", "postgres", "aggregation"],
) as dag:
    fetch_task = PythonOperator(
        task_id="fetch_weather_readings",
        python_callable=fetch_weather_readings,
    )

    calculate_task = PythonOperator(
        task_id="calculate_daily_averages",
        python_callable=calculate_daily_averages,
    )

    save_task = PythonOperator(
        task_id="save_daily_averages",
        python_callable=save_daily_averages,
    )

    fetch_task >> calculate_task >> save_task
