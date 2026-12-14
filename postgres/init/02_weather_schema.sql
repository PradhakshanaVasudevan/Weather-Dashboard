-- Connect to weather_db and initialize tables
\connect weather_db;

CREATE TABLE IF NOT EXISTS weather_readings (
    id BIGSERIAL PRIMARY KEY,
    city VARCHAR(100) NOT NULL,
    country VARCHAR(10) NOT NULL,
    temperature_c DOUBLE PRECISION NOT NULL,
    feels_like_c DOUBLE PRECISION,
    temp_min_c DOUBLE PRECISION,
    temp_max_c DOUBLE PRECISION,
    humidity INTEGER NOT NULL,
    pressure_hpa INTEGER,
    wind_speed_mps DOUBLE PRECISION NOT NULL,
    wind_deg INTEGER,
    weather_main VARCHAR(100),
    weather_description VARCHAR(255),
    cloudiness_pct INTEGER,
    recorded_at TIMESTAMPTZ NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    raw_payload JSONB,
    CONSTRAINT uq_weather_readings_city_recorded_at UNIQUE (city, recorded_at)
);

CREATE INDEX IF NOT EXISTS idx_weather_readings_city_recorded_at
    ON weather_readings (city, recorded_at DESC);

CREATE INDEX IF NOT EXISTS idx_weather_readings_recorded_at
    ON weather_readings (recorded_at DESC);

CREATE TABLE IF NOT EXISTS daily_weather_averages (
    id BIGSERIAL PRIMARY KEY,
    city VARCHAR(100) NOT NULL,
    weather_date DATE NOT NULL,
    avg_temperature_c DOUBLE PRECISION NOT NULL,
    avg_humidity DOUBLE PRECISION NOT NULL,
    avg_wind_speed_mps DOUBLE PRECISION NOT NULL,
    min_temperature_c DOUBLE PRECISION,
    max_temperature_c DOUBLE PRECISION,
    reading_count INTEGER NOT NULL,
    calculated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_daily_weather_averages_city_date UNIQUE (city, weather_date)
);

CREATE INDEX IF NOT EXISTS idx_daily_weather_averages_date
    ON daily_weather_averages (weather_date DESC, city);
