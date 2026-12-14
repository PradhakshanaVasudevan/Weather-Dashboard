# Real-Time Weather Dashboard

A real-time weather data pipeline built using Python, Apache Kafka, PostgreSQL, Apache Airflow, and Flask.

The project collects weather information for five major Indian cities, processes and stores the data, calculates daily weather averages, and displays the results through an interactive web dashboard.

## Project Overview

The Weather Dashboard collects real-time weather information from the OpenWeatherMap API for:

- Chennai
- Bangalore
- Mumbai
- Delhi
- Hyderabad

The collected information includes:
- Temperature
- Humidity
- Wind speed
- Weather condition
- Recorded timestamp

The data is processed using Apache Kafka, stored in PostgreSQL, and aggregated daily using Apache Airflow. A Flask-based dashboard displays the weather information.

## Architecture

```text
OpenWeatherMap API
        |
        v
Python Kafka Producer
        |
        v
Apache Kafka
(weather-readings topic)
        |
        v
Python Kafka Consumer
        |
        v
PostgreSQL Database
        |
        v
Apache Airflow
(Daily Weather Average)
        |
        v
Flask Web Dashboard
        |
        v
Weather Visualization
```

## Technologies Used

| Technology | Purpose |
|---|---|
| Python | Data collection and processing |
| OpenWeatherMap API | Weather data source |
| Apache Kafka | Real-time data streaming |
| PostgreSQL | Data storage |
| Apache Airflow | Workflow scheduling and aggregation |
| Flask | Web application |
| Docker Compose | Container management |
| HTML, CSS, JavaScript | Dashboard interface |

## Main Features

- Fetches real-time weather information from OpenWeatherMap.
- Collects weather data for five Indian cities.
- Streams data through Apache Kafka.
- Stores weather readings in PostgreSQL.
- Calculates daily average temperature, humidity, and wind speed using Airflow.
- Displays weather information using a Flask dashboard.
- Provides city-wise weather comparisons and recent readings.

## Project Structure

```text
Weather-Dashboard/
│
├── airflow/
│   └── dags/
│       └── daily_weather_average.py
│
├── dashboard/
│   ├── app.py
│   ├── templates/
│   │   └── index.html
│   └── static/
│       ├── style.css
│       └── app.js
│
├── weather_producer.py
├── weather_consumer.py
├── docker-compose.yml
├── .env.example
├── .gitignore
└── README.md
```

## Installation and Setup

### 1. Prerequisites

Install the following:

- Docker Desktop
- Python (if running Python scripts locally)
- Git

### 2. Clone the Repository

```bash
git clone YOUR_GITHUB_REPOSITORY_URL
cd Weather-Dashboard
```

### 3. Configure Environment Variables

Create your `.env` file:

```powershell
Copy-Item .env.example .env
```

Open `.env` and add your OpenWeatherMap API key and the other configuration values specified in `.env.example`.

**Important:** Never upload your `.env` file or API key to GitHub.

### 4. Start the Services

Initialize Airflow if setting up the project for the first time:

```bash
docker compose run --rm airflow-init
```

Start the required services:

```bash
docker compose up -d
```

### 5. Run the Weather Producer

Fetch weather data and publish it to Kafka:

```bash
docker compose run --rm --no-deps weather-producer python weather_producer.py --once
```

### 6. Run the Weather Consumer

Process Kafka messages and store them in PostgreSQL:

```bash
docker compose run --rm --no-deps weather-consumer python weather_consumer.py --max-messages 5
```

### 7. Access the Dashboard

Open the following URL in your browser:

http://localhost:5000

### 8. Access Apache Airflow

Open:

http://localhost:8082

Find the `daily_weather_average` DAG to view the scheduled workflow and its execution status.

## Database

The project uses PostgreSQL with two main tables:

**weather_readings**

Stores individual weather readings collected from Kafka.

**daily_weather_averages**

Stores daily city-wise aggregated weather information, including average temperature, humidity, wind speed, and reading count.

## Dashboard

The dashboard provides:

- Current weather cards for five cities.
- Temperature, humidity, and wind-speed information.
- Daily weather averages.
- City comparison charts.
- Recent weather readings.
- Refresh functionality.

## Future Improvements

- Add more cities and countries.
- Include weather forecasting.
- Add historical weather trend analysis.
- Implement automated periodic data collection.
- Deploy the application to a cloud platform.
- Add alerts for extreme weather conditions.

## Learning Outcomes

Through this project, I gained practical experience in:

- Building a data pipeline using Python.
- Working with REST APIs.
- Implementing real-time data streaming with Apache Kafka.
- Storing structured data in PostgreSQL.
- Scheduling workflows using Apache Airflow.
- Building a web dashboard using Flask.
- Managing multiple services using Docker Compose.

## Author

Developed as a Data Engineering project to demonstrate real-time data ingestion, processing, storage, orchestration, and visualization.
