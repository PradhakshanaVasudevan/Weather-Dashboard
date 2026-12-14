FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY weather_producer.py .

ENV PYTHONUNBUFFERED=1

CMD ["python", "weather_producer.py"]
