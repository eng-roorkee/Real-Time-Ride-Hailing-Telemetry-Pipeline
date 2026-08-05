FROM python:3.12-slim

RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl && \
    rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir pyspark jsonschema pandas elasticsearch requests

WORKDIR /app
COPY spark /app/spark
COPY schemas /app/schemas

ENV PYTHONPATH=/app

ENTRYPOINT ["python", "/app/spark/ride_hailing_enrichment.py"]
