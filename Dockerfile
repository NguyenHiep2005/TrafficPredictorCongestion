# Image shared by the collector (polls HERE, writes raw snapshots) and the consumer
# (Kafka -> transform -> data/clean + PostgreSQL).
FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app

# kafka-python: collector --kafka and consumer; psycopg: consumer --postgres
RUN pip install --no-cache-dir "kafka-python>=2.0.2" "psycopg[binary]>=3.2"

COPY extract/ extract/
COPY streaming/ streaming/
COPY transform/ transform/
COPY load/ load/

# The API key is NOT baked into the image: compose injects it from .env at run time.
CMD ["python", "-m", "extract.here_client", "--interval", "300"]
