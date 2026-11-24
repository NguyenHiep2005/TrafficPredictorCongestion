# Collector image: polls HERE and writes raw snapshots to /app/data/raw.
FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app

# kafka-python is only needed when the collector runs with --kafka
RUN pip install --no-cache-dir "kafka-python>=2.0.2"

COPY extract/ extract/
COPY streaming/ streaming/
COPY transform/ transform/

# The API key is NOT baked into the image: compose injects it from .env at run time.
CMD ["python", "-m", "extract.here_client", "--interval", "300"]
