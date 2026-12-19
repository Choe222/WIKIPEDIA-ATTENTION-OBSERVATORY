FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

WORKDIR /app

COPY ingestion/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY processing/common/ ./processing/common/
COPY ingestion/ingest_pageviews.py .

RUN useradd --create-home --uid 1000 appuser
USER appuser

ENTRYPOINT ["python", "ingest_pageviews.py"]
