FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

WORKDIR /app

COPY serving/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY processing/common/ ./processing/common/
COPY serving/load_clickhouse.py serving/benchmark_raw_vs_preagg.py serving/dashboard.py ./

RUN useradd --create-home --uid 1000 appuser
USER appuser
