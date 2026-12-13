FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

WORKDIR /app

COPY serving/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY processing/common/ ./processing/common/
COPY serving/queries/ ./queries/
COPY serving/migrations.py serving/load_clickhouse.py serving/stream_publisher.py serving/benchmark_raw_vs_preagg.py serving/run_query_suite.py serving/analyze_burst_sensitivity.py serving/dashboard.py serving/historical_bursts.json ./
COPY serving/migrations.py serving/benchmark_raw_vs_preagg.py ./serving/

RUN useradd --create-home --uid 1000 appuser
USER appuser
