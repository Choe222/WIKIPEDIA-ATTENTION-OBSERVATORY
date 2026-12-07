FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

WORKDIR /app

COPY streaming/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY processing/common/ ./processing/common/
COPY streaming/replay_producer.py .

RUN useradd --create-home --uid 1000 appuser
USER appuser

ENTRYPOINT ["python", "replay_producer.py"]
