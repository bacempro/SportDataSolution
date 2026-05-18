# ============================================================
# docker/slack_consumer/Dockerfile
# Lean Python image for the Slack consumer service.
# Only the four deps the consumer needs — nothing else.
# The script is mounted at runtime (./scripts/kafka/consumer_slack.py → /app/consumer_slack.py)
# so no image rebuild is required when the script changes.
# ============================================================

FROM python:3.11-slim

WORKDIR /app

RUN pip install --no-cache-dir \
    kafka-python \
    slack-sdk \
    psycopg2-binary \
    python-dotenv

CMD ["python", "consumer_slack.py"]
