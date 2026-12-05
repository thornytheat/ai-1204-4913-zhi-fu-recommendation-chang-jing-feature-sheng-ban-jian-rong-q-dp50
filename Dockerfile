FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src \
    PAY_RISK_HOST=0.0.0.0 \
    PAY_RISK_PORT=8000 \
    PAY_RISK_DB_PATH=/app/data/pay_risk_features.sqlite3 \
    PAY_RISK_POLICY_PATH=/app/configs/feature_compat_policy.json

WORKDIR /app

COPY pyproject.toml requirements.txt ./
COPY configs ./configs
COPY sample_data ./sample_data
COPY src ./src
COPY tests ./tests
COPY docs ./docs

RUN mkdir -p /app/data

EXPOSE 8000

HEALTHCHECK --interval=15s --timeout=3s --start-period=5s --retries=3 \
  CMD python3 -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=2)" || exit 1

CMD ["python3", "-m", "pay_risk_features.api"]
