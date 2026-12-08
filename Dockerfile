FROM python:3.11-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src \
    FERRY_HOST=0.0.0.0 \
    FERRY_PORT=8000 \
    FERRY_DB_PATH=/app/runtime/ferry_contracts.sqlite \
    FERRY_CONFIG_PATH=/app/configs/ferry_contract.json \
    FERRY_BASELINES_PATH=/app/configs/berth_baselines_seed.json

COPY pyproject.toml requirements.txt README.md ./
COPY configs ./configs
COPY sample_data ./sample_data
COPY src ./src
COPY tests ./tests

RUN mkdir -p /app/runtime

EXPOSE 8000

CMD ["python3", "-m", "ferry_berth_feats.server"]
