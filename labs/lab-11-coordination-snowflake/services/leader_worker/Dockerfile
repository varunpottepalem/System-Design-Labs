# syntax=docker/dockerfile:1
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app
COPY labs/lab-11-coordination-snowflake/services/leader_worker/requirements.txt .
RUN --mount=type=cache,target=/root/.cache/pip \
    pip install -r requirements.txt

COPY shared /app/shared
COPY labs/lab-11-coordination-snowflake/services/leader_worker /app/service

CMD ["uvicorn", "service.app:app", "--host", "0.0.0.0", "--port", "8002"]
