# syntax=docker/dockerfile:1
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app
COPY capstones/capstone-05-enterprise-ai/tests/requirements.txt /app/requirements.txt
RUN --mount=type=cache,target=/root/.cache/pip \
    pip install -r /app/requirements.txt

COPY shared /app/shared
COPY capstones/capstone-05-enterprise-ai/services /app/services
COPY capstones/capstone-05-enterprise-ai/tests /app/tests
COPY capstones/capstone-05-enterprise-ai/scripts /app/scripts

ENV PYTHONPATH=/app
