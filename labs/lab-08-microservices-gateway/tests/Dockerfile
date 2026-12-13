# syntax=docker/dockerfile:1
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app
COPY labs/lab-08-microservices-gateway/tests/requirements.txt .
RUN --mount=type=cache,target=/root/.cache/pip \
    pip install -r requirements.txt

COPY labs/lab-08-microservices-gateway/tests /app/tests
COPY labs/lab-08-microservices-gateway/scripts /app/scripts
