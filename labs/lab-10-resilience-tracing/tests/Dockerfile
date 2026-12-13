FROM python:3.12-slim

WORKDIR /app
COPY labs/lab-10-resilience-tracing/tests/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY labs/lab-10-resilience-tracing/tests /app/tests
COPY labs/lab-10-resilience-tracing/scripts /app/scripts
