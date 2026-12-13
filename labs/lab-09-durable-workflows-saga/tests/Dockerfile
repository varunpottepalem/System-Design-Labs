FROM python:3.12-slim

WORKDIR /app
COPY labs/lab-09-durable-workflows-saga/tests/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY labs/lab-09-durable-workflows-saga/tests /app/tests
COPY labs/lab-09-durable-workflows-saga/scripts /app/scripts
