FROM python:3.12-slim

WORKDIR /app
COPY capstones/capstone-02-media-platform/tests/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY capstones/capstone-02-media-platform/services /app/services
COPY capstones/capstone-02-media-platform/tests /app/tests
COPY capstones/capstone-02-media-platform/scripts /app/scripts

ENV PYTHONPATH=/app
