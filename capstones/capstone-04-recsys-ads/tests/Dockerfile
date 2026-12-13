FROM python:3.12-slim

WORKDIR /app
COPY capstones/capstone-04-recsys-ads/tests/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY capstones/capstone-04-recsys-ads/services /app/services
COPY capstones/capstone-04-recsys-ads/tests /app/tests
COPY capstones/capstone-04-recsys-ads/scripts /app/scripts

ENV PYTHONPATH=/app
