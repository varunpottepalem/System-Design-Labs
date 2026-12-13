FROM python:3.12-slim

WORKDIR /app
COPY capstones/capstone-01-url-shortener/tests/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY capstones/capstone-01-url-shortener/services /app/services
COPY capstones/capstone-01-url-shortener/tests /app/tests
COPY capstones/capstone-01-url-shortener/scripts /app/scripts

ENV PYTHONPATH=/app
