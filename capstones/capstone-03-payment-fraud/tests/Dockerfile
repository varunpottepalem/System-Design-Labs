FROM python:3.12-slim

WORKDIR /app
COPY capstones/capstone-03-payment-fraud/tests/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY capstones/capstone-03-payment-fraud/services /app/services
COPY capstones/capstone-03-payment-fraud/tests /app/tests
COPY capstones/capstone-03-payment-fraud/scripts /app/scripts

ENV PYTHONPATH=/app
