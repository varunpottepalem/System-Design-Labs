FROM python:3.12-slim

WORKDIR /app
COPY labs/lab-08-microservices-gateway/tests/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY labs/lab-08-microservices-gateway/tests /app/tests
COPY labs/lab-08-microservices-gateway/scripts /app/scripts
