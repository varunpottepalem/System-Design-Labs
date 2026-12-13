FROM python:3.12-slim

WORKDIR /app
COPY capstones/capstone-05-enterprise-ai/tests/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY shared /app/shared
COPY capstones/capstone-05-enterprise-ai/services /app/services
COPY capstones/capstone-05-enterprise-ai/tests /app/tests
COPY capstones/capstone-05-enterprise-ai/scripts /app/scripts

ENV PYTHONPATH=/app
