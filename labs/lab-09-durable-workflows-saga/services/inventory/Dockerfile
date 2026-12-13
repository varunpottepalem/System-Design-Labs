FROM python:3.12-slim

WORKDIR /app
COPY labs/lab-09-durable-workflows-saga/services/inventory/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY shared /app/shared
COPY labs/lab-09-durable-workflows-saga/services/inventory /app/service

CMD ["uvicorn", "service.app:app", "--host", "0.0.0.0", "--port", "8002"]
