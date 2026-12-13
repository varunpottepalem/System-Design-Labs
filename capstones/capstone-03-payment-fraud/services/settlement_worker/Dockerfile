FROM python:3.12-slim

WORKDIR /app
COPY capstones/capstone-03-payment-fraud/services/settlement_worker/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY capstones/capstone-03-payment-fraud/services /app/services
ENV PYTHONPATH=/app
CMD ["python", "-u", "-m", "services.settlement_worker.worker"]
