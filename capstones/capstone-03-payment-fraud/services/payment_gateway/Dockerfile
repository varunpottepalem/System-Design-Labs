FROM python:3.12-slim

WORKDIR /app
COPY capstones/capstone-03-payment-fraud/services/payment_gateway/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY capstones/capstone-03-payment-fraud/services /app/services
ENV PYTHONPATH=/app
CMD ["uvicorn", "services.payment_gateway.app:app", "--host", "0.0.0.0", "--port", "8001"]
