# syntax=docker/dockerfile:1
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app
COPY capstones/capstone-03-payment-fraud/services/payment_gateway/requirements.txt /app/requirements.txt
RUN --mount=type=cache,target=/root/.cache/pip \
    pip install -r /app/requirements.txt

COPY shared /app/shared
COPY capstones/capstone-03-payment-fraud/services /app/services
ENV PYTHONPATH=/app
CMD ["uvicorn", "services.payment_gateway.app:app", "--host", "0.0.0.0", "--port", "8001"]
