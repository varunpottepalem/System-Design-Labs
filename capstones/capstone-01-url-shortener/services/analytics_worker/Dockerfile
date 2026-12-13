FROM python:3.12-slim

WORKDIR /app
COPY capstones/capstone-01-url-shortener/services/analytics_worker/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY capstones/capstone-01-url-shortener/services /app/services
ENV PYTHONPATH=/app
CMD ["python", "-u", "-m", "services.analytics_worker.worker"]
