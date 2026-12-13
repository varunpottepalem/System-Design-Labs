FROM python:3.12-slim

WORKDIR /app
COPY capstones/capstone-04-recsys-ads/services/stream_worker/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY capstones/capstone-04-recsys-ads/services /app/services
ENV PYTHONPATH=/app
CMD ["python", "-u", "-m", "services.stream_worker.worker"]
