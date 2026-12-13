FROM python:3.12-slim

WORKDIR /app
COPY capstones/capstone-02-media-platform/services/transcode_worker/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY capstones/capstone-02-media-platform/services /app/services
ENV PYTHONPATH=/app
CMD ["python", "-u", "-m", "services.transcode_worker.worker"]
