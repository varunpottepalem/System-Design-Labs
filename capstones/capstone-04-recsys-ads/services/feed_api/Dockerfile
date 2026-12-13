FROM python:3.12-slim

WORKDIR /app
COPY capstones/capstone-04-recsys-ads/services/feed_api/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY capstones/capstone-04-recsys-ads/services /app/services
ENV PYTHONPATH=/app
CMD ["uvicorn", "services.feed_api.app:app", "--host", "0.0.0.0", "--port", "8001"]
