FROM python:3.12-slim

WORKDIR /app
COPY capstones/capstone-01-url-shortener/services/shortener_svc/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY capstones/capstone-01-url-shortener/services /app/services
ENV PYTHONPATH=/app
CMD ["uvicorn", "services.shortener_svc.app:app", "--host", "0.0.0.0", "--port", "8001"]
