FROM python:3.12-slim

WORKDIR /app
COPY capstones/capstone-05-enterprise-ai/services/rag_agent_svc/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY shared /app/shared
COPY capstones/capstone-05-enterprise-ai/services /app/services
ENV PYTHONPATH=/app
CMD ["uvicorn", "services.rag_agent_svc.app:app", "--host", "0.0.0.0", "--port", "8002"]
