FROM python:3.12-slim

WORKDIR /app
COPY labs/lab-19-acl-rag-safety-agents/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY shared /app/shared
COPY labs/lab-19-acl-rag-safety-agents/src /app/src
COPY labs/lab-19-acl-rag-safety-agents/run_demo.py /app/run_demo.py
