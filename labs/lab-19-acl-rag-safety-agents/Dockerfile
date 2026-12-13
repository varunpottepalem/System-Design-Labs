# syntax=docker/dockerfile:1
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app
COPY labs/lab-19-acl-rag-safety-agents/requirements.txt /app/requirements.txt
RUN --mount=type=cache,target=/root/.cache/pip \
    pip install -r /app/requirements.txt

COPY shared /app/shared
COPY labs/lab-19-acl-rag-safety-agents/src /app/src
COPY labs/lab-19-acl-rag-safety-agents/run_demo.py /app/run_demo.py
