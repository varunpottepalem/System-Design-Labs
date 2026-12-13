FROM python:3.12-slim

WORKDIR /app
COPY labs/lab-11-coordination-snowflake/tests/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY labs/lab-11-coordination-snowflake/tests /app/tests
COPY labs/lab-11-coordination-snowflake/scripts /app/scripts
