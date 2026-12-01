# HTTP query API over Spark Connect. Multi-arch base image. Build context: repository root.
FROM python:3.13.18-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 TZ=UTC
WORKDIR /app

COPY api/requirements.txt api/requirements-dev.txt /app/api/
RUN pip install --no-cache-dir --root-user-action=ignore -r /app/api/requirements.txt -r /app/api/requirements-dev.txt

# Reused, not duplicated: query templates, their parameter validation, and the SQL comments.
COPY sql /app/sql
COPY scripts/query_templates.py /app/scripts/query_templates.py
COPY api /app/api

WORKDIR /app/api
USER nobody
EXPOSE 8000
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]
