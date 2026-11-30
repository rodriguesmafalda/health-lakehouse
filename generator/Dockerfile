# Synthetic health event generator. Multi-arch base image (amd64 + arm64).
FROM python:3.13.18-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app

# Runtime (confluent-kafka, bundles librdkafka) + pytest, so integration tests run offline in this image.
COPY requirements.txt requirements-dev.txt ./
RUN pip install --no-cache-dir --root-user-action=ignore -r requirements.txt -r requirements-dev.txt

COPY . .
USER nobody
ENTRYPOINT ["python", "main.py"]
