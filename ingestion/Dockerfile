# Image for the Python ingestion components: both producers and the replayer.
# The service chooses the script with its command in docker-compose.yml.
FROM python:3.12-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY *.py ./

# Unbuffered output, so logs appear in `docker compose logs` immediately.
ENV PYTHONUNBUFFERED=1
RUN useradd --create-home producer
USER producer
