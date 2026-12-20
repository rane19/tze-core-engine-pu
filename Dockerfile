# Clean-room runtime for the TEST SUITE.
# Production runs on the Windows workstation (.bat menu): it needs the UNC server paths,
# which a Linux container cannot reach. This image proves the code works on a fresh machine.
FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

WORKDIR /app

# requirements first: Docker caches this layer until requirements.txt changes
COPY requirements.txt /app/
RUN pip install --no-cache-dir -r requirements.txt

COPY pytest.ini /app/
COPY config/ /app/config/
COPY src/ /app/src/
COPY tools/ /app/tools/
COPY distribution_hub/ /app/distribution_hub/
COPY test/ /app/test/

CMD ["pytest", "-q"]
