FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    HOST=0.0.0.0 \
    PORT=8000 \
    DATABASE_URL=sqlite+aiosqlite:////data/scheduler.db

WORKDIR /app
COPY pyproject.toml ./
COPY src ./src
RUN pip install --no-cache-dir . \
 && useradd --uid 1000 --create-home scheduler \
 && mkdir -p /data && chown scheduler:scheduler /data

# Binaries that jobs need must be installed in this image (jobs run via /bin/sh -c).
USER scheduler
VOLUME ["/data"]
EXPOSE 8000
CMD ["python", "-m", "jobscheduler"]
