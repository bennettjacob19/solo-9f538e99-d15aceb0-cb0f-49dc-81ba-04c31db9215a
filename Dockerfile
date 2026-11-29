FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /srv

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app

EXPOSE 8000

# One process per container; the numbering correctness is in PostgreSQL, not in
# the process, so scaling horizontally is safe.  Restarts are handled by
# compose (restart: unless-stopped) and exercise the same code paths as a
# manual `docker compose restart`.
CMD ["sh", "-c", "exec uvicorn app.instance_app:app --host 0.0.0.0 --port ${PORT:-8000} --proxy-headers"]
