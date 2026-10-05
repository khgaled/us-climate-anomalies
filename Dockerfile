FROM python:3.12-slim

# PYTHONUNBUFFERED: log lines reach `docker logs` immediately .
# PYTHONDONTWRITEBYTECODE: no .pyc files in the image.
# DBT_PROFILES_DIR: dbt looks here for profiles.yml 
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    DBT_PROFILES_DIR=/app/dbt

# Non-root user: if the app is compromised it does not own the container.
RUN groupadd --system --gid 1000 app \
 && useradd --system --uid 1000 --gid app --create-home app

WORKDIR /app

# Copy ONLY requirements first so Docker caches the slow pip layer.
# It rebuilds only when requirements.txt changes, not on every code edit.
COPY requirements.txt .
RUN pip install -r requirements.txt

# Application code changes most often, so it is copied last.
COPY src/ ./src/
COPY dbt/ ./dbt/
COPY scripts/ ./scripts/
COPY config/ ./config/

# Folders the app writes to must be writable by the non-root user.
# dbt writes target/ and logs/ next to the project.
RUN mkdir -p data reports dbt/target dbt/logs \
 && chown -R app:app /app

USER app

# TODO: decide when `dbt deps` runs (image build vs container start).
# TODO: cron/scheduler setup (cron does not inherit container env vars).

CMD ["python", "-m", "src.pipeline"]