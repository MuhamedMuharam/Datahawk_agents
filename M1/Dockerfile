# The pipeline image: runs `python -m kestrel_clean.run` once and exits.
FROM python:3.12.14-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app

# Dependencies before code, so a code change doesn't reinstall pandas.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY kestrel_clean ./kestrel_clean

# Don't run as root.
RUN useradd --create-home --uid 1000 kestrel && mkdir -p /app/output && chown -R kestrel /app
USER kestrel

CMD ["python", "-m", "kestrel_clean.run"]
