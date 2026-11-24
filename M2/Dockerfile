FROM python:3.12.14-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PYTHONPATH=/app/M1:/app/M2
WORKDIR /app
COPY M1/requirements.txt M1/requirements.txt
COPY M2/requirements.txt M2/requirements.txt
RUN pip install --no-cache-dir -r M2/requirements.txt
COPY M1/kestrel_clean M1/kestrel_clean
COPY M2/kestrel_m2 M2/kestrel_m2
COPY M2/tests M2/tests
COPY M2/broken_inputs M2/broken_inputs
RUN useradd --create-home --uid 1000 kestrel \
    && mkdir -p /app/M2/output && chown -R kestrel /app
USER kestrel
WORKDIR /app/M2
CMD ["python", "-m", "kestrel_m2.run_batch"]
