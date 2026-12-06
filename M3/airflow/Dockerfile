# Airflow 2.10.3 (the version of Lab 8) on Python 3.12, plus the Kestrel environment: a second Python
# environment with exactly M1's and M2's pinned packages, in which every task of the DAG runs
# (ExternalPythonOperator). Airflow 2.10 needs SQLAlchemy < 2.0 and M2 is built on SQLAlchemy 2.0,
# so the two can't share one environment; Airflow's own environment is left as the image ships it.
# The code (M1, M2, M3) is mounted by docker-compose.yml, not copied: only the packages are baked in.
# Build context: the repository root (docker-compose.yml: context ..).
FROM apache/airflow:2.10.3-python3.12

USER root
COPY M1/requirements.txt /tmp/kestrel/M1/requirements.txt
COPY M2/requirements.txt /tmp/kestrel/M2/requirements.txt
# setuptools < 81 for building pyspark-client from source (M3/build-constraints.txt says why)
COPY M3/build-constraints.txt /tmp/kestrel/build-constraints.txt
RUN python -m venv /opt/kestrel/venv \
    && PIP_CONSTRAINT=/tmp/kestrel/build-constraints.txt \
       /opt/kestrel/venv/bin/pip install --no-cache-dir -r /tmp/kestrel/M2/requirements.txt \
    && echo /opt/kestrel/M3 > /opt/kestrel/venv/lib/python3.12/site-packages/kestrel_m3.pth \
    && chown -R airflow:0 /opt/kestrel \
    && rm -rf /tmp/kestrel
USER airflow
