FROM apache/airflow:2.8.1-python3.11

USER root
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc libpq-dev \
    && rm -rf /var/lib/apt/lists/*

USER airflow

# Copy requirements first for better layer caching
COPY docker/requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt

# Copy pipeline code into PYTHONPATH
COPY pipelines/ /opt/airflow/pipelines/
COPY data/      /opt/airflow/data/
