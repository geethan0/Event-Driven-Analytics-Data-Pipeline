FROM apache/airflow:2.8.1-python3.11

USER root
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
      openjdk-17-jre-headless \
      postgresql-client \
      netcat-openbsd && \
    rm -rf /var/lib/apt/lists/*

USER airflow
RUN pip install --no-cache-dir \
      pyspark==3.5.0 \
      kafka-python==2.0.2 \
      faker==22.5.1 \
      psycopg2-binary==2.9.10
