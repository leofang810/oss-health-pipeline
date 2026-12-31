FROM apache/airflow:3.3.2-python3.12

# Spark runs on Java
USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends default-jre-headless procps \
    && apt-get clean && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/default-java

# The pipeline gets its own environment, because Airflow pins versions of many
# packages that dbt and Snowflake also need.
USER airflow
COPY requirements.txt /tmp/requirements.txt
RUN python -m venv /home/airflow/pipeline \
    && /home/airflow/pipeline/bin/pip install --no-cache-dir -r /tmp/requirements.txt
