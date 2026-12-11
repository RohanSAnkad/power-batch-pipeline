# Ingestion microservice: Python 3.12 + Java 11 + the HDFS command line client.
# The Hadoop client is copied from the official apache/hadoop image (its base system
# has no Python 3); Java code runs on any CPU, so the amd64 image works on ARM too.
FROM --platform=linux/amd64 apache/hadoop:3.4.1 AS hadoop
FROM eclipse-temurin:11-jre-jammy AS java

FROM python:3.12-slim
RUN apt-get update && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/*
COPY --from=java /opt/java/openjdk /opt/java/openjdk
COPY --from=hadoop /opt/hadoop /opt/hadoop
ENV JAVA_HOME=/opt/java/openjdk \
    HADOOP_HOME=/opt/hadoop \
    PATH="/opt/hadoop/bin:/opt/java/openjdk/bin:${PATH}" \
    RAW_ROOT=hdfs://namenode:8020/datalake/raw/household_power \
    DATA_DIR=/data PORT=8000 PYTHONUNBUFFERED=1
RUN useradd --create-home --uid 1000 ingest && mkdir -p /data /app && chown ingest /data /app
COPY --chown=ingest ingest_service.py /app/ingest_service.py
USER ingest
EXPOSE 8000
CMD ["python", "/app/ingest_service.py"]
