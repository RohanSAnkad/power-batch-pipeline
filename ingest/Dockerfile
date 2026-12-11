# Ingestion microservice. Based on the official Hadoop image because it needs the
# HDFS client; the service itself uses only the Python standard library.
FROM apache/hadoop:3.4.1
RUN sudo mkdir -p /data /app && sudo chown hadoop:users /data /app
COPY --chown=hadoop:users ingest_service.py /app/ingest_service.py
ENV DATA_DIR=/data PORT=8000 PYTHONUNBUFFERED=1
EXPOSE 8000
# The image's entrypoint writes the Hadoop configuration from environment variables
# and then runs this command.
CMD ["python3", "/app/ingest_service.py"]
