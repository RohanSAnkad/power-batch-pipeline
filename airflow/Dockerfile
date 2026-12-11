# Airflow image extended with a Java runtime and the Spark client, so that tasks can
# submit PySpark jobs to the Spark cluster (spark-submit in client mode).
# Python 3.10 matches the Python version of the official Spark 3.5 worker image.
FROM eclipse-temurin:17-jre-jammy AS java

FROM apache/airflow:3.3.2-python3.10
COPY --from=java /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk \
    PATH="/opt/java/openjdk/bin:${PATH}"

USER root
# JDBC driver used by Spark to load the features into PostgreSQL
# (downloaded with curl: "ADD --chmod" can make the new folder unreadable)
RUN mkdir -p /opt/jars \
    && curl -fsSL -o /opt/jars/postgresql.jar \
       https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar \
    && chmod 755 /opt/jars && chmod 644 /opt/jars/postgresql.jar
USER airflow

COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /requirements.txt
