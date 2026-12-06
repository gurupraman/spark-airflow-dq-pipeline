# Airflow 3 + Java + PySpark in one image, for a laptop-friendly local setup.
# Java is copied from the official Eclipse Temurin image (no apt needed, works on amd64 and arm64).
FROM eclipse-temurin:21-jre AS jre

FROM apache/airflow:3.4.0-python3.12
COPY --from=jre /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk \
    PATH="/opt/java/openjdk/bin:${PATH}"

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

COPY --chown=airflow:root pipeline /opt/airflow/pipeline
COPY --chown=airflow:root dags /opt/airflow/dags
ENV PYTHONPATH=/opt/airflow \
    PIPELINE_PROJECT_DIR=/opt/airflow \
    PIPELINE_DATA_DIR=/opt/airflow/data
