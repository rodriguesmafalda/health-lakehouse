# Spark 4.0 (local mode) with the Iceberg and Kafka jars baked in, so startup
# never downloads dependencies. Multi-arch base image (amd64 + arm64).
# Build context: repository root (needs sql/ and ingestion/).
FROM apache/spark:4.0.5-scala2.13-java17-python3-ubuntu

ARG MAVEN=https://repo1.maven.org/maven2

# Iceberg: Spark runtime + AWS bundle (S3FileIO). 1.10.1 matches the REST catalog image.
ADD --chmod=644 ${MAVEN}/org/apache/iceberg/iceberg-spark-runtime-4.0_2.13/1.10.1/iceberg-spark-runtime-4.0_2.13-1.10.1.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/iceberg/iceberg-aws-bundle/1.10.1/iceberg-aws-bundle-1.10.1.jar /opt/spark/jars/

# Kafka source + its compile dependencies not already in the base image
# (versions taken from spark-parent_2.13-4.0.5.pom).
ADD --chmod=644 ${MAVEN}/org/apache/spark/spark-sql-kafka-0-10_2.13/4.0.5/spark-sql-kafka-0-10_2.13-4.0.5.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/spark/spark-token-provider-kafka-0-10_2.13/4.0.5/spark-token-provider-kafka-0-10_2.13-4.0.5.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/kafka/kafka-clients/3.9.1/kafka-clients-3.9.1.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/commons/commons-pool2/2.12.0/commons-pool2-2.12.0.jar /opt/spark/jars/

USER root
# pytest for the ingestion tests (runs on the image's Python 3.10 with PySpark from SPARK_HOME).
RUN python3 -m pip install --no-cache-dir pytest==9.1.1 \
    && mkdir -p /checkpoints && chown spark:spark /checkpoints   # named volume inherits spark ownership
ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.9-src.zip PYTHONDONTWRITEBYTECODE=1

COPY spark/spark-defaults.conf /opt/spark/conf/spark-defaults.conf
COPY sql /opt/app/sql
COPY ingestion /opt/app/ingestion
COPY scripts /opt/app/scripts
USER spark
WORKDIR /opt/app
