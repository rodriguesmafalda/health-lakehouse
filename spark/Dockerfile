# Spark 4.0 (local mode) with the Iceberg and Kafka jars baked in, so startup
# never downloads dependencies. Multi-arch base image (amd64 + arm64).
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

COPY spark-defaults.conf /opt/spark/conf/spark-defaults.conf

# Pre-create the checkpoint mount point so a named volume inherits spark-user ownership.
USER root
RUN mkdir -p /checkpoints && chown spark:spark /checkpoints
USER spark
