# Spark 3.5 + Iceberg + Kafka source + S3A (for lakeFS) + OpenLineage, with the pipeline jobs baked in.
# Build from the repository root:  docker build -f docker/spark/Dockerfile -t sensor-lakehouse/spark:0.1.0 .
FROM apache/spark:3.5.1-python3

ARG SCALA=2.12
ARG SPARK_VERSION=3.5.1
ARG ICEBERG_VERSION=1.6.1
ARG KAFKA_CLIENTS_VERSION=3.4.1
ARG HADOOP_VERSION=3.3.4
ARG AWS_SDK_V1_VERSION=1.12.262
ARG OPENLINEAGE_VERSION=1.23.0
ARG GIT_SHA=unknown
ARG MVN=https://repo1.maven.org/maven2

USER root

# Jars are downloaded at build time (not --packages at runtime) so pods start
# offline and every image is fully reproducible.
ADD ${MVN}/org/apache/iceberg/iceberg-spark-runtime-3.5_${SCALA}/${ICEBERG_VERSION}/iceberg-spark-runtime-3.5_${SCALA}-${ICEBERG_VERSION}.jar /opt/spark/jars/
ADD ${MVN}/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar /opt/spark/jars/
ADD ${MVN}/org/apache/spark/spark-sql-kafka-0-10_${SCALA}/${SPARK_VERSION}/spark-sql-kafka-0-10_${SCALA}-${SPARK_VERSION}.jar /opt/spark/jars/
ADD ${MVN}/org/apache/spark/spark-token-provider-kafka-0-10_${SCALA}/${SPARK_VERSION}/spark-token-provider-kafka-0-10_${SCALA}-${SPARK_VERSION}.jar /opt/spark/jars/
ADD ${MVN}/org/apache/kafka/kafka-clients/${KAFKA_CLIENTS_VERSION}/kafka-clients-${KAFKA_CLIENTS_VERSION}.jar /opt/spark/jars/
ADD ${MVN}/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar /opt/spark/jars/
ADD ${MVN}/org/apache/hadoop/hadoop-aws/${HADOOP_VERSION}/hadoop-aws-${HADOOP_VERSION}.jar /opt/spark/jars/
ADD ${MVN}/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_V1_VERSION}/aws-java-sdk-bundle-${AWS_SDK_V1_VERSION}.jar /opt/spark/jars/
ADD ${MVN}/io/openlineage/openlineage-spark_${SCALA}/${OPENLINEAGE_VERSION}/openlineage-spark_${SCALA}-${OPENLINEAGE_VERSION}.jar /opt/spark/jars/

RUN chmod 0644 /opt/spark/jars/*.jar \
 && python3 -m pip install --no-cache-dir requests==2.32.3 \
 && mkdir -p /checkpoints /opt/lakehouse \
 && chown -R spark:spark /checkpoints /opt/lakehouse

COPY docker/spark/spark-defaults.conf /opt/spark/conf/spark-defaults.conf
COPY --chmod=0755 docker/spark/run-job.sh /opt/lakehouse/run-job.sh
COPY jobs /opt/lakehouse/jobs

ENV PYTHONPATH=/opt/lakehouse/jobs \
    PYSPARK_PYTHON=python3 \
    GIT_SHA=${GIT_SHA} \
    AWS_REGION=us-east-1

USER spark
WORKDIR /opt/lakehouse
ENTRYPOINT ["/opt/lakehouse/run-job.sh"]
