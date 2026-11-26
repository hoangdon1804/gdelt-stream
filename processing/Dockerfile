# Spark 3.5 + Iceberg 1.7 + Kafka source + S3A (checkpoints) + Postgres JDBC (Iceberg catalog).
FROM apache/spark:3.5.3-python3
USER root
ARG MVN=https://repo1.maven.org/maven2
RUN set -eux; cd /opt/spark/jars; \
    for j in \
      org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.7.1/iceberg-spark-runtime-3.5_2.12-1.7.1.jar \
      org/apache/iceberg/iceberg-aws-bundle/1.7.1/iceberg-aws-bundle-1.7.1.jar \
      org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar \
      org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar \
      org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
      org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
      org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
      com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
      org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar ; do \
      curl -fsSLO "$MVN/$j"; \
    done
ENV TZ=UTC PYTHONPATH=/opt/gdelt/jobs PYTHONUNBUFFERED=1
COPY jobs /opt/gdelt/jobs
COPY submit.sh /opt/gdelt/submit.sh
USER 185
WORKDIR /opt/spark/work-dir
ENTRYPOINT ["/opt/gdelt/submit.sh"]
