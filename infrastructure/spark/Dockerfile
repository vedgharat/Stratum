FROM apache/spark:3.5.5-python3 AS spark-distribution
FROM eclipse-temurin:17.0.17_10-jre-jammy AS java-runtime
FROM python:3.11.14-slim-bookworm

ENV JAVA_HOME=/opt/java/openjdk \
    SPARK_HOME=/opt/spark \
    PYSPARK_PYTHON=python3 \
    PIP_NO_CACHE_DIR=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1
ENV PATH=/opt/java/openjdk/bin:/opt/spark/bin:${PATH}

RUN apt-get update && apt-get install -y --no-install-recommends \
    bash \
    curl \
    libgomp1 \
    procps \
    tini \
    && rm -rf /var/lib/apt/lists/*

COPY --from=java-runtime /opt/java/openjdk /opt/java/openjdk
COPY --from=spark-distribution /opt/spark /opt/spark

# Pre-resolve Iceberg, Nessie, S3A, Kafka, Avro, and PostgreSQL JARs into /opt/spark/jars
COPY infrastructure/spark/ivysettings.xml /tmp/ivysettings.xml
RUN set -eu; \
    mkdir -p /tmp/ivy; \
    for attempt in 1 2 3; do \
      if printf '%s\n' ':quit' | /opt/spark/bin/spark-shell \
      --master "local[1]" \
      --conf spark.jars.ivy=/tmp/ivy \
      --conf spark.jars.ivySettings=/tmp/ivysettings.xml \
      --packages \
org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.7.1,\
org.projectnessie.nessie-integrations:nessie-spark-extensions-3.5_2.12:0.102.5,\
org.apache.hadoop:hadoop-aws:3.3.4,\
com.amazonaws:aws-java-sdk-bundle:1.12.262,\
org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5,\
org.apache.spark:spark-avro_2.12:3.5.5,\
org.postgresql:postgresql:42.7.4; then break; fi; \
      test "$attempt" -lt 3; \
      sleep "$((attempt * 5))"; \
    done; \
    test -n "$(ls -A /tmp/ivy/jars 2>/dev/null)" && \
    cp /tmp/ivy/jars/*.jar /opt/spark/jars/ && \
    rm -rf /tmp/ivy /root/.ivy2

COPY infrastructure/spark/requirements-spark.txt /tmp/requirements-spark.txt
RUN pip3 install --no-cache-dir -r /tmp/requirements-spark.txt && rm -f /tmp/requirements-spark.txt

COPY infrastructure/spark/spark-defaults.conf.template /opt/spark/conf/spark-defaults.conf.template
COPY infrastructure/spark/entrypoint.sh /opt/spark/entrypoint.sh
RUN groupadd --gid 185 spark && useradd --uid 185 --gid spark --create-home spark \
    && mkdir -p /opt/spark/checkpoints \
    && chmod +x /opt/spark/entrypoint.sh \
    && chown -R spark:spark /opt/spark/conf /opt/spark/work-dir /opt/spark/checkpoints

ENV PYTHONPATH=/opt/stratum
WORKDIR /opt/stratum

USER spark

ENTRYPOINT ["/usr/bin/tini", "--", "/opt/spark/entrypoint.sh"]
