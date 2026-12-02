FROM apache/spark:3.5.5-python3

USER root

ENV DEBIAN_FRONTEND=noninteractive \
    PIP_NO_CACHE_DIR=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    procps \
    && rm -rf /var/lib/apt/lists/*

# Pre-resolve Iceberg, Nessie, S3A, Kafka, Avro, and PostgreSQL JARs into /opt/spark/jars
RUN mkdir -p /tmp/ivy && \
    echo ":quit" | /opt/spark/bin/spark-shell \
      --master "local[1]" \
      --conf spark.jars.ivy=/tmp/ivy \
      --packages \
org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.7.1,\
org.projectnessie.nessie-integrations:nessie-spark-extensions-3.5_2.12:0.102.5,\
org.apache.hadoop:hadoop-aws:3.3.4,\
com.amazonaws:aws-java-sdk-bundle:1.12.262,\
org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5,\
org.apache.spark:spark-avro_2.12:3.5.5,\
org.postgresql:postgresql:42.7.4 && \
    test -n "$(ls -A /tmp/ivy/jars 2>/dev/null)" && \
    cp /tmp/ivy/jars/*.jar /opt/spark/jars/ && \
    rm -rf /tmp/ivy /root/.ivy2

COPY infrastructure/spark/requirements-spark.txt /tmp/requirements-spark.txt
RUN pip3 install --no-cache-dir -r /tmp/requirements-spark.txt && rm -f /tmp/requirements-spark.txt

COPY infrastructure/spark/spark-defaults.conf.template /opt/spark/conf/spark-defaults.conf.template
COPY infrastructure/spark/entrypoint.sh /opt/spark/entrypoint.sh
RUN chmod +x /opt/spark/entrypoint.sh && chown -R spark:spark /opt/spark/conf /opt/spark/work-dir

ENV PYTHONPATH=/opt/stratum
WORKDIR /opt/stratum

USER spark

ENTRYPOINT ["/opt/spark/entrypoint.sh"]
