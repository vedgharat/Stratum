FROM apache/airflow:2.10.5-python3.11

COPY --from=spark /opt/spark /opt/spark
COPY --from=spark /opt/java/openjdk /opt/java/openjdk

ENV JAVA_HOME=/opt/java/openjdk \
    SPARK_HOME=/opt/spark \
    PYSPARK_PYTHON=python3 \
    PYTHONPATH=/opt/stratum \
    DBT_SEND_ANONYMOUS_USAGE_STATS=false
ENV PATH=/opt/java/openjdk/bin:/opt/spark/bin:${PATH}

USER root
RUN install -d -o airflow -g root /opt/stratum-dbt

USER airflow
RUN pip install --no-cache-dir \
      'apache-airflow==2.10.5' \
      'pydantic==2.10.6' \
      'psycopg2-binary==2.9.10' \
      'requests==2.32.3' \
    && python -m venv /opt/stratum-dbt \
    && /opt/stratum-dbt/bin/pip install --no-cache-dir \
      'dbt-core==1.9.8' 'dbt-trino==1.9.3' 'great-expectations==1.3.8' \
      'psycopg2-binary==2.9.10'
