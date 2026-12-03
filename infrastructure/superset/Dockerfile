FROM apache/superset:4.1.2
USER root
RUN pip install --no-cache-dir 'trino[sqlalchemy]==0.332.0' 'psycopg2-binary==2.9.10'
COPY infrastructure/superset/superset_config.py /app/pythonpath/superset_config.py
COPY infrastructure/superset/init.sh infrastructure/superset/seed_dashboard.sh infrastructure/superset/dashboard.py /opt/stratum-bi/
USER superset
