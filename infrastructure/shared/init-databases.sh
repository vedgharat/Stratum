#!/bin/sh
# This file is sourced by the PostgreSQL image during first initialization.
STRATUM_PLATFORM_DB_PASSWORD="$(cat /run/secrets/platform_db_password)"
STRATUM_NESSIE_DB_PASSWORD="$(cat /run/secrets/nessie_db_password)"
: "${STRATUM_PLATFORM_DB_PASSWORD:?Platform database password is empty}"
: "${STRATUM_NESSIE_DB_PASSWORD:?Nessie database password is empty}"
export STRATUM_PLATFORM_DB_PASSWORD STRATUM_NESSIE_DB_PASSWORD

psql -X -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<'SQL'
\getenv platform_password STRATUM_PLATFORM_DB_PASSWORD
\getenv nessie_password STRATUM_NESSIE_DB_PASSWORD

CREATE ROLE stratum_api LOGIN PASSWORD :'platform_password';
CREATE ROLE stratum_nessie LOGIN PASSWORD :'nessie_password';

CREATE DATABASE stratum_platform OWNER stratum_api;
CREATE DATABASE nessie OWNER stratum_nessie;

REVOKE CONNECT ON DATABASE postgres, template1, stratum_platform, nessie FROM PUBLIC;
GRANT CONNECT ON DATABASE stratum_platform TO stratum_api;
GRANT CONNECT ON DATABASE nessie TO stratum_nessie;
SQL

unset STRATUM_PLATFORM_DB_PASSWORD STRATUM_NESSIE_DB_PASSWORD
