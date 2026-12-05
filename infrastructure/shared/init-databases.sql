-- PostgreSQL reads this file directly during first initialization.
DO $$
DECLARE
    platform_password text := rtrim(pg_read_file('/run/secrets/platform_db_password'), E'\r\n');
    nessie_password text := rtrim(pg_read_file('/run/secrets/nessie_db_password'), E'\r\n');
BEGIN
    IF platform_password = '' OR nessie_password = '' THEN
        RAISE EXCEPTION 'Shared database passwords must be set';
    END IF;

    EXECUTE format('CREATE ROLE stratum_api LOGIN PASSWORD %L', platform_password);
    EXECUTE format('CREATE ROLE stratum_nessie LOGIN PASSWORD %L', nessie_password);
END;
$$;

CREATE DATABASE stratum_platform OWNER stratum_api;
CREATE DATABASE nessie OWNER stratum_nessie;

REVOKE CONNECT ON DATABASE postgres, template1, stratum_platform, nessie FROM PUBLIC;
GRANT CONNECT ON DATABASE stratum_platform TO stratum_api;
GRANT CONNECT ON DATABASE nessie TO stratum_nessie;
