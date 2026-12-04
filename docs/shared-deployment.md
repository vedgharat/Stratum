# Shared console and query deployment

Use [compose.shared.yaml](../compose.shared.yaml) as an independent Compose project with fresh volumes on a trusted Docker host. It runs the console, management API, Trino, Nessie, PostgreSQL, and MinIO. Spark, Airflow, streaming, BI, and monitoring keep their separate local profiles.

Nginx publishes the console and management API together on one HTTPS listener bound to loopback by default. Trino authenticates password-file principals over HTTPS on an internal network. The API's `stratum_console` principal can act only as the read identities `stratum_read`, `data_analyst`, and `viewer`. API administrators and engineers use `stratum_read` for queries. The direct `data_engineer` Trino principal manages tables in the Nessie catalog, while analysts can read Bronze, Silver, Gold, and smoke data and viewers can read Gold. The API also limits viewers to catalog browsing.

Trino's S3 account has warehouse permissions under `lakehouse/warehouse/`. PostgreSQL identities own separate platform and Nessie databases. Dedicated internal networks constrain access to the API, query engine, catalog, object store, and databases. Nginx to FastAPI, Trino to Nessie and MinIO, and database connections use the internal Docker networks. Protect host access and the Docker socket as administrative credentials.

## Start on loopback

From the repository root, use Python 3.10 or newer, OpenSSL with `-addext` support, Apache `htpasswd`, and Docker Compose. Choose a new private directory outside the checkout. The setup command creates it with mode `0700` and generates distinct credentials and short-lived staging TLS certificates. Compose mounts the files each service needs into that service.

```sh
export STRATUM_SHARED_SECRETS_DIR="$HOME/.stratum-shared"
python3 infrastructure/shared/bootstrap.py "$STRATUM_SHARED_SECRETS_DIR"

shared() {
  docker compose --env-file /dev/null -f compose.shared.yaml -p stratum-shared "$@"
}

shared config --quiet
shared up --build --wait
curl --fail --cacert "$STRATUM_SHARED_SECRETS_DIR/trino_ca" https://localhost:8443/healthz
```

Use `STRATUM_SHARED_HTTPS_PORT` if port 8443 is already in use. The generated ingress certificate is for `localhost` and 127.0.0.1. The staging CA file `trino_ca` verifies both staging certificates.

## Rotate the bootstrap console secret

Keep the listener on loopback while bootstrapping. Once the API is healthy, enter a new password for `stratum_admin` from the Docker host. The command updates PostgreSQL, revokes existing sessions, and records the rotation in the platform audit log.

```sh
shared exec backend python -m backend.rotate_admin
```

Confirm that you can sign in with the new password. Then empty the retired bootstrap secret file, leaving it available for the Compose mount. Keep the rotated password in your credential store.

```sh
bootstrap_file="$STRATUM_SHARED_SECRETS_DIR/bootstrap_admin_password"
chmod u+w "$bootstrap_file"
: > "$bootstrap_file"
chmod a-w "$bootstrap_file"
```

For access by others, install your organization's matching TLS certificate chain and private key as `ingress_cert` and `ingress_key` in the private directory. Keep the file permissions readable for the container's non-root Nginx user and keep the parent directory private. Set `STRATUM_SHARED_BIND_ADDRESS` to the approved private or VPN interface address, restrict access to that interface and port at the host firewall, and run `shared up -d --force-recreate frontend`. Use the DNS name from that certificate. Leave `trino_pem` and `trino_ca` in place for private Trino connections until their planned renewal.

For operator SQL from the Docker host, use the private Trino listener. The client prompts for the `data_engineer` password stored in `trino_engineer_password`.

```sh
shared exec trino trino --server https://trino:8443 \
  --truststore-path /run/secrets/trino_ca --user data_engineer --password
```

Use `shared down` to stop the services and preserve the volumes and credentials.

## Verify

```sh
python3 scripts/verify_shared_deployment.py --config-only
python3 scripts/verify_shared_deployment.py
```

The runtime check uses its own project, volumes, generated certificates and credentials, and an ephemeral loopback port. It checks authenticated Trino reads, writes, and denials, tests the real HTTPS management API with each role, confirms bootstrap password rotation and session revocation, and removes the test project and volumes.
