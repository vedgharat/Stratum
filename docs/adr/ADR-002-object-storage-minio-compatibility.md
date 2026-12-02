# ADR-002: S3-Compatible Object Storage (MinIO Community Mirror / RustFS Path)

- **Status:** Accepted
- **Date:** 2026-12-02

## Context
The specification designates MinIO Community as the self-hosted S3-compatible object store. During Phase 1 image verification (December 2026), official `minio/minio` repositories on Docker Hub returned pull failures (`manifest inspect` failed) because upstream archived/removed unauthenticated public Docker Hub community images, and `quay.io/minio/minio` requires registry authentication or tracks frozen EOL builds.

## Decision
1. Use the multi-arch (`linux/amd64`, `linux/arm64`) community source-built MinIO image **`ghcr.io/coollabsio/minio`** (or Chainguard's `cgr.dev/chainguard/minio` as fallback) in the `core` profile so that S3 APIs (`:9000`), MinIO Console (`:9001`), and `mc` CLI semantics remain 100% compatible with the MinIO Community specification.
2. Keep all storage endpoints, credentials, and bucket names abstracted via environment variables (`S3_ENDPOINT`, `S3_ACCESS_KEY`, `S3_SECRET_KEY`, `S3_BUCKET`) and standard S3A/native-S3 properties (`path-style-access=true`), ensuring a drop-in swap to **RustFS** (`rustfs/rustfs`, Apache 2.0) or **Garage** if desired.

## Consequences
- Zero-cost, unauthenticated local pulls on both ARM64 (Apple Silicon) and AMD64 Linux CI runners.
- Bucket bootstrap (`lakehouse`, `quarantine`, `checkpoints`, `backups`) runs idempotently via an init container using `amazon/aws-cli` or `minio/mc` compatible S3 API calls.
- **Honest Trade-off:** Because upstream MinIO community releases are frozen, any future production deployment beyond local demonstration should migrate the S3 endpoint to an actively maintained Apache-2.0 S3 server such as RustFS or Garage.
