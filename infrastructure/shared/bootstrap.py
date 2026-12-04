"""Generate credentials and a staging CA for a fresh shared deployment."""

import argparse
import os
import secrets
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory

PASSWORD_FILES = (
    "postgres_password",
    "platform_db_password",
    "nessie_db_password",
    "minio_password",
    "trino_s3_password",
    "trino_internal_secret",
    "bootstrap_admin_password",
)
TRINO_PASSWORD_FILES = {
    "stratum_console": "trino_console_password",
    "data_engineer": "trino_engineer_password",
    "data_analyst": "trino_analyst_password",
    "viewer": "trino_viewer_password",
}


def openssl(*args: str | Path) -> None:
    subprocess.run(["openssl", *args], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)


def make_leaf(
    name: str, san: str, work: Path, ca: Path, ca_key: Path,
) -> tuple[Path, Path]:
    key = work / f"{name}.key"
    csr = work / f"{name}.csr"
    cert = work / f"{name}.crt"
    ext = work / f"{name}.ext"
    ext.write_text(
        "basicConstraints=critical,CA:FALSE\n"
        "keyUsage=critical,digitalSignature,keyEncipherment\n"
        "subjectKeyIdentifier=hash\n"
        "authorityKeyIdentifier=keyid:always\n"
        "extendedKeyUsage=serverAuth\n"
        f"subjectAltName={san}\n",
        encoding="ascii",
    )
    openssl("req", "-new", "-newkey", "rsa:2048", "-nodes", "-subj", f"/CN={name}", "-keyout", key, "-out", csr)
    openssl(
        "x509", "-req", "-in", csr, "-CA", ca, "-CAkey", ca_key, "-set_serial", "0x" + secrets.token_hex(16),
        "-days", "90", "-sha256", "-extfile", ext, "-out", cert,
    )
    return cert, key


def prepare(directory: Path) -> None:
    directory.mkdir(mode=0o700)
    for filename in PASSWORD_FILES:
        (directory / filename).write_text(secrets.token_urlsafe(48) + "\n", encoding="ascii")

    hashes = []
    for username, filename in TRINO_PASSWORD_FILES.items():
        password = secrets.token_urlsafe(48) + "\n"
        (directory / filename).write_text(password, encoding="ascii")
        result = subprocess.run(
            ["htpasswd", "-nBi", "-C", "12", username], input=password, text=True,
            capture_output=True, check=True,
        )
        hashes.append(result.stdout.strip())
    (directory / "trino_password_db").write_text("\n".join(hashes) + "\n", encoding="ascii")

    ca = directory / "trino_ca"
    with TemporaryDirectory(dir=directory) as working:
        work = Path(working)
        ca_key = work / "ca.key"
        openssl(
            "req", "-x509", "-newkey", "rsa:3072", "-nodes", "-sha256", "-days", "365",
            "-subj", "/CN=Stratum shared staging CA", "-addext", "basicConstraints=critical,CA:TRUE",
            "-addext", "keyUsage=critical,keyCertSign,cRLSign", "-addext", "subjectKeyIdentifier=hash",
            "-keyout", ca_key, "-out", ca,
        )
        cert, key = make_leaf("trino", "DNS:trino", work, ca, ca_key)
        (directory / "trino_pem").write_bytes(key.read_bytes() + cert.read_bytes())
        cert, key = make_leaf("localhost", "DNS:localhost,IP:127.0.0.1", work, ca, ca_key)
        (directory / "ingress_cert").write_bytes(cert.read_bytes())
        (directory / "ingress_key").write_bytes(key.read_bytes())

    # Compose binds each file separately. The host directory keeps the files private,
    # and these modes let non-root service users read their individual mounts.
    for path in directory.iterdir():
        path.chmod(0o444)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path, help="New directory outside the checkout.")
    args = parser.parse_args()
    directory = args.directory.expanduser().resolve()
    root = Path(__file__).resolve().parents[2]
    if directory.is_relative_to(root):
        parser.error("Use a directory outside the repository.")
    os.umask(0o077)
    try:
        prepare(directory)
    except OSError as exc:
        parser.exit(1, f"Credential preparation failed: {exc}\n")
    except subprocess.CalledProcessError as exc:
        parser.exit(1, f"Credential preparation failed in {exc.cmd[0]}.\n")
    print(f"Created shared deployment secrets in {directory}.")


if __name__ == "__main__":
    main()
