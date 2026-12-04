"""Rotate a console administrator's password from the deployment host."""

import argparse
import os
import sys
from getpass import getpass

from backend.auth import rotate_admin_password


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("username", nargs="?", default=os.getenv("STRATUM_ADMIN_USERNAME", "admin"))
    parser.add_argument("--stdin", action="store_true", help="Read the new password from standard input.")
    args = parser.parse_args()

    if args.stdin:
        password = sys.stdin.readline().rstrip("\r\n")
    else:
        if not sys.stdin.isatty():
            parser.error("Use a terminal or pass --stdin.")
        password = getpass("New console admin password: ")
        if password != getpass("Confirm new password: "):
            parser.error("The passwords do not match.")
    try:
        rotate_admin_password(args.username, password)
    except ValueError as exc:
        parser.error(str(exc))
    print("Console admin password rotated and sessions revoked.")


if __name__ == "__main__":
    main()
