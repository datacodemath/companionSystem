#!/usr/bin/env python3
"""Encrypted isolated-pilot backup/restore; run as the autonomy-v1 OS account.

Keep the encryption key separately from off-host archives. This utility never
targets existing databases during restore and never reads production services.
"""
import argparse
import hashlib
import hmac
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import tempfile

CONTAINER = "autonomy-v1-postgres"


def pg(program, *args, **kwargs):
    # POSTGRES_USER is expanded inside the trusted pilot container, not the host.
    return subprocess.run(["podman", "exec", "-i", CONTAINER, "sh", "-c",
                           'export PGPASSWORD="$POSTGRES_PASSWORD"; exec "$0" -U "$POSTGRES_USER" "$@"', program, *args],
                          check=True, **kwargs)


def digest(path):
    h = hashlib.sha256()
    with path.open("rb") as stream:
        for part in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(part)
    return h.hexdigest()


def authenticate(evidence, key):
    raw = json.dumps(evidence, sort_keys=True, separators=(",", ":")).encode()
    mac_key = hmac.digest(key.read_bytes(), b"autonomy-backup-manifest-v1", "sha256")
    return hmac.digest(mac_key, raw, "sha256").hex()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=("backup", "restore"))
    parser.add_argument("database", choices=("hatchet", "hatchet_v1_clean_20261202", "autonomy"))
    parser.add_argument("archive", type=Path)
    parser.add_argument("--key-file", required=True, type=Path)
    parser.add_argument("--restore-name")
    args = parser.parse_args()
    os.umask(0o077)
    archive = args.archive.resolve()
    key = args.key_file.resolve()
    if args.operation == "backup" and not key.exists():
        with key.open("x") as stream:
            stream.write(secrets.token_urlsafe(64) + "\n")
    if key.is_symlink() or not key.is_file() or key.stat().st_mode & 0o077:
        parser.error("key must be a private regular file (0600)")
    if archive == key:
        parser.error("key and archive must be separate files")
    manifest = Path(str(archive) + ".json")
    cipher = ["openssl", "enc", "-aes-256-cbc", "-pbkdf2", "-iter", "600000",
              "-pass", "file:" + str(key)]
    # Plaintext is short-lived, private, and only contains the named pilot DB.
    with tempfile.TemporaryDirectory(prefix="autonomy-backup-") as temp:
        plain = Path(temp) / "database.sql"
        if args.operation == "backup":
            if archive.exists() or manifest.exists():
                parser.error("refusing to overwrite an existing backup")
            with plain.open("wb") as stream:
                pg("pg_dump", "--no-owner", "--no-acl", "--dbname", args.database, stdout=stream)
            # Exclusive output creation prevents silent archive replacement.
            with archive.open("xb") as stream:
                subprocess.run([*cipher, "-salt", "-in", str(plain)], stdout=stream, check=True)
            evidence = {"database": args.database, "plaintext_sha256": digest(plain),
                        "archive_sha256": digest(archive), "cipher": "aes-256-cbc/pbkdf2/600000",
                        "restored": False}
            evidence["manifest_hmac"] = authenticate(evidence, key)
            with manifest.open("x") as stream:
                json.dump(evidence, stream, indent=2)
        else:
            name = args.restore_name or ""
            if len(name)>63 or not re.fullmatch(args.database + r"_restore_[a-z0-9]{8,32}", name):
                parser.error("restore name must be database_restore_<8-32 lowercase alphanumerics>")
            evidence = json.loads(manifest.read_text())
            expected_mac = evidence.pop("manifest_hmac")
            if not hmac.compare_digest(expected_mac, authenticate(evidence, key)):
                raise RuntimeError("backup manifest authentication failed")
            if evidence["database"] != args.database or evidence["archive_sha256"] != digest(archive):
                raise RuntimeError("backup manifest/archive mismatch")
            subprocess.run([*cipher, "-d", "-in", str(archive), "-out", str(plain)], check=True)
            if digest(plain) != evidence["plaintext_sha256"]:
                raise RuntimeError("decrypted backup digest mismatch")
            # No IF NOT EXISTS: an existing namespace must fail closed.
            pg("psql", "-d", "postgres", "-v", "ON_ERROR_STOP=1", "-c", 'CREATE DATABASE "' + name + '"')
            with plain.open("rb") as stream:
                pg("psql", "-d", name, "-v", "ON_ERROR_STOP=1", stdin=stream, stdout=subprocess.DEVNULL)
            evidence = {**evidence, "restored": True, "restore_database": name,
                        "limitation": "Verify project, artifact and receipt digests through scoped application readback separately."}
        print(json.dumps(evidence))


if __name__ == "__main__":
    main()
