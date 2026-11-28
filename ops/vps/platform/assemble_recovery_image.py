#!/usr/bin/env python3
"""Assemble a local OCI archive from the recovered Yoga image and a Git commit.

This one-time recovery path preserves the eight original uncompressed layers
and appends the three reviewed application files. It has no registry access.
"""

import argparse
import base64
from datetime import datetime, timezone
import gzip
import hashlib
import io
import json
from pathlib import Path
import shutil
import subprocess
import tarfile
import tempfile


BASE_REVISION = "0a6a6130d4d45ed448173486a5ba61d1d79300ff"
BASE_CONFIG = "e6221b98066f85f8bcac6edcdede6ad8218bcc6c0eee176d8402a43efe0dde8f"
BASE_LOCAL_MANIFEST = "a495caaecc731d581166b80786257e26a6c9a9d97377802b52809a4864c493cf"
BASE_REGISTRY_DIGEST = "sha256:5ec7f8cb5e011d1d2f8772eca1a0300ea8dea95a1033748fbd55c151d204554b"
PACKAGE = "ghcr.io/andresmejiaro/companions-platform"
SOURCE = "https://github.com/datacodemath/companionSystem"
FILES = ("profile_os/mcp_server.py", "profile_os/queue_relay.py", "profile_os/tool_schemas.py")
OCI = "application/vnd.oci.image."


def git(repository, *args):
    return subprocess.check_output(["git", "-C", str(repository), *args])


def sha256(data):
    return "sha256:" + hashlib.sha256(data).hexdigest()


def descriptor(media_type, data):
    return {"mediaType": OCI + media_type, "digest": sha256(data), "size": len(data)}


def store_blob(blobs, media_type, data):
    result = descriptor(media_type, data)
    (blobs / result["digest"].split(":")[1]).write_bytes(data)
    return result


def encode_json(value):
    return json.dumps(value, separators=(",", ":"), sort_keys=True).encode()


def assemble_layer(storage, layer_id, expected, blobs):
    snapshot = (storage / "overlay" / layer_id / "diff").resolve()
    metadata = storage / "overlay-layers" / f"{layer_id}.tar-split.gz"
    # Overlay file payloads and tar-split header records reconstitute the exact
    # uncompressed tar bytes. The image's rootfs DiffID authenticates the result.
    hasher = hashlib.sha256()
    temporary_blob = blobs / "layer.tmp"
    with gzip.open(metadata) as records, temporary_blob.open("wb") as output:
        with gzip.GzipFile(fileobj=output, mode="wb", filename="", mtime=0) as compressed:
            for position, line in enumerate(records):
                record = json.loads(line)
                if record["position"] != position:
                    raise ValueError(f"unexpected record order in {layer_id}")
                if record["type"] == 2:
                    payload = base64.b64decode(record.get("payload") or "", validate=True)
                elif record["type"] == 1:
                    size = record.get("size", 0)
                    if not size:
                        continue
                    path = (snapshot / record["name"]).resolve(strict=True)
                    if not path.is_relative_to(snapshot) or not path.is_file():
                        raise ValueError(f"layer payload outside its snapshot in {layer_id}")
                    payload = path.read_bytes()
                    if len(payload) != size:
                        raise ValueError(f"invalid layer payload size in {layer_id}")
                else:
                    raise ValueError(f"unknown tar-split record type in {layer_id}")
                hasher.update(payload)
                compressed.write(payload)
    if "sha256:" + hasher.hexdigest() != expected:
        raise ValueError(f"source layer DiffID mismatch in {layer_id}")
    with temporary_blob.open("rb") as stream:
        compressed_hash = hashlib.file_digest(stream, "sha256").hexdigest()
    size = temporary_blob.stat().st_size
    temporary_blob.replace(blobs / compressed_hash)
    return {"mediaType": OCI + "layer.v1.tar+gzip", "digest": "sha256:" + compressed_hash, "size": size}


def build(args, layout):
    repo = args.repo
    revision = git(repo, "rev-parse", f"{args.revision}^{{commit}}").decode().strip()
    parent = git(repo, "show", "-s", "--format=%P", revision).decode().strip()
    if parent != BASE_REVISION:
        raise ValueError("the canary source commit must have the exact production commit as its sole parent")
    changed = git(repo, "diff", "--name-status", parent, revision, "--",
                  "Dockerfile", ".dockerignore", "requirements.txt", "profile_os", "life_mcp")
    if changed.decode().splitlines() != [f"M\t{path}" for path in FILES]:
        raise ValueError("unexpected application changes")
    epoch = int(git(repo, "show", "-s", "--format=%ct", revision))
    created = datetime.fromtimestamp(epoch, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    storage = args.storage
    image_dir = storage / "overlay-images" / BASE_CONFIG
    manifest = (image_dir / "manifest").read_bytes()
    if sha256(manifest) != "sha256:" + BASE_LOCAL_MANIFEST:
        raise ValueError("cached production manifest does not match the recovered image")
    config_digest = json.loads(manifest)["config"]["digest"]
    if config_digest != "sha256:" + BASE_CONFIG:
        raise ValueError("cached production manifest references an unexpected config")
    config_key = "=" + base64.b64encode(config_digest.encode()).decode()
    config_bytes = (image_dir / config_key).read_bytes()
    if sha256(config_bytes) != config_digest:
        raise ValueError("cached production config does not match its image ID")
    config = json.loads(config_bytes)
    if (config["os"], config["architecture"]) != ("linux", "amd64"):
        raise ValueError("unexpected recovered production platform")
    labels = config["config"]["Labels"]
    if labels.get("org.opencontainers.image.revision") != BASE_REVISION:
        raise ValueError("cached production image references an unexpected Git revision")

    images = json.loads((storage / "overlay-images/images.json").read_bytes())
    layers = {entry["id"]: entry for entry in json.loads((storage / "overlay-layers/layers.json").read_bytes())}
    layer_id = next(image["layer"] for image in images if image["id"] == BASE_CONFIG)
    chain = []
    while layer_id:
        layer = layers[layer_id]
        chain.append(layer_id)
        layer_id = layer.get("parent")
    diff_ids = config["rootfs"]["diff_ids"]
    if len(chain) != len(diff_ids):
        raise ValueError("cached production layer count does not match the image config")

    blobs = layout / "blobs" / "sha256"
    blobs.mkdir(parents=True)
    layer_descriptors = [
        assemble_layer(storage, layer_id, diff_id, blobs)
        for layer_id, diff_id in zip(reversed(chain), diff_ids, strict=True)
    ]
    patch_layer = io.BytesIO()
    with tarfile.open(fileobj=patch_layer, mode="w", format=tarfile.USTAR_FORMAT) as tar:
        for path in FILES:
            payload = git(repo, "show", f"{revision}:{path}")
            entry = tarfile.TarInfo("app/" + path)
            entry.size = len(payload)
            entry.mode = 0o644
            entry.mtime = epoch
            tar.addfile(entry, io.BytesIO(payload))
    layer_bytes = patch_layer.getvalue()
    diff_ids.append(sha256(layer_bytes))
    layer_descriptors.append(store_blob(blobs, "layer.v1.tar+gzip", gzip.compress(layer_bytes, mtime=0)))

    labels.update({
        "org.opencontainers.image.source": SOURCE,
        "org.opencontainers.image.revision": revision,
        "org.opencontainers.image.created": created,
        "org.opencontainers.image.base.name": PACKAGE,
        "org.opencontainers.image.base.digest": BASE_REGISTRY_DIGEST,
    })
    config["created"] = created
    config["history"].append({
        "created": created,
        "created_by": "COPY " + " ".join(FILES) + " /app/profile_os/",
        "comment": "Yoga recovery archive assembled from verified production layers and Git blobs",
    })
    config_descriptor = store_blob(blobs, "config.v1+json", encode_json(config))
    manifest_descriptor = store_blob(blobs, "manifest.v1+json", encode_json({
        "schemaVersion": 2,
        "mediaType": OCI + "manifest.v1+json",
        "config": config_descriptor,
        "layers": layer_descriptors,
    }))
    (layout / "oci-layout").write_bytes(encode_json({"imageLayoutVersion": "1.0.0"}))
    (layout / "index.json").write_bytes(encode_json({
        "schemaVersion": 2,
        "manifests": [{
            **manifest_descriptor,
            "annotations": {"org.opencontainers.image.ref.name": f"git-{revision}"},
            "platform": {"os": "linux", "architecture": "amd64"},
        }],
    }))
    return {
        "source_revision": revision,
        "parent_revision": parent,
        "base_image_id": config_digest,
        "base_local_manifest": sha256(manifest),
        "base_registry_digest_historical": BASE_REGISTRY_DIGEST,
        "platform": "linux/amd64",
        "image_id": config_descriptor["digest"],
        "local_manifest_digest": manifest_descriptor["digest"],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--storage", type=Path, required=True, help="Yoga Podman storage, read only")
    parser.add_argument("--repo", type=Path, required=True)
    parser.add_argument("--revision", required=True)
    parser.add_argument("--output", type=Path, required=True, help="local OCI archive path")
    args = parser.parse_args()

    with tempfile.TemporaryDirectory(dir=args.output.parent) as directory:
        temp = Path(directory)
        layout = temp / "layout"
        receipt = build(args, layout)
        archive = temp / "image.tar"
        with tarfile.open(archive, "w", format=tarfile.USTAR_FORMAT) as tar:
            for name in ("oci-layout", "index.json", "blobs"):
                tar.add(layout / name, arcname=name)
        with archive.open("rb") as stream:
            receipt["archive_sha256"] = hashlib.file_digest(stream, "sha256").hexdigest()
            stream.seek(0)
            with args.output.open("xb") as output:
                shutil.copyfileobj(stream, output)
    print(json.dumps(receipt, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
