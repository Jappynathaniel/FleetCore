#!/usr/bin/env python3
"""Package the current source tree with per-file hashes and revision metadata."""

import argparse
import hashlib
import json
import pathlib
import subprocess
import zipfile

SOURCE_DIRECTORIES = {"src", "console", "docs", "deploy", "scripts", "migrations", ".github"}
SOURCE_FILES = {
    "Cargo.toml", "Cargo.lock", "Dockerfile", "LICENSE", "README.md",
    "CONTRIBUTING.md", "SECURITY.md", "THIRD_PARTY_NOTICES.md",
    ".dockerignore", ".gitattributes", ".gitignore",
    "compose.yaml", "compose.bench.yaml", "compose.mqtt-bench.yaml", "compose.product.yaml", "compose.observability.yaml",
}


def git(*args):
    return subprocess.check_output(["git", *args], text=True).strip()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=pathlib.Path, default=pathlib.Path("dist/fleetcore-source.zip"))
    args = parser.parse_args()
    root = pathlib.Path(git("rev-parse", "--show-toplevel")).resolve()
    output = args.output.resolve()
    output.parent.mkdir(parents=True, exist_ok=True)
    paths = git("ls-files", "--cached", "--others", "--exclude-standard", "-z").split("\0")
    payloads = {}
    for name in sorted(set(filter(None, paths))):
        path = root / name
        if not path.is_file() or path.resolve() == output or name.startswith("dist/"):
            continue
        if path.is_symlink():
            raise SystemExit(f"Release source contains a symbolic link: {name}")
        filename = path.name.lower()
        if pathlib.PurePosixPath(name).parts[0] not in SOURCE_DIRECTORIES and name not in SOURCE_FILES:
            raise SystemExit(f"Unrecognized release source file: {name}")
        if (
            filename in (".env", "key", "credentials", "secrets.json", "credentials.json")
            or filename.startswith(".env.")
            or filename.endswith((
                ".sqlite", ".sqlite-shm", ".sqlite-wal", ".dump", ".backup", ".bak",
                ".tar", ".tar.gz", ".tgz", ".zip", ".pem", ".key", ".p12", ".pfx",
            ))
        ):
            raise SystemExit(f"Release source contains a credential or runtime file: {name}")
        payloads[name] = path.read_bytes()
    manifest = {
        "base_commit": git("rev-parse", "HEAD"),
        "working_tree_modified": bool(git("status", "--porcelain")),
        "files": {name: hashlib.sha256(data).hexdigest() for name, data in payloads.items()},
    }
    payloads["release-manifest.json"] = (json.dumps(manifest, indent=2) + "\n").encode()
    with zipfile.ZipFile(output, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for name, data in sorted(payloads.items()):
            info = zipfile.ZipInfo("fleetcore/" + name, date_time=(1980, 1, 1, 0, 0, 0))
            info.compress_type = zipfile.ZIP_DEFLATED
            info.external_attr = 0o100644 << 16
            archive.writestr(info, data)
    print(f"{output} ({len(payloads)} files)")
    print("SHA256 " + hashlib.sha256(output.read_bytes()).hexdigest())


if __name__ == "__main__":
    main()
