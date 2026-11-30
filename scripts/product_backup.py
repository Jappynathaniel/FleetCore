#!/usr/bin/env python3
"""Back up or restore all product volumes while the application is stopped."""

import argparse
import json
import os
import pathlib
import subprocess
import tarfile


IMAGE = "postgres:17.12-bookworm"


def run(*args, **kwargs):
    return subprocess.run(args, check=True, **kwargs)


def configuration(project):
    command = ["docker", "compose", "-f", "compose.product.yaml", "--profile", "tools"]
    if project:
        command += ["-p", project]
    data = json.loads(subprocess.check_output([*command, "config", "--format", "json"]))
    return command, {key: value["name"] for key, value in data["volumes"].items()}, data["name"]


def volume_command(volumes, readonly):
    command = ["docker", "run", "--rm"]
    if not readonly:
        command.append("-i")
    command += ["--user", "0", "--entrypoint", "tar"]
    for key, name in volumes.items():
        mount = f"type=volume,source={name},target=/snapshot/{key}"
        command += ["--mount", mount + (",readonly" if readonly else "")]
    return command + [IMAGE]


def backup(command, volumes, path, project):
    simulators = subprocess.check_output([
        "docker", "ps", "-q",
        "--filter", f"label=com.docker.compose.project={project}",
        "--filter", "label=com.docker.compose.service=simulator",
    ], text=True).strip()
    if simulators:
        raise SystemExit("Stop external Compose simulator containers before taking a backup.")
    ids = subprocess.check_output([*command, "ps", "-q", "api", "broker", "db"], text=True).split()
    if len(ids) != 3:
        raise SystemExit("Start the product API, broker, and database before taking a backup.")
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    complete = False
    try:
        run(*command, "stop", "api")
        run(*command, "stop", "broker", "db")
        with os.fdopen(descriptor, "wb") as output:
            descriptor = None
            run(*volume_command(volumes, True), "-czf", "-", "-C", "/snapshot", ".", stdout=output)
        complete = True
    finally:
        if descriptor is not None:
            os.close(descriptor)
        if not complete:
            path.unlink(missing_ok=True)
        run(*command, "up", "-d", "--wait", "api")
    print(f"Backup created at {path}")


def restore(command, volumes, path):
    # Validate the archive before creating a destination volume.
    with tarfile.open(path, "r:gz") as archive:
        found = set()
        for member in archive:
            parts = pathlib.PurePosixPath(member.name).parts
            if not parts:
                continue
            if member.name.startswith("/") or ".." in parts or parts[0] not in volumes:
                raise SystemExit(f"Unexpected archive path: {member.name}")
            if not (member.isdir() or member.isfile()):
                raise SystemExit(f"Unsupported archive entry: {member.name}")
            found.add(parts[0])
        if found != set(volumes):
            raise SystemExit("The archive does not contain all product volumes.")
    for name in volumes.values():
        result = subprocess.run(["docker", "volume", "inspect", name], capture_output=True)
        if result.returncode == 0:
            raise SystemExit(f"Restore requires a new project. Volume already exists: {name}")
    for name in volumes.values():
        run("docker", "volume", "create", name, stdout=subprocess.DEVNULL)
    with path.open("rb") as data:
        run(*volume_command(volumes, False), "-xzf", "-", "-C", "/snapshot", stdin=data)
    run(*command, "up", "-d", "--wait", "api")
    print("Restore complete. Verify organization access and telemetry before using this copy.")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["backup", "restore"])
    parser.add_argument("archive", type=pathlib.Path)
    parser.add_argument("--project")
    args = parser.parse_args()
    if args.action == "restore" and not args.project:
        parser.error("restore requires --project with a new Compose project name")
    run("docker", "info", stdout=subprocess.DEVNULL)
    command, volumes, project = configuration(args.project)
    if args.action == "backup":
        backup(command, volumes, args.archive.resolve(), project)
    else:
        restore(command, volumes, args.archive.resolve())


if __name__ == "__main__":
    main()
