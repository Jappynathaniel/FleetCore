#!/usr/bin/env python3
"""Verify the browser setup API on a fresh, disposable product Compose project."""

import concurrent.futures
import json
import os
import subprocess
import urllib.error
import urllib.request
import uuid

COMPOSE = ["docker", "compose", "-f", "compose.product.yaml"]
ORIGIN = "http://localhost:" + os.environ.get("FLEETCORE_HTTP_PORT", "8080")
ROOT = "/v1/console/"


def request(path, method="GET", data=None, *, cookie=None, token=None, origin=ORIGIN):
    headers = {"Origin": origin}
    if cookie:
        headers["Cookie"] = cookie
    if token:
        headers["Authorization"] = f"Bearer {token}"
    if data is not None:
        headers["Content-Type"] = "application/json"
    body = json.dumps(data).encode() if data is not None else None
    req = urllib.request.Request(ORIGIN + path, data=body, headers=headers, method=method)
    try:
        response = urllib.request.urlopen(req, timeout=15)
    except urllib.error.HTTPError as error:
        response = error
    with response:
        content = response.read()
        if response.headers.get_content_type() == "application/json":
            content = json.loads(content)
        return response.status, response.headers, content


def compose(*args, check=True, env=None):
    return subprocess.run(
        [*COMPOSE, *args], capture_output=True, text=True, check=check, timeout=90, env=env
    )


def check(status, result):
    if result[0] != status:
        raise AssertionError(f"expected HTTP {status}, received {result[0]}: {result[2]}")
    return result


def flush_mqtt(credential):
    return compose(
        "run", "--rm", "-T", "-e", "DEVICE_ID", "-e", "DEVICE_TOKEN",
        "simulator", "flush", "--via", "mqtt", "--attempts", "1",
        env={**os.environ, "DEVICE_ID": credential["username"], "DEVICE_TOKEN": credential["password"]},
        check=False,
    )


def main():
    assert check(200, request(ROOT + "installation"))[2] == {"claimed": False, "owner": None}
    assert b"Set up FleetCore" in check(200, request("/"))[2]
    check(401, request(ROOT + "devices", "POST", {"id": "van-1"}))

    admin = ["exec", "-T", "api", "fleetcore-admin", "setup-code"]
    old_code = compose(*admin).stdout.strip()
    code = compose(*admin).stdout.strip()
    assert len(code) == 64 and old_code != code
    owner = {"organization": "test-fleet", "username": "test-owner", "password": uuid.uuid4().hex}
    check(403, request(ROOT + "setup", "POST", {**owner, "code": code}, origin="https://other.invalid"))
    check(401, request(ROOT + "setup", "POST", {**owner, "code": old_code}))
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as executor:
        def claim(_):
            return request(ROOT + "setup", "POST", {**owner, "code": code})
        outcomes = list(executor.map(claim, range(2)))
    winners = [result for result in outcomes if result[0] == 201]
    assert len(winners) == 1 and all(result[0] in (201, 401, 409) for result in outcomes)
    headers = winners[0][1]
    assert "HttpOnly" in headers["Set-Cookie"] and "SameSite=Strict" in headers["Set-Cookie"]
    cookie = headers["Set-Cookie"].split(";", 1)[0]
    assert compose(*admin, check=False).returncode != 0
    assert check(200, request(ROOT + "installation", cookie=cookie))[2]["owner"]["tenant_id"] == "test-fleet"

    _, headers, device = check(201, request(ROOT + "devices", "POST", {"id": "van-1"}, cookie=cookie))
    assert headers["Cache-Control"] == "no-store"
    check(409, request(ROOT + "devices", "POST", {"id": "van-1"}, cookie=cookie))
    batch = {
        "batch_id": str(uuid.uuid4()),
        "events": [
            {
                "event_id": str(uuid.uuid4()),
                "observed_at_ms": 1795338400000,
                "latitude_e6": 12500000,
                "longitude_e6": 77000000,
                "speed_cm_s": 1000,
            }
        ],
    }
    receipt = check(200, request(
        "/v1/telemetry/batches", "POST", batch, token=device["http_token"]
    ))[2]
    assert receipt["outcome"] == "committed" and receipt["inserted"] == 1
    from product_fleet_check import verify
    verify(cookie, device, batch)
    check(404, request(ROOT + "devices/unknown/mqtt", "POST", cookie=cookie))
    mqtt = check(200, request(ROOT + "devices/van-1/mqtt", "POST", cookie=cookie))[2]
    assert mqtt["telemetry_topic"] == "devices/van-1/telemetry"
    assert mqtt["receipt_topic"] == "devices/van-1/receipts"
    from product_fleet_check import verify_mqtt_isolation
    verify_mqtt_isolation(mqtt)
    compose("run", "--rm", "-T", "-e", "DEVICE_ID=van-1", "simulator", "generate", "--events", "1")
    delivered = flush_mqtt(mqtt)
    assert delivered.returncode == 0, delivered.stderr
    assert any(json.loads(line).get("inserted") == 1 for line in delivered.stdout.splitlines())
    replacement = check(200, request(ROOT + "devices/van-1/mqtt", "POST", cookie=cookie))[2]
    assert replacement["password"] != mqtt["password"]
    compose("run", "--rm", "-T", "-e", "DEVICE_ID=van-1", "simulator", "generate", "--events", "1")
    assert flush_mqtt(mqtt).returncode != 0

    check(204, request(ROOT + "session", "DELETE", cookie=cookie))
    check(401, request(ROOT + "devices", "POST", {"id": "van-2"}, cookie=cookie))

    compose("stop", "api", "db", "broker")
    compose("up", "-d", "--wait", "api")
    check(204, request("/health/ready"))

    assert check(200, request(ROOT + "installation"))[2] == {"claimed": True, "owner": None}
    login = {key: owner[key] for key in ("username", "password")}
    check(401, request(ROOT + "session", "POST", {**login, "password": "incorrect-password"}))
    check(204, request(ROOT + "session", "POST", login))
    replay = check(200, request(
        "/v1/telemetry/batches", "POST", batch, token=device["http_token"]
    ))[2]
    assert replay["outcome"] == "committed" and replay["duplicates"] == 1
    delivered = flush_mqtt(replacement)
    assert delivered.returncode == 0, delivered.stderr
    assert any(json.loads(line).get("inserted") == 1 for line in delivered.stdout.splitlines())
    print("PASS: one-time setup, HTTP and MQTT credentials, rotation, sign-in, and replay after restart")


if __name__ == "__main__":
    main()
