#!/usr/bin/env python3
"""Exercise fleet reads, event streaming, tenant boundaries, and synthetic scale."""

import concurrent.futures
import json
import os
import time
import urllib.request
import uuid

from product_acceptance import ORIGIN, ROOT, check, compose, request


def sql(statement):
    return compose(
        "exec", "-T", "db", "psql", "-U", "fleetcore", "-d", "fleetcore",
        "-v", "ON_ERROR_STOP=1", "-Atc", statement,
    ).stdout.strip()


def verify_mqtt_isolation(credential):
    import socket
    import struct

    def string(value):
        data = value.encode()
        return struct.pack("!H", len(data)) + data

    def packet(kind, payload):
        length, encoded = len(payload), bytearray()
        while True:
            byte = length % 128
            length //= 128
            encoded.append(byte | (128 if length else 0))
            if not length:
                return bytes([kind]) + encoded + payload

    with socket.create_connection(("localhost", int(os.environ.get("FLEETCORE_MQTT_PORT", "1883"))), timeout=10) as connection:
        reader = connection.makefile("rb")

        def receive():
            kind = reader.read(1)
            if not kind:
                raise AssertionError("MQTT connection closed unexpectedly")
            size, multiplier = 0, 1
            while True:
                byte = reader.read(1)[0]
                size += (byte & 127) * multiplier
                if not byte & 128:
                    break
                multiplier *= 128
            payload = reader.read(size)
            assert len(payload) == size
            return kind[0], payload

        # A device deliberately asks for the ingest service's client ID.
        connection.sendall(packet(0x10, string("MQTT") + bytes([5, 194, 0, 20, 0])
            + string("fleetcore-service") + string(credential["username"]) + string(credential["password"])))
        kind, payload = receive()
        assert kind == 0x20 and payload[1] == 0

        connection.sendall(packet(0x82, b"\x00\x01\x00" + string("devices/other-van/receipts") + b"\x00"))
        kind, payload = receive()
        assert kind == 0x90 and payload[-1] >= 128

        connection.sendall(packet(0x32, string("devices/other-van/telemetry") + b"\x00\x02\x00{}"))
        kind, payload = receive()
        assert kind == 0x40 and len(payload) >= 3 and payload[2] >= 128

        connection.sendall(packet(0x82, b"\x00\x03\x00" + string(credential["receipt_topic"]) + b"\x00"))
        kind, payload = receive()
        assert kind == 0x90 and payload[-1] == 0
        batch = {"batch_id": str(uuid.uuid4()), "events": [{
            "event_id": str(uuid.uuid4()), "observed_at_ms": 1795338400000,
            "latitude_e6": 12970000, "longitude_e6": 77590000, "speed_cm_s": 900,
        }]}
        connection.sendall(packet(0x32, string(credential["telemetry_topic"]) + b"\x00\x04\x00" + json.dumps(batch).encode()))
        while True:
            kind, payload = receive()
            if kind >> 4 == 3:
                topic_size = struct.unpack("!H", payload[:2])[0]
                receipt = json.loads(payload[3 + topic_size:])
                assert receipt["batch_id"] == batch["batch_id"] and receipt["outcome"] == "committed"
                break
        reader.close()
    print("PASS: MQTT topic isolation and service client-ID protection")


def verify(cookie, device, batch):
    check(401, request(ROOT + "fleet"))
    check(401, request(ROOT + "events"))
    empty = check(201, request(ROOT + "devices", "POST", {"id": "empty-van"}, cookie=cookie))[2]
    fleet = check(200, request(ROOT + "fleet", cookie=cookie))[2]
    assert next(row for row in fleet["vehicles"] if row["id"] == empty["id"])["latest"] is None

    foreign_session, foreign_key = uuid.uuid4().hex * 2, uuid.uuid4().hex
    foreign_user = str(uuid.uuid4())
    sql(
        "INSERT INTO tenants VALUES ('other-fleet', sha256('operator-fixture')); "
        f"INSERT INTO devices VALUES ('other-van', 'other-fleet', sha256('{foreign_key}')); "
        f"INSERT INTO product_users VALUES ('{foreign_user}', 'other-fleet', 'other-owner', 'fixture'); "
        f"INSERT INTO product_sessions VALUES (sha256('{foreign_session}'), '{foreign_user}', now() + interval '1 hour');"
    )
    other_cookie = "fleetcore_session=" + foreign_session
    assert [row["id"] for row in check(200, request(ROOT + "fleet", cookie=other_cookie))[2]["vehicles"]] == ["other-van"]
    for action in ("http", "mqtt", "simulation"):
        check(404, request(ROOT + "devices/van-1/" + action, "POST", cookie=other_cookie))
    check(404, request(ROOT + "devices/other-van/history", cookie=cookie))
    check(404, request(ROOT + "devices/van-1/history", cookie=other_cookie))
    check(400, request(ROOT + "devices/van-1/simulation", "POST", cookie=cookie))
    check(404, request(ROOT + "devices/fleetcore-service/http", "POST", cookie=cookie))

    changed = check(200, request(ROOT + "devices/van-1/http", "POST", cookie=cookie))[2]
    check(401, request("/v1/telemetry/batches", "POST", batch, token=device["http_token"]))
    device["http_token"] = changed["http_token"]

    events = [
        {**batch["events"][0], "event_id": str(uuid.UUID(int=index)), "observed_at_ms": 1795338400100}
        for index in (3, 1, 2)
    ]
    req = urllib.request.Request(ORIGIN + ROOT + "events", headers={"Cookie": cookie})
    with urllib.request.urlopen(req, timeout=20) as stream:
        assert stream.headers.get_content_type() == "text/event-stream"
        check(200, request("/v1/telemetry/batches", "POST", {
            "batch_id": str(uuid.uuid4()), "events": events,
        }, token=device["http_token"]))
        assert stream.readline().strip() == b"event: refresh"
        assert stream.readline().strip() == b"data: fleet"

    cursor, actual = None, []
    while True:
        path = ROOT + "devices/van-1/history?limit=2"
        if cursor:
            path += "&cursor=" + cursor
        page = check(200, request(path, cookie=cookie))[2]
        actual.extend(page["events"])
        cursor = page["next_cursor"]
        if not cursor:
            break
    assert [event["event_id"] for event in actual] == [str(uuid.UUID(int=i)) for i in (3, 2, 1)] + [batch["events"][0]["event_id"]]
    check(400, request(ROOT + "devices/van-1/history?limit=0", cookie=cookie))
    check(400, request(ROOT + "devices/van-1/history?cursor=bad", cookie=cookie))

    # Device identities are fixtures. Every latest state below travels through HTTP ingestion.
    fleet_token = uuid.uuid4().hex
    sql(
        "INSERT INTO devices (id, tenant_id, token_hash) "
        "SELECT 'load-' || lpad(i::text, 4, '0'), 'test-fleet', "
        f"sha256(convert_to('{fleet_token}' || i::text, 'UTF8')) FROM generate_series(1, 1000) AS i"
    )

    def publish(index):
        return check(200, request("/v1/telemetry/batches", "POST", {
            "batch_id": str(uuid.uuid4()), "events": [{
                **batch["events"][0],
                "event_id": str(uuid.uuid4()),
                "latitude_e6": 12970000 + index,
                "longitude_e6": 77590000 + index,
            }],
        }, token=fleet_token + str(index)))[2]

    started = time.monotonic()
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as executor:
        receipts = list(executor.map(publish, range(1, 1001)))
    assert all(receipt["inserted"] == 1 for receipt in receipts)
    pages, cursor = [], None
    while True:
        path = ROOT + "fleet" + ("?after=" + cursor if cursor else "")
        page = check(200, request(path, cookie=cookie))[2]
        pages.extend(page["vehicles"])
        cursor = page["next_cursor"]
        if not cursor:
            break
    assert len(pages) == 1002
    assert len({vehicle["id"] for vehicle in pages}) == 1002
    assert sum(vehicle["latest"] is not None for vehicle in pages) == 1001
    print(f"PASS: tenant isolation, SSE, ordering, pagination, 1000 synthetic devices ({time.monotonic() - started:.2f}s)")

    simulated = check(201, request(ROOT + "simulations", "POST", cookie=cookie))[2]
    path = ROOT + "devices/" + simulated["device_id"]
    check(200, request(path + "/simulation", "POST", cookie=cookie))
    check(400, request(path + "/mqtt", "POST", cookie=cookie))
    for _ in range(30):
        history = check(200, request(path + "/history", cookie=cookie))[2]
        if history["events"]:
            break
        time.sleep(1)
    else:
        raise AssertionError("Browser simulator did not deliver MQTT telemetry")
    check(202, request(path + "/simulation", "DELETE", cookie=cookie))
    print("PASS: browser-managed MQTT simulator")
