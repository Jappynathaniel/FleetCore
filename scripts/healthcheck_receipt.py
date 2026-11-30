#!/usr/bin/env python3
"""Send one deterministic batch and require a committed receipt."""
import json, sys, time, urllib.request, uuid
base, device, token = sys.argv[1:4]
batch = {"batch_id": str(uuid.uuid4()), "events": [{"event_id": str(uuid.uuid4()), "observed_at_ms": int(time.time() * 1000), "latitude_e6": 12970000, "longitude_e6": 77590000, "speed_cm_s": 0}]}
request = urllib.request.Request(base.rstrip("/") + "/v1/telemetry/batches", data=json.dumps(batch).encode(), method="POST", headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"})
with urllib.request.urlopen(request, timeout=10) as response: receipt = json.load(response)
if receipt.get("batch_id") != batch["batch_id"] or receipt.get("outcome") != "committed": raise SystemExit("unexpected receipt: " + json.dumps(receipt, sort_keys=True))
print("receipt", receipt["batch_id"], receipt.get("inserted", 0), "inserted")
