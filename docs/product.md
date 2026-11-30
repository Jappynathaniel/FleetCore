# FleetCore product

FleetCore is an independently developed Rust telemetry product. The first product loop is installation, owner setup, device registration, MQTT or HTTP ingestion, durable storage, live positions, and event history.

## Run locally

Install Docker with Compose v2 and BuildKit. From this directory, run:

```sh
docker compose -f compose.product.yaml up -d --build --wait
docker compose -f compose.product.yaml exec api fleetcore-admin setup-code
```

Open http://localhost:8080. Enter the code within fifteen minutes, choose a lowercase organization ID and username, and set an owner password of at least twelve characters. Generating a new code invalidates the previous one. The database transaction permits one successful installation claim.

Choose **Add simulator** in the fleet view. It creates a dedicated simulated vehicle and publishes a moving route near Bengaluru through MQTT every ten seconds. Select it in the device dropdown, use **Zoom to fleet**, and open its history. **Stop simulator** stops collection. A server restart stops managed simulators. Select a simulator and start it again to replay its existing SQLite outbox.

The product supports eight simultaneously running managed simulators and sixteen live console connections per application process. Simulators store unconfirmed observations on the persistent simulator-state volume. Monitor disk usage during extended outages.

Use FLEETCORE_HTTP_PORT and FLEETCORE_MQTT_PORT to choose different published ports. Both listeners bind to the host loopback address. Use the exact localhost origin when opening the console.

## Connect a device

Register a device using a globally unique lowercase ID containing letters, digits, or hyphens. Copy its HTTP bearer token. **Replace HTTP token** issues a replacement if a response was lost or a credential needs to change.

Enter the device ID in **Connect over MQTT**, then choose **Issue MQTT password**. Copy the returned username, password, publish topic, and receipt topic. The host is localhost and the default port is 1883. Both creation and rotation return the MQTT password once. A failed broker operation can be retried on the same device.

Use the same batch JSON for HTTP and MQTT. For HTTP, POST it to /v1/telemetry/batches with Authorization: Bearer followed by the device's HTTP token. For MQTT, publish it at QoS 1 to devices/DEVICE_ID/telemetry and subscribe at QoS 1 to devices/DEVICE_ID/receipts.

```json
{
  "batch_id": "99038c21-b426-4dd0-80bb-d10fc5a4c011",
  "events": [{
    "event_id": "1636a865-53b9-4252-83ab-b109d4f78482",
    "observed_at_ms": 1795338400000,
    "latitude_e6": 12971599,
    "longitude_e6": 77594566,
    "speed_cm_s": 900
  }]
}
```

A device retains a batch until a matching application receipt reports committed. A broker PUBACK alone does not establish a PostgreSQL commit. Keep batch and event IDs unchanged during retry. Reusing an event ID with changed data returns a conflict.

Browser sessions can query the fleet and history. Existing bearer-token read endpoints continue to use tenant operator credentials for integrations. Device credentials authorize ingestion.

## Storage and recovery

The product Compose project stores PostgreSQL data, database credentials, broker credentials, broker configuration, managed simulator outboxes, and external simulator outboxes in named volumes. Running down preserves them. Back up the database, broker state, credentials, and simulator outboxes together.

Take a stopped backup of all six volumes with Python 3 and the Docker CLI. Stop any external Compose simulator containers first. The helper checks for those writers, stops the API, broker, and database in order, archives their state with ownership preserved, then starts the source installation again. It refuses to overwrite a backup.

```sh
python3 scripts/product_backup.py backup /secure/path/fleetcore.tar.gz
```

Restore into a new project and choose unused published ports. The helper checks the archive and refuses a target whose volumes already exist. Use the same PostgreSQL major version.

```sh
FLEETCORE_HTTP_PORT=8081 FLEETCORE_MQTT_PORT=1884 python3 scripts/product_backup.py restore /secure/path/fleetcore.tar.gz --project fleetcore-restored
```

Verify organization access, device history, broker readiness, and simulator replay in the restored copy before using it.

A database-only logical backup can be made while PostgreSQL is running:

```sh
docker compose -f compose.product.yaml exec -T db pg_dump -U fleetcore -d fleetcore -Fc > fleetcore.dump
```

This dump includes owner password hashes and active sessions. Restrict access to backup files. Broker credentials and pending SQLite outboxes require their own volume snapshots.

Migrations run when the application connects. The current product migrations are additive. Before an upgrade, take a backup and retain the current application image and source bundle. Roll back an application image only when it supports the installed schema.

## Architecture decisions

- Keep one Axum process with modules for console sessions, fleet reads, simulator management, and broker administration. Reuse the existing ingestion workers, writers, receipts, and cursor history logic.
- Use PostgreSQL as the authoritative telemetry store. Latest state orders by observed_at_ms and event_id. History uses the same indexed order.
- Publish bounded in-process invalidations after a successful commit. The console refreshes tenant-scoped REST snapshots after live events and reconnects. This live path supports one API process. Multi-process delivery needs shared invalidation before deployment across replicas.
- Serve browser modules and the public-domain map locally. The console uses native browser JavaScript for this first slice.
- Use Argon2id password hashes, hashed random session credentials, HttpOnly SameSite cookies, and exact-origin checks for mutations. Sessions expire after twelve hours and each user has at most eight active sessions.
- Use Mosquitto Dynamic Security with exact-device topic ACLs. Bind broker client IDs to authenticated usernames. Give the service health check its own identity.
- Keep devices globally unique because their IDs form MQTT usernames and topics. Simulator identities are explicitly recorded and their broker credentials are managed through simulator controls.

## Reference provenance

Fleetbase v0.8.1 was checked out separately at 022238c58c552ec90883cbadaa281600b0256eea, including fourteen pinned submodules. Its organization onboarding, vehicle tracking, package registration, and deployment were studied as product references. FleetCore's implementation was written in the existing Rust repository.

The Fleetbase reference checkout lives outside this repository. The FleetCore base used for this work was 2adc5f5975e6373ebf4a34aba96ae2847cbf063f.

## Verification and release gate

Run scripts/product_acceptance.py against a fresh disposable product project. It creates the first organization, checks concurrent setup, HTTP credentials, cross-tenant reads and mutations, ordered history, live invalidations, one thousand synthetic HTTP device states, MQTT credential rotation, simulator delivery, and replay after restarts.

Run scripts/ci_acceptance.sh for the existing four writer/admission configurations and database crash replay. The original benchmark harness remains available through compose.bench.yaml.

Before a public release, finish browser interaction and layout checks and record the test logs, restore result, fresh benchmark results, and source bundle hashes. A source snapshot with uncommitted changes identifies that fact in its release manifest.

Create a reproducible source snapshot with `python3 scripts/package_release.py`. The ZIP contains the Compose files, source, lockfile, locally served assets, docs, and a manifest with the base commit and every source file's SHA256. Extract it, enter the fleetcore directory, and use the product Compose command above. Runtime volumes and credentials are excluded by the repository ignore rules.
