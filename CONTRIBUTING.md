# Contributing to FleetCore

Open an issue describing the operator workflow, expected result, and a reproducible example. Keep changes focused enough to review and preserve the telemetry receipt and replay contract.

Use Rust 1.95 and Docker Compose v2. Run the checks from the repository root.

```sh
cargo fmt --all --check
cargo clippy --locked --all-targets --all-features -- -D warnings
cargo test --locked --all-targets --all-features
cargo test --locked --doc
```

Use a disposable Docker project for the integration tests. The acceptance matrix deletes only its own CI project volumes.

```sh
sh scripts/ci_acceptance.sh
COMPOSE_PROJECT_NAME=fleetcore-product-test FLEETCORE_HTTP_PORT=18083 FLEETCORE_MQTT_PORT=18884 docker compose -f compose.product.yaml up -d --build --wait
COMPOSE_PROJECT_NAME=fleetcore-product-test FLEETCORE_HTTP_PORT=18083 FLEETCORE_MQTT_PORT=18884 python3 scripts/product_acceptance.py
```

Contributions are licensed under the repository's MIT license. Include dependency licenses when introducing packages or assets. Share reproducible benchmark settings and raw measurements with performance claims.
