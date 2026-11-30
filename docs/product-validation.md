# Product validation

The product source was checked on November 22, 2026, using base commit 2adc5f5975e6373ebf4a34aba96ae2847cbf063f plus the working-tree changes identified by the source release manifest.

| Gate | Result | Evidence |
| --- | --- | --- |
| Rust formatting, Clippy, unit and doc tests | Passed | runs/product/quality-final.log |
| Concurrent installation claim and owner sign-in | Passed | scripts/product_acceptance.py and runs/product/acceptance.log |
| HTTP and MQTT credential rotation and retry | Passed | scripts/product_acceptance.py |
| Tenant-scoped fleet and history, ordering, and pagination | Passed | scripts/product_fleet_check.py |
| 1,000 synthetic device states through HTTP ingestion | Passed | All events committed and all devices returned through paginated fleet reads |
| Commit-triggered SSE invalidation | Passed | Live connection received a refresh after a committed batch |
| Managed MQTT simulator | Passed | Simulator delivered through the broker and exposed history |
| MQTT cross-device topic denial and client-ID spoof protection | Passed | runs/product/mqtt-isolation.log |
| Existing four writer/admission combinations and in-flight database crash replay | Passed | runs/product/regression-final.log |
| API, broker, and database restart with replay | Passed | runs/product/acceptance.log |
| Stopped backup and fresh-project restore | Passed | Record hashes matched for users, tenants, devices, telemetry, and simulator identities |
| Browser rendering and interaction | Blocked | Computer Use reported unavailable native and browser hosts |

The console has native browser modules and a locally served Natural Earth base map. Static JavaScript syntax and the HTML ID validation patterns were checked. Visual layout, keyboard navigation, and browser interactions require a working browser automation host before a public release.

## Synthetic ingestion measurements

The existing reconnect harness ran one warm-up and three measured trials. Each measured trial used 1,000 synthetic devices and 360,000 events over HTTP, prepared UNNEST writes, and aggregate concurrency 16. Every measured trial reconciled all event fields and reported zero retries.

The median measured drain was 5.85 seconds and throughput was 61,505 committed events per second. Medians of trial confirmation p50, p95, and p99 were 95.2, 166.8, and 188.4 milliseconds. Scheduled-arrival p99 was 5.76 seconds. Median WAL volume was 159,961,872 bytes.

These measurements exercise the existing ingestion harness with the console disabled. They describe this local synthetic workload. The 1,000-device product acceptance check separately exercised fleet snapshots and SSE.

The host used WSL2 Linux 6.18.33.2, an AMD Ryzen 7 170 processor exposing 16 logical CPUs, approximately 7.4 GiB of guest RAM, Docker 29.1.3, and Docker Compose 2.40.3. The harness limited PostgreSQL to two CPUs and 1 GiB, and each API and generator to two CPUs and 768 MiB. PostgreSQL was 17.12 with synchronous_commit enabled. CPU and memory samples use Docker stats units and are samples during the trials.

Raw results are in [2026-11-22-ingestion.jsonl](benchmarks/2026-11-22-ingestion.jsonl) and [2026-11-22-resources.jsonl](benchmarks/2026-11-22-resources.jsonl). Reproduce with the existing benchmark Compose stack and these runner arguments.

```sh
docker compose -f compose.bench.yaml up -d --build --wait api-copy
docker compose -f compose.bench.yaml run -T --rm benchmark --mode unnest --scenario reconnect --layer http --trials 3 --concurrency 16
```

The first release remains gated on the browser checks above and a final dependency notice review for any distributed binary images. The source ZIP records its base revision, working-tree status, and every included file hash.
