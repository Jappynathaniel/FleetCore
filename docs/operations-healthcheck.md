# FleetCore health check and device triage

Run `bash scripts/healthcheck.sh` from the release directory. It checks the
API readiness endpoint, disk, memory, CPU load, Postgres reachability and size
growth, broker reachability, and a committed telemetry receipt. Keep the
device token in a protected environment; the script never prints it.

Example cron entry (every five minutes):

```cron
*/5 * * * * cd /opt/fleetcore && HEALTHCHECK_DEVICE_ID=healthcheck-device HEALTHCHECK_DEVICE_TOKEN='use-a-protected-secret-file' bash scripts/healthcheck.sh >> /var/log/fleetcore-healthcheck.log 2>&1
```

## Device stopped reporting

1. Run the health check. If API, database, or broker checks fail, restore the
   platform first and watch disk usage during any outage.
2. Check the device's last-seen time in the console and inspect its local
   outbox. Do not rotate credentials until the device is confirmed reachable.
3. Test the device credential with one small batch over HTTP. A committed
   receipt proves ingestion; a rejected receipt points to payload or ACL
   configuration.
4. For MQTT, confirm the device uses its own client ID and `devices/<id>/...`
   topics. The broker intentionally rejects cross-device topics and service
   client-ID impersonation.
5. If the device is offline, preserve its outbox and logs, fix network or
   power, then replay. Duplicate receipts are safe and expected after a
   reconnect.
6. Record the incident time, device ID, last committed receipt, and the
   corrective action before rotating credentials or deleting state.
