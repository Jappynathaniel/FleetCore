#!/bin/sh
set -eu

config=/mosquitto/data/dynamic-security.json
marker=/mosquitto/data/fleetcore-initialized
admin=fleetcore-mqtt-admin
password=$(cat /mqtt-secrets/admin)

if [ ! -s "$config" ]; then
    umask 077
    mosquitto_ctrl dynsec init "$config" "$admin" "$password"
    chown mosquitto:mosquitto "$config"
fi

if [ ! -f "$marker" ]; then
    mosquitto -c /fleetcore/product-mosquitto.conf &
    pid=$!
    trap 'kill "$pid" 2>/dev/null || true; wait "$pid" || true' EXIT
    trap 'exit 1' INT TERM

    control() {
        mosquitto_ctrl -h localhost -u "$admin" -P "$password" dynsec "$@"
    }

    attempts=0
    until control getDefaultACLAccess >/dev/null 2>&1; do
        attempts=$((attempts + 1))
        test "$attempts" -lt 10
        sleep 1
    done

    control setDefaultACLAccess publishClientReceive deny
    control deleteClient fleetcore-service >/dev/null 2>&1 || true
    control deleteRole fleetcore-service >/dev/null 2>&1 || true
    control deleteClient fleetcore-health >/dev/null 2>&1 || true
    control deleteRole fleetcore-health >/dev/null 2>&1 || true
    control createRole fleetcore-service
    control addRoleACL fleetcore-service subscribeLiteral 'devices/+/telemetry' allow 1
    control addRoleACL fleetcore-service publishClientReceive 'devices/+/telemetry' allow 1
    control addRoleACL fleetcore-service publishClientSend 'devices/+/receipts' allow 1
    control addRoleACL fleetcore-service publishClientSend fleetcore/health allow 1
    control createClient fleetcore-service -p "$(cat /mqtt-secrets/service)"
    control addClientRole fleetcore-service fleetcore-service 1
    control createRole fleetcore-health
    control addRoleACL fleetcore-health publishClientSend fleetcore/health allow 1
    control createClient fleetcore-health -p "$(cat /mqtt-secrets/service)"
    control addClientRole fleetcore-health fleetcore-health 1
    kill "$pid"
    wait "$pid"
    touch "$marker"
    trap - EXIT INT TERM
fi

exec mosquitto -c /fleetcore/product-mosquitto.conf
