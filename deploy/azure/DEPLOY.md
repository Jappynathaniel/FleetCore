# Azure single-VM deployment

This is the smallest documented production-like target for FleetCore: one
Ubuntu 24.04 VM, Docker Compose, and Caddy terminating HTTPS. It is intended
for a demo or hiring window, not a highly available fleet.

## Prerequisites

Install Azure CLI, then authenticate and select the subscription:

```sh
az login
az account set --subscription '<subscription-id-or-name>'
az account show --query '{subscription:id,tenant:tenantId}' -o table
```

This checkout was audited on 2026-11-30 and `az` was not installed or
authenticated, so no cloud resources were created from this environment.

## Create the VM

Replace the resource group, region, and DNS label. `Standard_B1s` is the
smallest generally available Linux size; confirm current free-tier eligibility
for your subscription before creating it.

```sh
az group create --name fleetcore-demo-rg --location eastus
az vm create --resource-group fleetcore-demo-rg --name fleetcore-demo \
  --image Ubuntu2404 --size Standard_B1s --admin-username fleetcore \
  --generate-ssh-keys --public-ip-sku Standard \
  --public-ip-address-dns-name fleetcore-demo-<unique-label>
az vm open-port --resource-group fleetcore-demo-rg --name fleetcore-demo --port 80 --priority 1001
az vm open-port --resource-group fleetcore-demo-rg --name fleetcore-demo --port 443 --priority 1002
az vm open-port --resource-group fleetcore-demo-rg --name fleetcore-demo --port 1883 --priority 1003
az vm show -d --resource-group fleetcore-demo-rg --name fleetcore-demo --query publicIps -o tsv
```

Only expose MQTT/1883 when devices cannot use a private network; prefer an
MQTT-TLS listener or a security-group allow-list for real devices.

## Install and run

Point a DNS A record at the returned IP, then copy the repository and install
Docker on the VM:

```sh
ssh fleetcore@<public-ip>
sudo apt-get update && sudo apt-get install -y docker.io docker-compose-v2 caddy
sudo usermod -aG docker "$USER" && newgrp docker
git clone https://github.com/Jappynathaniel/FleetCore.git
cd FleetCore
```

Create a small Caddyfile, substituting the real hostname:

```caddyfile
fleet.example.com {
  reverse_proxy 127.0.0.1:8080
}
```

Run `sudo cp Caddyfile /etc/caddy/Caddyfile && sudo systemctl reload caddy`,
then start FleetCore with `CONSOLE_ORIGIN=https://fleet.example.com` and a
loopback HTTP bind. Caddy obtains and renews the certificate automatically.
Keep Grafana and Prometheus loopback-only; do not publish their ports.

## Verify and tear down

```sh
docker compose -f compose.product.yaml up -d --build --wait
HEALTHCHECK_DEVICE_ID=healthcheck-device HEALTHCHECK_DEVICE_TOKEN='<protected-token>' bash scripts/healthcheck.sh
docker compose -f compose.product.yaml logs --since=10m api broker
```

When the demo is finished, remove the resource group to stop billing:

```sh
az group delete --name fleetcore-demo-rg --yes --no-wait
```
