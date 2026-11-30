use std::{sync::Arc, time::Duration};

use anyhow::{Context, ensure};
use rumqttc::{AsyncClient, Event, EventLoop, Packet, QoS, SubscribeReasonCode};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::transport::mqtt_options;

pub const ADMIN: &str = "fleetcore-mqtt-admin";
const COMMAND: &str = "$CONTROL/dynamic-security/v1";
const RESPONSE: &str = "$CONTROL/dynamic-security/v1/response";

#[derive(Clone)]
pub struct BrokerAdmin {
    host: String,
    port: u16,
    password: Arc<str>,
    provisioning: Arc<Mutex<()>>,
}

impl BrokerAdmin {
    pub fn new(host: String, port: u16, password: String) -> Self {
        Self {
            host,
            port,
            password: Arc::from(password.trim()),
            provisioning: Arc::new(Mutex::new(())),
        }
    }

    pub async fn issue(&self, device: &str, password: &str) -> anyhow::Result<()> {
        let _guard = self
            .provisioning
            .try_lock()
            .context("broker provisioning is busy")?;
        tokio::time::timeout(Duration::from_secs(8), self.provision(device, password))
            .await
            .context("broker provisioning timed out")?
    }

    async fn provision(&self, device: &str, password: &str) -> anyhow::Result<()> {
        let options = mqtt_options(
            format!("fleetcore-provision-{}", Uuid::new_v4().simple()),
            self.host.clone(),
            self.port,
            ADMIN.into(),
            self.password.to_string(),
        );
        let (client, mut events) = AsyncClient::new(options, 4);
        client.subscribe(RESPONSE, QoS::AtLeastOnce).await?;
        loop {
            if let Event::Incoming(Packet::SubAck(ack)) = events.poll().await? {
                ensure!(
                    matches!(
                        ack.return_codes.as_slice(),
                        [SubscribeReasonCode::Success(_)]
                    ),
                    "broker denied the management subscription"
                );
                break;
            }
        }

        let role = format!("fleetcore-device-{device}");
        let telemetry = format!("devices/{device}/telemetry");
        let receipts = format!("devices/{device}/receipts");
        let response = command(
            &client,
            &mut events,
            json!({
                "command": "createRole",
                "rolename": role,
                "acls": [
                    {"acltype": "publishClientSend", "topic": telemetry, "allow": true},
                    {"acltype": "subscribeLiteral", "topic": receipts, "allow": true},
                    {"acltype": "publishClientReceive", "topic": receipts, "allow": true},
                ],
            }),
        )
        .await?;
        ensure!(
            matches!(
                response.error.as_deref(),
                None | Some("Role already exists")
            ),
            "broker refused the device role"
        );
        let response = command(
            &client,
            &mut events,
            json!({
                "command": "createClient",
                "username": device,
                "password": password,
                "roles": [{"rolename": role}],
            }),
        )
        .await?;
        match response.error.as_deref() {
            None => Ok(()),
            Some("Client already exists") => {
                let existing = command(
                    &client,
                    &mut events,
                    json!({
                        "command": "getClient", "username": device,
                    }),
                )
                .await?;
                ensure!(
                    existing
                        .data
                        .pointer("/client/roles")
                        .and_then(Value::as_array)
                        .is_some_and(|roles| roles.len() == 1 && roles[0]["rolename"] == role),
                    "the broker username is reserved"
                );
                let response = command(
                    &client,
                    &mut events,
                    json!({
                        "command": "setClientPassword", "username": device, "password": password,
                    }),
                )
                .await?;
                ensure!(
                    response.error.is_none(),
                    "broker refused credential rotation"
                );
                Ok(())
            }
            Some(_) => anyhow::bail!("broker refused device creation"),
        }
    }
}

#[derive(Deserialize)]
struct Replies {
    responses: Vec<Reply>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Reply {
    correlation_data: Option<String>,
    error: Option<String>,
    #[serde(default)]
    data: Value,
}

async fn command(
    client: &AsyncClient,
    events: &mut EventLoop,
    mut value: Value,
) -> anyhow::Result<Reply> {
    let nonce = Uuid::new_v4().to_string();
    value["correlationData"] = json!(nonce);
    client
        .publish(
            COMMAND,
            QoS::AtLeastOnce,
            false,
            serde_json::to_vec(&json!({"commands": [value]}))?,
        )
        .await?;
    loop {
        if let Event::Incoming(Packet::Publish(packet)) = events.poll().await?
            && packet.topic == RESPONSE
            && let Ok(replies) = serde_json::from_slice::<Replies>(&packet.payload)
            && let Some(reply) = replies
                .responses
                .into_iter()
                .find(|reply| reply.correlation_data.as_deref() == Some(nonce.as_str()))
        {
            return Ok(reply);
        }
    }
}
