use std::{collections::HashMap, process::Stdio, sync::Arc};

use axum::{
    Json, Router,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::Response,
    routing::post,
};
use serde::Serialize;
use tokio::{process::Command, sync::Mutex};
use tokio_util::sync::CancellationToken;

use super::{Console, Error, database_error, no_store, require_owner, token, validate_id};

pub(super) type Simulations = Arc<Mutex<HashMap<String, CancellationToken>>>;

#[derive(Serialize)]
struct Simulation {
    device_id: String,
    running: bool,
}

pub(super) fn routes() -> Router<Console> {
    Router::new()
        .route("/v1/console/simulations", post(create))
        .route(
            "/v1/console/devices/{id}/simulation",
            post(start).delete(stop),
        )
}

async fn create(State(console): State<Console>, headers: HeaderMap) -> Result<Response, Error> {
    console.check_origin(&headers)?;
    let owner = require_owner(&console, &headers).await?;
    if console.simulations.lock().await.len() >= 8 {
        return Err((
            StatusCode::TOO_MANY_REQUESTS,
            "Stop a simulator before adding another.",
        ));
    }
    let id = format!("sim-{}", uuid::Uuid::new_v4().simple());
    let mut tx = console.store.pool.begin().await.map_err(database_error)?;
    sqlx::query("INSERT INTO devices (id, tenant_id, token_hash) VALUES ($1, $2, sha256(convert_to($3, 'UTF8')))")
        .bind(&id).bind(owner.tenant_id).bind(token())
        .execute(&mut *tx).await.map_err(database_error)?;
    sqlx::query("INSERT INTO product_simulators (device_id) VALUES ($1)")
        .bind(&id)
        .execute(&mut *tx)
        .await
        .map_err(database_error)?;
    tx.commit().await.map_err(database_error)?;
    match start(State(console), Path(id.clone()), headers).await {
        Err((StatusCode::SERVICE_UNAVAILABLE, message)) => Ok(no_store((
            StatusCode::ACCEPTED,
            Json(serde_json::json!({"device_id": id, "running": false, "message": message})),
        ))),
        result => result,
    }
}

async fn authorize(console: &Console, headers: &HeaderMap, id: &str) -> Result<(), Error> {
    console.check_origin(headers)?;
    validate_id(id)?;
    let owner = require_owner(console, headers).await?;
    let device = console.store.by_id(id).await.map_err(database_error)?;
    if device.is_none_or(|device| device.tenant_id != owner.tenant_id) {
        return Err((StatusCode::NOT_FOUND, "Device not found."));
    }
    if id.starts_with("fleetcore-") {
        return Err((StatusCode::BAD_REQUEST, "This device ID is reserved."));
    }
    let simulated: bool =
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM product_simulators WHERE device_id = $1)")
            .bind(id)
            .fetch_one(&console.store.pool)
            .await
            .map_err(database_error)?;
    if !simulated {
        return Err((
            StatusCode::BAD_REQUEST,
            "Select a simulator device to use this control.",
        ));
    }
    Ok(())
}

async fn start(
    State(console): State<Console>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Result<Response, Error> {
    authorize(&console, &headers, &id).await?;
    let broker = console.broker.as_ref().ok_or((
        StatusCode::SERVICE_UNAVAILABLE,
        "The MQTT broker is unavailable.",
    ))?;
    let mut simulations = console.simulations.clone().try_lock_owned().map_err(|_| {
        (
            StatusCode::TOO_MANY_REQUESTS,
            "Another simulator is starting. Try again.",
        )
    })?;
    if simulations.contains_key(&id) {
        return Ok(no_store(Json(Simulation {
            device_id: id,
            running: true,
        })));
    }
    if simulations.len() >= 8 {
        return Err((
            StatusCode::TOO_MANY_REQUESTS,
            "Stop a simulator before starting another.",
        ));
    }
    let password = token();
    broker.issue(&id, &password).await.map_err(|error| {
        tracing::warn!(%error, "simulator provisioning failed");
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "Could not provision the simulator. Retry when MQTT is ready.",
        )
    })?;
    let binary = std::env::current_exe()
        .map_err(|_| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "Simulator path unavailable.",
            )
        })?
        .with_file_name(if cfg!(windows) {
            "simulator.exe"
        } else {
            "simulator"
        });
    let mut child = Command::new(binary)
        .args(["drive", "--via", "mqtt"])
        .env("DEVICE_ID", &id)
        .env("DEVICE_TOKEN", password)
        .env(
            "OUTBOX_URL",
            format!("sqlite:///state/simulator-{id}.sqlite"),
        )
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .map_err(|error| {
            tracing::warn!(%error, "simulator process could not start");
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "The simulator could not start.",
            )
        })?;
    let cancel = CancellationToken::new();
    simulations.insert(id.clone(), cancel.clone());
    drop(simulations);
    let key = id.clone();
    tokio::spawn(async move {
        tokio::select! {
            status = child.wait() => {
                if !status.is_ok_and(|status| status.success()) {
                    tracing::warn!(device = %key, "simulator exited before it was stopped");
                }
            }
            _ = cancel.cancelled() => { let _ = child.kill().await; }
            _ = console.stopping.cancelled() => { let _ = child.kill().await; }
        }
        console.simulations.lock().await.remove(&key);
        if let Ok(Some(device)) = console.store.by_id(&key).await {
            let _ = console.updates.send(device.tenant_id);
        }
    });
    Ok(no_store((
        StatusCode::CREATED,
        Json(Simulation {
            device_id: id,
            running: true,
        }),
    )))
}

async fn stop(
    State(console): State<Console>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Result<Response, Error> {
    authorize(&console, &headers, &id).await?;
    if let Some(cancel) = console.simulations.lock().await.get(&id) {
        cancel.cancel();
    }
    Ok(no_store(StatusCode::ACCEPTED))
}
