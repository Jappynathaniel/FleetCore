use std::{convert::Infallible, time::Duration};

use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode, header},
    response::{
        Response,
        sse::{Event, KeepAlive, Sse},
    },
    routing::get,
};
use futures_util::stream;
use serde::{Deserialize, Serialize};
use sqlx::types::Json as SqlJson;
use tokio::sync::{OwnedSemaphorePermit, broadcast};
use tokio::time::{Interval, MissedTickBehavior};

use super::{Console, Error, database_error, no_store, owner, require_owner, validate_id};
use crate::{
    protocol::Event as TelemetryEvent,
    transport::{HistoryQuery, history_page},
};

const PAGE_SIZE: usize = 250;

#[derive(Deserialize)]
struct FleetQuery {
    after: Option<String>,
}

#[derive(Serialize, sqlx::FromRow)]
struct Vehicle {
    id: String,
    latest: Option<SqlJson<TelemetryEvent>>,
    simulator: bool,
    #[sqlx(skip)]
    simulating: bool,
}

#[derive(Serialize)]
struct FleetPage {
    vehicles: Vec<Vehicle>,
    next_cursor: Option<String>,
}

pub(super) fn routes() -> Router<Console> {
    Router::new()
        .route("/v1/console/fleet", get(fleet))
        .route("/v1/console/devices/{id}/history", get(history))
        .route("/v1/console/events", get(updates))
        .route(
            "/land.geojson",
            get(|| async {
                (
                    [(header::CONTENT_TYPE, "application/geo+json")],
                    include_str!("../../console/land.geojson"),
                )
            }),
        )
}

async fn fleet(
    State(console): State<Console>,
    headers: HeaderMap,
    Query(query): Query<FleetQuery>,
) -> Result<Response, Error> {
    let owner = require_owner(&console, &headers).await?;
    let after = query.after.as_deref().unwrap_or("");
    if !after.is_empty() {
        validate_id(after)?;
    }
    let mut vehicles = sqlx::query_as::<_, Vehicle>(
        "SELECT d.id, row_to_json(latest) AS latest,
         EXISTS (SELECT 1 FROM product_simulators s WHERE s.device_id = d.id) AS simulator
         FROM devices d
         LEFT JOIN LATERAL (
             SELECT event_id, observed_at_ms, latitude_e6, longitude_e6, speed_cm_s
             FROM telemetry WHERE tenant_id = d.tenant_id AND device_id = d.id
             ORDER BY observed_at_ms DESC, event_id DESC LIMIT 1
         ) latest ON true
         WHERE d.tenant_id = $1 AND d.id > $2 ORDER BY d.id LIMIT $3",
    )
    .bind(owner.tenant_id)
    .bind(after)
    .bind((PAGE_SIZE + 1) as i64)
    .fetch_all(&console.store.pool)
    .await
    .map_err(database_error)?;
    let next_cursor = if vehicles.len() > PAGE_SIZE {
        vehicles.pop();
        vehicles.last().map(|vehicle| vehicle.id.clone())
    } else {
        None
    };
    let simulations = console.simulations.lock().await;
    for vehicle in &mut vehicles {
        vehicle.simulating = simulations.contains_key(&vehicle.id);
    }
    Ok(no_store(Json(FleetPage {
        vehicles,
        next_cursor,
    })))
}

async fn history(
    State(console): State<Console>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Query(query): Query<HistoryQuery>,
) -> Result<Response, StatusCode> {
    let owner = require_owner(&console, &headers)
        .await
        .map_err(|error| error.0)?;
    validate_id(&id).map_err(|error| error.0)?;
    let device = console
        .store
        .by_id(&id)
        .await
        .map_err(|error| database_error(error).0)?
        .filter(|device| device.tenant_id == owner.tenant_id)
        .ok_or(StatusCode::NOT_FOUND)?;
    Ok(no_store(
        history_page(&console.store, &device, query).await?,
    ))
}

struct LiveStream {
    console: Console,
    subscriber: broadcast::Receiver<String>,
    headers: HeaderMap,
    tenant_id: String,
    check: Interval,
    _permit: OwnedSemaphorePermit,
}

async fn updates(State(console): State<Console>, headers: HeaderMap) -> Result<Response, Error> {
    let authenticated = require_owner(&console, &headers).await?;
    let permit = console
        .streams
        .clone()
        .try_acquire_owned()
        .map_err(|_| (StatusCode::TOO_MANY_REQUESTS, "Live updates are busy."))?;
    let mut check = tokio::time::interval(Duration::from_secs(15));
    check.set_missed_tick_behavior(MissedTickBehavior::Delay);
    check.tick().await;

    let state = LiveStream {
        subscriber: console.updates.subscribe(),
        console,
        headers,
        tenant_id: authenticated.tenant_id,
        check,
        _permit: permit,
    };
    let events = stream::unfold(state, |mut state| async move {
        loop {
            tokio::select! {
                biased;
                _ = state.console.stopping.cancelled() => return None,
                _ = state.check.tick() => {
                    let valid = owner(&state.console, &state.headers).await.ok().flatten()
                        .is_some_and(|owner| owner.tenant_id == state.tenant_id);
                    if !valid {
                        return None;
                    }
                }
                update = state.subscriber.recv() => {
                    match update {
                        Ok(tenant) if tenant == state.tenant_id => break,
                        Ok(_) => {}
                        Err(broadcast::error::RecvError::Lagged(_)) => break,
                        Err(broadcast::error::RecvError::Closed) => return None,
                    }
                }
            }
        }
        Some((
            Ok::<_, Infallible>(Event::default().event("refresh").data("fleet")),
            state,
        ))
    });
    let mut response = no_store(Sse::new(events).keep_alive(KeepAlive::default()));
    response
        .headers_mut()
        .insert("x-accel-buffering", "no".parse().expect("valid header"));
    Ok(response)
}
