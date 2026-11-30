use std::sync::Arc;

use anyhow::{Context, ensure};
use argon2::{Argon2, PasswordHash, PasswordHasher, PasswordVerifier, password_hash::SaltString};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Path, State},
    http::{HeaderMap, StatusCode, header},
    response::{Html, IntoResponse, Response},
    routing::{get, post},
};
use rand::Rng;
use serde::{Deserialize, Serialize};
use sqlx::{PgConnection, PgPool};
use tokio::sync::{Semaphore, broadcast};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{
    broker_admin::{ADMIN, BrokerAdmin},
    store::Store,
};

mod dashboard;
mod simulator;

const SESSION: &str = "fleetcore_session";

#[derive(Clone)]
struct Console {
    store: Store,
    origin: String,
    secure: bool,
    password_workers: Arc<Semaphore>,
    broker: Option<BrokerAdmin>,
    updates: broadcast::Sender<String>,
    streams: Arc<Semaphore>,
    stopping: CancellationToken,
    simulations: simulator::Simulations,
}

#[derive(Serialize, sqlx::FromRow)]
struct Owner {
    username: String,
    tenant_id: String,
}

#[derive(Serialize)]
struct Installation {
    claimed: bool,
    owner: Option<Owner>,
}

#[derive(Deserialize)]
struct Setup {
    code: String,
    organization: String,
    username: String,
    password: String,
}

#[derive(Deserialize)]
struct Login {
    username: String,
    password: String,
}

#[derive(Deserialize)]
struct DeviceRequest {
    id: String,
}

#[derive(Serialize)]
struct DeviceCredential {
    id: String,
    http_token: String,
}

#[derive(Serialize)]
struct MqttCredential {
    username: String,
    password: String,
    telemetry_topic: String,
    receipt_topic: String,
}

type Error = (StatusCode, &'static str);

pub fn router(
    store: Store,
    origin: String,
    broker: Option<BrokerAdmin>,
    updates: broadcast::Sender<String>,
    stopping: CancellationToken,
) -> anyhow::Result<Router> {
    let url = reqwest::Url::parse(&origin).context("invalid console origin")?;
    ensure!(
        matches!(url.scheme(), "http" | "https") && url.origin().ascii_serialization() == origin,
        "CONSOLE_ORIGIN must be an HTTP or HTTPS origin without a path"
    );
    let console = Console {
        store,
        origin,
        secure: url.scheme() == "https",
        password_workers: Arc::new(Semaphore::new(2)),
        broker,
        updates,
        streams: Arc::new(Semaphore::new(16)),
        stopping,
        simulations: Default::default(),
    };
    Ok(Router::new()
        .route(
            "/",
            get(|| async {
                ([(header::CONTENT_SECURITY_POLICY, "default-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'")],
                 Html(include_str!("../console/index.html")))
            }),
        )
        .route(
            "/console.js",
            get(|| async {
                (
                    [(header::CONTENT_TYPE, "text/javascript; charset=utf-8")],
                    include_str!("../console/console.js"),
                )
            }),
        )
        .route(
            "/console.css",
            get(|| async {
                (
                    [(header::CONTENT_TYPE, "text/css; charset=utf-8")],
                    include_str!("../console/console.css"),
                )
            }),
        )
        .route("/fleet.js", get(|| async {
            ([(header::CONTENT_TYPE, "text/javascript; charset=utf-8")], include_str!("../console/fleet.js"))
        }))
        .route("/v1/console/installation", get(installation))
        .route("/v1/console/setup", post(setup))
        .route("/v1/console/session", post(login).delete(logout))
        .route("/v1/console/devices", post(register_device))
        .route("/v1/console/devices/{id}/http", post(rotate_http))
        .route("/v1/console/devices/{id}/mqtt", post(issue_mqtt))
        .merge(dashboard::routes())
        .merge(simulator::routes())
        .layer(DefaultBodyLimit::max(8 * 1024))
        .with_state(console))
}

pub async fn issue_setup_code(pool: &PgPool) -> anyhow::Result<String> {
    let code = token();
    let result = sqlx::query(
        "UPDATE product_setup SET code_hash = sha256(convert_to($1, 'UTF8')),
             code_expires_at = now() + interval '15 minutes' WHERE NOT claimed",
    )
    .bind(&code)
    .execute(pool)
    .await?;
    ensure!(
        result.rows_affected() == 1,
        "this installation has already been claimed"
    );
    Ok(code)
}

async fn installation(
    State(console): State<Console>,
    headers: HeaderMap,
) -> Result<Response, Error> {
    let claimed = sqlx::query_scalar("SELECT claimed FROM product_setup")
        .fetch_one(&console.store.pool)
        .await
        .map_err(database_error)?;
    let owner = owner(&console, &headers).await?;
    Ok(no_store(Json(Installation { claimed, owner })))
}

async fn setup(
    State(console): State<Console>,
    headers: HeaderMap,
    Json(input): Json<Setup>,
) -> Result<Response, Error> {
    console.check_origin(&headers)?;
    validate_id(&input.organization)?;
    validate_username(&input.username)?;
    validate_password(&input.password)?;
    let authorized: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM product_setup WHERE NOT claimed
         AND code_expires_at > now() AND code_hash = sha256(convert_to($1, 'UTF8')))",
    )
    .bind(&input.code)
    .fetch_one(&console.store.pool)
    .await
    .map_err(database_error)?;
    if !authorized {
        return Err((StatusCode::UNAUTHORIZED, "Invalid or expired setup code."));
    }

    let password_hash = console
        .password_work(move || {
            let mut salt = [0_u8; 16];
            rand::rng().fill(&mut salt);
            let salt = SaltString::encode_b64(&salt)?;
            Argon2::default()
                .hash_password(input.password.as_bytes(), &salt)
                .map(|hash| hash.to_string())
        })
        .await?
        .map_err(|_| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "Password hashing failed.",
            )
        })?;

    let mut tx = console.store.pool.begin().await.map_err(database_error)?;
    let claim = sqlx::query(
        "UPDATE product_setup SET claimed = true, code_hash = NULL, code_expires_at = NULL
         WHERE NOT claimed AND code_expires_at > now()
             AND code_hash = sha256(convert_to($1, 'UTF8'))",
    )
    .bind(input.code)
    .execute(&mut *tx)
    .await
    .map_err(database_error)?;
    if claim.rows_affected() != 1 {
        return Err((
            StatusCode::CONFLICT,
            "The setup code was replaced or already used.",
        ));
    }

    sqlx::query(
        "INSERT INTO tenants (id, operator_token_hash) VALUES ($1, sha256(convert_to($2, 'UTF8')))",
    )
    .bind(&input.organization)
    .bind(token())
    .execute(&mut *tx)
    .await
    .map_err(|error| conflict_or_database(error, "This organization ID already exists."))?;
    let user = Uuid::new_v4();
    sqlx::query("INSERT INTO product_users (id, tenant_id, username, password_hash) VALUES ($1, $2, $3, $4)")
        .bind(user)
        .bind(&input.organization)
        .bind(input.username)
        .bind(password_hash)
        .execute(&mut *tx)
        .await
        .map_err(database_error)?;
    let session = create_session(&mut tx, user).await?;
    tx.commit().await.map_err(database_error)?;
    Ok(console.cookie_response(StatusCode::CREATED, &session, 43_200))
}

async fn login(
    State(console): State<Console>,
    headers: HeaderMap,
    Json(input): Json<Login>,
) -> Result<Response, Error> {
    console.check_origin(&headers)?;
    let unauthorized = (StatusCode::UNAUTHORIZED, "Incorrect username or password.");
    validate_username(&input.username).map_err(|_| unauthorized)?;
    validate_password(&input.password).map_err(|_| unauthorized)?;
    let (id, hash): (Uuid, String) =
        sqlx::query_as("SELECT id, password_hash FROM product_users WHERE username = $1")
            .bind(input.username)
            .fetch_optional(&console.store.pool)
            .await
            .map_err(database_error)?
            .ok_or(unauthorized)?;
    let valid = console
        .password_work(move || {
            PasswordHash::new(&hash).is_ok_and(|hash| {
                Argon2::default()
                    .verify_password(input.password.as_bytes(), &hash)
                    .is_ok()
            })
        })
        .await?;
    if !valid {
        return Err(unauthorized);
    }
    let mut db = console.store.pool.begin().await.map_err(database_error)?;
    let session = create_session(&mut db, id).await?;
    db.commit().await.map_err(database_error)?;
    Ok(console.cookie_response(StatusCode::NO_CONTENT, &session, 43_200))
}

async fn logout(State(console): State<Console>, headers: HeaderMap) -> Result<Response, Error> {
    console.check_origin(&headers)?;
    if let Some(session) = session_token(&headers) {
        sqlx::query(
            "DELETE FROM product_sessions WHERE token_hash = sha256(convert_to($1, 'UTF8'))",
        )
        .bind(session)
        .execute(&console.store.pool)
        .await
        .map_err(database_error)?;
    }
    Ok(console.cookie_response(StatusCode::NO_CONTENT, "", 0))
}

async fn register_device(
    State(console): State<Console>,
    headers: HeaderMap,
    Json(input): Json<DeviceRequest>,
) -> Result<Response, Error> {
    console.check_origin(&headers)?;
    let owner = owner(&console, &headers)
        .await?
        .ok_or((StatusCode::UNAUTHORIZED, "Sign in to register a device."))?;
    validate_id(&input.id)?;
    if input.id.starts_with("fleetcore-") {
        return Err((StatusCode::BAD_REQUEST, "This device ID is reserved."));
    }
    let http_token = token();
    sqlx::query("INSERT INTO devices (id, tenant_id, token_hash) VALUES ($1, $2, sha256(convert_to($3, 'UTF8')))")
        .bind(&input.id)
        .bind(owner.tenant_id)
        .bind(&http_token)
        .execute(&console.store.pool)
        .await
        .map_err(|error| conflict_or_database(error, "This device ID is already registered."))?;
    Ok(no_store((
        StatusCode::CREATED,
        Json(DeviceCredential {
            id: input.id,
            http_token,
        }),
    )))
}

async fn owner(console: &Console, headers: &HeaderMap) -> Result<Option<Owner>, Error> {
    let Some(session) = session_token(headers) else {
        return Ok(None);
    };
    sqlx::query_as(
        "SELECT u.username, u.tenant_id FROM product_sessions s JOIN product_users u ON u.id = s.user_id
         WHERE s.token_hash = sha256(convert_to($1, 'UTF8')) AND s.expires_at > now()",
    )
    .bind(session)
    .fetch_optional(&console.store.pool)
    .await
    .map_err(database_error)
}

async fn rotate_http(
    State(console): State<Console>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Result<Response, Error> {
    console.check_origin(&headers)?;
    let owner = require_owner(&console, &headers).await?;
    validate_id(&id)?;
    let http_token = token();
    let result = sqlx::query(
        "UPDATE devices SET token_hash = sha256(convert_to($3, 'UTF8')) WHERE id = $1 AND tenant_id = $2",
    ).bind(&id).bind(owner.tenant_id).bind(&http_token)
        .execute(&console.store.pool).await.map_err(database_error)?;
    if result.rows_affected() == 0 {
        return Err((StatusCode::NOT_FOUND, "Device not found."));
    }
    Ok(no_store(Json(DeviceCredential { id, http_token })))
}

async fn require_owner(console: &Console, headers: &HeaderMap) -> Result<Owner, Error> {
    owner(console, headers)
        .await?
        .ok_or((StatusCode::UNAUTHORIZED, "Sign in to continue."))
}

async fn issue_mqtt(
    State(console): State<Console>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Result<Response, Error> {
    console.check_origin(&headers)?;
    let owner = owner(&console, &headers).await?.ok_or((
        StatusCode::UNAUTHORIZED,
        "Sign in to issue a device credential.",
    ))?;
    validate_id(&id)?;
    if matches!(id.as_str(), ADMIN | "fleetcore-service") {
        return Err((
            StatusCode::BAD_REQUEST,
            "This ID is reserved for the broker.",
        ));
    }
    let found: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM devices WHERE tenant_id = $1 AND id = $2)",
    )
    .bind(&owner.tenant_id)
    .bind(&id)
    .fetch_one(&console.store.pool)
    .await
    .map_err(database_error)?;
    if !found {
        return Err((StatusCode::NOT_FOUND, "Device not found."));
    }
    let simulated: bool =
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM product_simulators WHERE device_id = $1)")
            .bind(&id)
            .fetch_one(&console.store.pool)
            .await
            .map_err(database_error)?;
    if simulated {
        return Err((
            StatusCode::BAD_REQUEST,
            "Simulator credentials are managed by the simulator.",
        ));
    }
    let broker = console.broker.as_ref().ok_or((
        StatusCode::SERVICE_UNAVAILABLE,
        "Broker provisioning is unavailable.",
    ))?;
    let password = token();
    broker.issue(&id, &password).await.map_err(|error| {
        tracing::warn!(%error, "broker provisioning failed");
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "Broker provisioning is pending. Retry when the broker is ready.",
        )
    })?;
    Ok(no_store(Json(MqttCredential {
        telemetry_topic: format!("devices/{id}/telemetry"),
        receipt_topic: format!("devices/{id}/receipts"),
        username: id,
        password,
    })))
}

async fn create_session(connection: &mut PgConnection, user: Uuid) -> Result<String, Error> {
    sqlx::query("SELECT id FROM product_users WHERE id = $1 FOR UPDATE")
        .bind(user)
        .fetch_one(&mut *connection)
        .await
        .map_err(database_error)?;
    sqlx::query("DELETE FROM product_sessions WHERE expires_at <= now()")
        .execute(&mut *connection)
        .await
        .map_err(database_error)?;
    sqlx::query(
        "DELETE FROM product_sessions WHERE user_id = $1 AND token_hash IN (
            SELECT token_hash FROM product_sessions WHERE user_id = $1
            ORDER BY expires_at DESC, token_hash DESC OFFSET 7
        )",
    )
    .bind(user)
    .execute(&mut *connection)
    .await
    .map_err(database_error)?;
    let session = token();
    sqlx::query(
        "INSERT INTO product_sessions (token_hash, user_id, expires_at)
         VALUES (sha256(convert_to($1, 'UTF8')), $2, now() + interval '12 hours')",
    )
    .bind(&session)
    .bind(user)
    .execute(connection)
    .await
    .map_err(database_error)?;
    Ok(session)
}

fn session_token(headers: &HeaderMap) -> Option<&str> {
    headers
        .get_all(header::COOKIE)
        .iter()
        .filter_map(|header| header.to_str().ok())
        .flat_map(|header| header.split(';'))
        .filter_map(|cookie| cookie.trim().split_once('='))
        .find_map(|(key, value)| (key == SESSION && value.len() == 64).then_some(value))
}

impl Console {
    fn check_origin(&self, headers: &HeaderMap) -> Result<(), Error> {
        if headers
            .get(header::ORIGIN)
            .and_then(|value| value.to_str().ok())
            != Some(&self.origin)
        {
            return Err((
                StatusCode::FORBIDDEN,
                "Request origin does not match this console.",
            ));
        }
        Ok(())
    }

    fn cookie_response(&self, status: StatusCode, value: &str, max_age: u32) -> Response {
        let secure = if self.secure { "; Secure" } else { "" };
        let cookie = format!(
            "{SESSION}={value}; Path=/; HttpOnly; SameSite=Strict; Max-Age={max_age}{secure}"
        );
        let mut response = no_store(status);
        response.headers_mut().insert(
            header::SET_COOKIE,
            cookie.parse().expect("valid session cookie"),
        );
        response
    }

    async fn password_work<T: Send + 'static>(
        &self,
        work: impl FnOnce() -> T + Send + 'static,
    ) -> Result<T, Error> {
        let slot = self
            .password_workers
            .clone()
            .try_acquire_owned()
            .map_err(|_| (StatusCode::TOO_MANY_REQUESTS, "Try again in a moment."))?;
        tokio::task::spawn_blocking(move || {
            let result = work();
            drop(slot);
            result
        })
        .await
        .map_err(|_| (StatusCode::INTERNAL_SERVER_ERROR, "Password check failed."))
    }
}

fn no_store(value: impl IntoResponse) -> Response {
    ([(header::CACHE_CONTROL, "no-store")], value).into_response()
}

fn token() -> String {
    use std::fmt::Write;
    let mut bytes = [0_u8; 32];
    rand::rng().fill(&mut bytes);
    let mut result = String::with_capacity(64);
    for byte in bytes {
        write!(result, "{byte:02x}").expect("writing to String cannot fail");
    }
    result
}

fn validate_id(id: &str) -> Result<(), Error> {
    if id.is_empty()
        || id.len() > 64
        || !id
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
    {
        return Err((
            StatusCode::BAD_REQUEST,
            "Use 1-64 lowercase letters, digits, or hyphens for the ID.",
        ));
    }
    Ok(())
}

fn validate_username(username: &str) -> Result<(), Error> {
    if !(3..=64).contains(&username.len())
        || !username.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || b"._-".contains(&byte)
        })
    {
        return Err((
            StatusCode::BAD_REQUEST,
            "Use 3-64 lowercase letters, digits, dots, underscores, or hyphens for the username.",
        ));
    }
    Ok(())
}

fn validate_password(password: &str) -> Result<(), Error> {
    if !(12..=256).contains(&password.len()) {
        return Err((StatusCode::BAD_REQUEST, "Use a password of 12-256 bytes."));
    }
    Ok(())
}

fn conflict_or_database(error: sqlx::Error, message: &'static str) -> Error {
    if error
        .as_database_error()
        .is_some_and(|error| error.is_unique_violation())
    {
        return (StatusCode::CONFLICT, message);
    }
    database_error(error)
}

fn database_error(error: sqlx::Error) -> Error {
    tracing::warn!(%error, "console database operation failed");
    (
        StatusCode::SERVICE_UNAVAILABLE,
        "The database is temporarily unavailable.",
    )
}
