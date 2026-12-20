#![forbid(unsafe_code)]

use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Path, Query, Request, State},
    http::StatusCode,
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::get,
};
use flux_engine::{Engine, Error, Event, Record};
use serde::{Deserialize, Serialize};
use std::{
    env,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::sync::Semaphore;
use uuid::Uuid;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Publish {
    key: String,
    event_id: Option<Uuid>,
    schema_version: u32,
    payload: String,
}

#[derive(Serialize)]
struct Ack {
    partition: u32,
    offset: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Range {
    partition: Option<u32>,
    from: Option<u64>,
    limit: Option<u32>,
}

struct Failure(Error);

use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Default)]
struct Metrics {
    appended: AtomicU64,
    reads: AtomicU64,
    rejected: AtomicU64,
    errors: AtomicU64,
}

impl Metrics {
    fn export(&self) -> impl IntoResponse {
        let mut body = String::new();
        for (name, value) in [
            ("appends", &self.appended),
            ("reads", &self.reads),
            ("overload", &self.rejected),
            ("errors", &self.errors),
        ] {
            body.push_str(&format!(
                "# TYPE flux_{name}_total counter\nflux_{name}_total {}\n",
                value.load(Ordering::Relaxed)
            ));
        }
        (
            [("content-type", "text/plain; version=0.0.4; charset=utf-8")],
            body,
        )
    }
}

async fn observe(State(metrics): State<Arc<Metrics>>, request: Request, next: Next) -> Response {
    let response = next.run(request).await;
    let counter = match response.status() {
        StatusCode::CREATED => &metrics.appended,
        StatusCode::OK => &metrics.reads,
        StatusCode::TOO_MANY_REQUESTS => &metrics.rejected,
        _ => &metrics.errors,
    };
    counter.fetch_add(1, Ordering::Relaxed);
    response
}

impl IntoResponse for Failure {
    fn into_response(self) -> Response {
        match self.0 {
            Error::Invalid => (StatusCode::BAD_REQUEST, "invalid request"),
            Error::Unknown => (StatusCode::NOT_FOUND, "unknown topic"),
            Error::Full => (StatusCode::TOO_MANY_REQUESTS, "busy"),
            e => {
                tracing::error!(error=%e,"engine request failed");
                (StatusCode::SERVICE_UNAVAILABLE, "storage unavailable")
            }
        }
        .into_response()
    }
}

async fn publish(
    State(engine): State<Engine>,
    Path(topic): Path<String>,
    Json(input): Json<Publish>,
) -> Result<(StatusCode, Json<Ack>), Failure> {
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| Failure(Error::Offline))?
        .as_millis() as i64;
    let event = Event {
        event_id: input.event_id.unwrap_or_else(Uuid::new_v4),
        schema_version: input.schema_version,
        timestamp,
        payload: input.payload,
    };
    let (partition, offset) = engine
        .append(&topic, &input.key, event)
        .await
        .map_err(Failure)?;
    Ok((StatusCode::CREATED, Json(Ack { partition, offset })))
}

async fn read(
    State(engine): State<Engine>,
    Path(topic): Path<String>,
    Query(range): Query<Range>,
) -> Result<Json<Vec<Record>>, Failure> {
    engine
        .read(
            &topic,
            range.partition.unwrap_or(0),
            range.from.unwrap_or(0),
            range.limit.unwrap_or(100),
        )
        .await
        .map(Json)
        .map_err(Failure)
}

async fn admit(
    State(slots): State<Arc<Semaphore>>,
    request: Request,
    next: Next,
) -> Result<Response, Failure> {
    let _permit = slots.try_acquire().map_err(|_| Failure(Error::Full))?;
    Ok(next.run(request).await)
}

fn app(engine: Engine, slots: Arc<Semaphore>) -> Router {
    let metrics = Arc::new(Metrics::default());
    Router::new()
        .route("/v1/topics/{topic}/events", get(read).post(publish))
        .layer(DefaultBodyLimit::max(512 * 1024))
        .layer(middleware::from_fn_with_state(slots, admit))
        .layer(middleware::from_fn_with_state(metrics.clone(), observe))
        .route(
            "/metrics",
            get(move || async move { metrics.export().into_response() }),
        )
        .route("/healthz", get(|| async { "ok" }))
        .with_state(engine)
}

async fn shutdown() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = signal(SignalKind::terminate()).expect("install SIGTERM handler");
        tokio::select! {
            _=term.recv()=>{},
            _=tokio::signal::ctrl_c()=>{},
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c()
        .await
        .expect("install Ctrl-C handler");
    tracing::info!("draining requests");
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();
    let root = env::var_os("FLUX_DATA_DIR").unwrap_or_else(|| "data".into());
    let topics = env::var("FLUX_TOPICS").unwrap_or_else(|_| "orders".into());
    let capacity = env::var("FLUX_SEGMENT_BYTES")
        .unwrap_or_else(|_| "67108864".into())
        .parse::<u64>()?;
    if capacity < 1_048_584 {
        return Err("segment capacity must fit a maximum frame".into());
    }
    let runtime = tokio::runtime::Runtime::new()?;
    let (engine, workers) = Engine::start(
        std::path::Path::new(&root),
        &topics.split(',').collect::<Vec<_>>(),
        capacity,
    )?;
    let address = match env::var("FLUX_CONTAINER").as_deref() {
        Ok("1") => "0.0.0.0:3000",
        _ => "127.0.0.1:3000",
    };
    let result = runtime.block_on(async move {
        let listener = tokio::net::TcpListener::bind(address).await?;
        tracing::info!(address=%listener.local_addr()?,"listening");
        axum::serve(listener, app(engine, Arc::new(Semaphore::new(64))))
            .with_graceful_shutdown(shutdown())
            .await
    });
    drop(runtime);
    workers.join()?;
    result?;
    Ok(())
}

#[cfg(test)]
mod tests;
