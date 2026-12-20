use super::*;
use axum::body::{Body, to_bytes};
use serde_json::{Value, json};
use tower::ServiceExt;

const URL: &str = "/v1/topics/orders/events";

async fn send(app: &Router, url: &str, body: Option<Value>) -> Response {
    let req = Request::builder()
        .uri(url)
        .method(if body.is_some() { "POST" } else { "GET" })
        .header("content-type", "application/json")
        .body(Body::from(body.map(|v| v.to_string()).unwrap_or_default()))
        .unwrap();
    app.clone().oneshot(req).await.unwrap()
}

async fn decode(resp: Response) -> Value {
    serde_json::from_slice(&to_bytes(resp.into_body(), 1024 * 1024).await.unwrap()).unwrap()
}

#[tokio::test]
async fn stable_order_and_durable_ack() {
    let dir = tempfile::tempdir().unwrap();
    let start = || Engine::start(dir.path(), &["orders"], 2 << 20).unwrap();
    let (engine, workers) = start();
    let router = app(engine, Arc::new(Semaphore::new(64)));
    for i in 0..3 {
        let body = json!({"key":"123456789","payload":i.to_string(),"schema_version":1});
        let response = send(&router, URL, Some(body)).await;
        assert_eq!(response.status(), 201);
        assert_eq!(decode(response).await, json!({"partition":2,"offset":i}));
    }
    drop(router);
    workers.join().unwrap();
    let (engine, workers) = start();
    let router = app(engine, Arc::new(Semaphore::new(64)));
    let response = send(&router, &format!("{URL}?partition=2&from=1&limit=1"), None).await;
    assert_eq!(response.status(), 200);
    let rows = decode(response).await;
    assert_eq!(rows.as_array().unwrap().len(), 1);
    assert_eq!(rows[0]["payload"], "1");
    assert_eq!(rows[0]["offset"], 1);
    assert!(rows[0]["event_id"].is_string());
    drop(router);
    workers.join().unwrap();
}

#[tokio::test]
async fn admission_and_validation() {
    let dir = tempfile::tempdir().unwrap();
    let (engine, workers) = Engine::start(dir.path(), &["orders"], 2 << 20).unwrap();
    let slots = Arc::new(Semaphore::new(1));
    let router = app(engine, slots.clone());
    let held = slots.acquire().await.unwrap();
    assert_eq!(send(&router, URL, Some(json!({}))).await.status(), 429);
    assert_eq!(send(&router, "/healthz", None).await.status(), 200);
    drop(held);
    for query in ["partition=4", "from=1", "limit=0", "limit=101", "from=-1"] {
        assert_eq!(
            send(&router, &format!("{URL}?{query}"), None)
                .await
                .status(),
            400
        );
    }
    assert_eq!(
        send(&router, "/v1/topics/x.y/events", None).await.status(),
        400
    );
    assert_eq!(
        send(&router, "/v1/topics/missing/events", None)
            .await
            .status(),
        404
    );
    let input = json!({"key":"","payload":"x","schema_version":1});
    assert_eq!(send(&router, URL, Some(input)).await.status(), 400);
    assert_eq!(
        send(
            &router,
            URL,
            Some(json!({"key":"id","payload":"x".repeat(512*1024),"schema_version":1}))
        )
        .await
        .status(),
        413
    );
    drop(router);
    workers.join().unwrap();
}
