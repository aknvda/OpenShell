// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use bytes::Bytes;
use http_body_util::{BodyExt, Empty};
use hyper::{Request, StatusCode};
use hyper_util::rt::TokioIo;
use openshell_server::{Store, health_router};
use serde_json::Value;
use std::sync::Arc;
use tokio::net::TcpListener;

async fn start_health_server(
    store: Arc<Store>,
) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral health test listener");
    let addr = listener
        .local_addr()
        .expect("resolve local address for health test listener");

    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, health_router(store).into_make_service()).await;
    });

    (addr, server)
}

async fn http_get_json(addr: std::net::SocketAddr, path: &str) -> (StatusCode, Value) {
    let stream = tokio::net::TcpStream::connect(addr)
        .await
        .expect("connect test HTTP client");
    let (mut sender, conn) = hyper::client::conn::http1::Builder::new()
        .handshake(TokioIo::new(stream))
        .await
        .expect("handshake HTTP/1 test client");
    tokio::spawn(async move {
        let _ = conn.await;
    });

    let req = Request::builder()
        .method("GET")
        .uri(format!("http://{addr}{path}"))
        .body(Empty::<Bytes>::new())
        .expect("build HTTP request");
    let resp = sender.send_request(req).await.expect("send HTTP request");
    let status = resp.status();
    let bytes = resp
        .into_body()
        .collect()
        .await
        .expect("collect response body")
        .to_bytes();
    let body = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).expect("response body must be valid JSON")
    };
    (status, body)
}

#[tokio::test]
async fn readyz_reports_healthy_when_database_is_reachable() {
    let store = Arc::new(
        Store::connect("sqlite::memory:")
            .await
            .expect("connect in-memory sqlite store for health integration test"),
    );
    let (addr, server) = start_health_server(store.clone()).await;

    let (status, body) = http_get_json(addr, "/readyz").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["status"], "healthy");
    assert_eq!(body["checks"]["database"]["status"], "healthy");

    server.abort();
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn readyz_reports_database_health_transition_after_close() {
    let store = Arc::new(
        Store::connect("sqlite::memory:")
            .await
            .expect("connect in-memory sqlite store for health integration test"),
    );
    let (addr, server) = start_health_server(store.clone()).await;

    let (status, body) = http_get_json(addr, "/readyz").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["status"], "healthy");
    assert_eq!(body["checks"]["database"]["status"], "healthy");

    store.close().await;

    let (status, body) = http_get_json(addr, "/readyz").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["status"], "unhealthy");
    assert_eq!(body["checks"]["database"]["status"], "unhealthy");
    assert_eq!(body["checks"]["database"]["error"], "database unavailable");

    server.abort();
}
