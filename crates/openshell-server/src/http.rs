// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! HTTP health endpoints using Axum.
//!
//! Three endpoints with distinct semantics:
//! - `/healthz` — Kubernetes liveness probe. Returns `200 OK` whenever the
//!   process is responsive. Intentionally does NOT depend on Postgres so a
//!   transient DB outage does not cascade into a `CrashLoopBackOff`.
//! - `/readyz` — Kubernetes readiness probe. Pings the persistence store and
//!   returns `503 Service Unavailable` when the database is unreachable, so
//!   kube-proxy removes the pod from the Service while the dependency
//!   recovers (no restart needed).
//! - `/health` — Alias of `/readyz` for external monitors
//!   that conventionally probe `/health`.

use axum::{
    Json, Router,
    extract::{Request, State},
    http::{HeaderMap, StatusCode, header},
    middleware::{self, Next},
    response::IntoResponse,
    routing::get,
};
use metrics::{gauge, histogram};
use metrics_exporter_prometheus::PrometheusHandle;
use openshell_core::config::DEFAULT_READINESS_DATABASE_TIMEOUT_SECS;
use serde::Serialize;
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tracing::warn;

use crate::persistence::{PersistenceResult, Store};

const STATUS_HEALTHY: &str = "healthy";
const STATUS_UNHEALTHY: &str = "unhealthy";
const DATABASE_UNAVAILABLE_ERROR: &str = "database unavailable";
const DATABASE_TIMEOUT_ERROR: &str = "database health check timed out";
const METRIC_READINESS_DATABASE_HEALTHY: &str = "openshell_server_readiness_database_healthy";
const METRIC_READINESS_DATABASE_PROBE_DURATION_SECONDS: &str =
    "openshell_server_readiness_database_probe_duration_seconds";
const METRIC_OUTCOME_LABEL: &str = "outcome";

#[derive(Clone, Debug)]
struct HealthRouterState {
    store: Arc<Store>,
    readiness_db_timeout: Duration,
}

#[derive(Clone, Copy, Debug)]
enum ProbeOutcome {
    Success,
    DbError,
    Timeout,
}

impl ProbeOutcome {
    const fn as_label(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::DbError => "db_error",
            Self::Timeout => "timeout",
        }
    }
}

/// Per-dependency check entry exposed under `checks` in the JSON payload.
#[derive(Debug, Serialize)]
pub struct DependencyCheck {
    /// `"healthy"` or `"unhealthy"`.
    pub status: &'static str,

    /// Wall-clock time taken by the check, when measurable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub latency_ms: Option<u64>,

    /// Failure detail. Absent on success.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Aggregated dependency results.
#[derive(Debug, Serialize)]
pub struct HealthChecks {
    pub database: DependencyCheck,
}

/// Readiness response payload.
#[derive(Debug, Serialize)]
pub struct HealthResponse {
    /// Overall status: `"healthy"` if every dependency is healthy.
    pub status: &'static str,

    /// Service version.
    pub version: &'static str,

    /// Per-dependency breakdown.
    pub checks: HealthChecks,
}

/// Kubernetes liveness probe — process responsiveness only.
async fn healthz() -> impl IntoResponse {
    StatusCode::OK
}

/// Kubernetes readiness probe — fails when a dependency is unreachable.
async fn readyz(State(state): State<Arc<HealthRouterState>>) -> impl IntoResponse {
    check_dependencies(&state.store, state.readiness_db_timeout).await
}

/// Convenience alias of [`readyz`] for monitors that probe `/health`.
async fn health(State(state): State<Arc<HealthRouterState>>) -> impl IntoResponse {
    check_dependencies(&state.store, state.readiness_db_timeout).await
}

async fn check_dependencies(
    store: &Store,
    readiness_db_timeout: Duration,
) -> (StatusCode, Json<HealthResponse>) {
    let database = ping_database(store, readiness_db_timeout).await;
    let healthy = database.status == STATUS_HEALTHY;
    let response = HealthResponse {
        status: if healthy {
            STATUS_HEALTHY
        } else {
            STATUS_UNHEALTHY
        },
        version: openshell_core::VERSION,
        checks: HealthChecks { database },
    };
    let code = if healthy {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (code, Json(response))
}

async fn ping_database(store: &Store, readiness_db_timeout: Duration) -> DependencyCheck {
    run_database_probe(store.ping(), readiness_db_timeout).await
}

async fn run_database_probe<F>(probe: F, timeout: Duration) -> DependencyCheck
where
    F: Future<Output = PersistenceResult<()>>,
{
    let started = Instant::now();
    match tokio::time::timeout(timeout, probe).await {
        Ok(Ok(())) => {
            let elapsed = started.elapsed();
            record_database_probe_metrics(true, ProbeOutcome::Success, elapsed.as_secs_f64());
            DependencyCheck {
                status: STATUS_HEALTHY,
                latency_ms: Some(elapsed_ms(elapsed)),
                error: None,
            }
        }
        Ok(Err(err)) => {
            let elapsed = started.elapsed();
            let latency_ms = elapsed_ms(elapsed);
            record_database_probe_metrics(false, ProbeOutcome::DbError, elapsed.as_secs_f64());
            warn!(error = %err, latency_ms, "database health check failed");
            DependencyCheck {
                status: STATUS_UNHEALTHY,
                latency_ms: Some(latency_ms),
                error: Some(DATABASE_UNAVAILABLE_ERROR.to_string()),
            }
        }
        Err(_) => {
            let elapsed = started.elapsed();
            record_database_probe_metrics(false, ProbeOutcome::Timeout, elapsed.as_secs_f64());
            warn!(
                timeout_ms = u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX),
                "database health check timed out"
            );
            DependencyCheck {
                status: STATUS_UNHEALTHY,
                latency_ms: None,
                error: Some(DATABASE_TIMEOUT_ERROR.to_string()),
            }
        }
    }
}

fn record_database_probe_metrics(healthy: bool, outcome: ProbeOutcome, latency_seconds: f64) {
    gauge!(METRIC_READINESS_DATABASE_HEALTHY).set(if healthy { 1.0 } else { 0.0 });
    histogram!(
        METRIC_READINESS_DATABASE_PROBE_DURATION_SECONDS,
        METRIC_OUTCOME_LABEL => outcome.as_label()
    )
    .record(latency_seconds);
}

fn elapsed_ms(elapsed: Duration) -> u64 {
    u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
}

/// Create the health router. The store is required so `/readyz` and `/health`
/// can ping the persistence layer.
///
/// This public wrapper preserves the existing library API by applying the
/// crate-level default timeout. The server runtime path uses
/// [`health_router_with_readiness_timeout`] to inject the configured value.
pub fn health_router(store: Arc<Store>) -> Router {
    health_router_with_readiness_timeout(
        store,
        Duration::from_secs(DEFAULT_READINESS_DATABASE_TIMEOUT_SECS),
    )
}

/// Create the health router with an explicit readiness DB probe timeout.
///
/// Used by the gateway runtime so `/readyz` and `/health` honor operator
/// configuration instead of relying on the crate default.
pub fn health_router_with_readiness_timeout(
    store: Arc<Store>,
    readiness_db_timeout: Duration,
) -> Router {
    let state = Arc::new(HealthRouterState {
        store,
        readiness_db_timeout,
    });

    Router::new()
        .route("/health", get(health))
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .with_state(state)
}

/// Create the metrics router for the dedicated metrics port.
pub fn metrics_router(handle: PrometheusHandle) -> Router {
    Router::new()
        .route("/metrics", get(render_metrics))
        .with_state(handle)
}

async fn render_metrics(State(handle): State<PrometheusHandle>) -> impl IntoResponse {
    handle.render()
}

/// Create the HTTP router served on the multiplexed gateway port.
pub fn http_router(state: Arc<crate::ServerState>) -> Router {
    crate::ws_tunnel::router(state.clone())
        .merge(crate::auth::router(state.clone()))
        .layer(middleware::from_fn_with_state(
            state,
            sandbox_service_routing_first,
        ))
}

/// Create the plaintext loopback-only router for browser service endpoints.
///
/// This router intentionally exposes only sandbox service routing. It does not
/// include gRPC, auth, health, metrics, or WebSocket tunnel routes.
pub fn service_http_router(state: Arc<crate::ServerState>) -> Router {
    Router::new()
        .fallback(sandbox_service_routing_only)
        .with_state(state)
}

async fn sandbox_service_routing_first(
    State(state): State<Arc<crate::ServerState>>,
    req: Request,
    next: Next,
) -> impl IntoResponse {
    if crate::service_routing::is_sandbox_service_request(&req, &state.config.service_routing) {
        return crate::service_routing::proxy_sandbox_service_request(state, req)
            .await
            .into_response();
    }
    next.run(req).await.into_response()
}

async fn sandbox_service_routing_only(
    State(state): State<Arc<crate::ServerState>>,
    req: Request,
) -> impl IntoResponse {
    if !crate::service_routing::is_sandbox_service_request(&req, &state.config.service_routing) {
        return StatusCode::NOT_FOUND.into_response();
    }
    if !browser_context_allows_plaintext_service_request(&req) {
        crate::service_routing::emit_cross_origin_service_http_rejection(&state, &req);
        return crate::service_routing::service_error_response(
            StatusCode::FORBIDDEN,
            "Cross-origin service request rejected",
        );
    }
    crate::service_routing::proxy_sandbox_service_request(state, req)
        .await
        .into_response()
}

fn browser_context_allows_plaintext_service_request(req: &Request) -> bool {
    if let Some(fetch_site) = header_str(req.headers(), "sec-fetch-site")
        && !matches!(
            fetch_site.to_ascii_lowercase().as_str(),
            "same-origin" | "none"
        )
    {
        return false;
    }

    if let Some(origin) = header_str(req.headers(), header::ORIGIN.as_str()) {
        let Some(request_origin) = request_origin(req) else {
            return false;
        };
        return parse_origin(origin).is_some_and(|origin| origin == request_origin);
    }

    if let Some(referer) = header_str(req.headers(), header::REFERER.as_str()) {
        let Some(request_origin) = request_origin(req) else {
            return false;
        };
        return parse_origin(referer).is_some_and(|origin| origin == request_origin);
    }

    true
}

fn header_str<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name)?.to_str().ok()
}

#[derive(Debug, Eq, PartialEq)]
struct Origin {
    scheme: String,
    host: String,
    port: u16,
}

fn request_origin(req: &Request) -> Option<Origin> {
    let host = crate::service_routing::request_host(req)?;
    parse_origin_authority("http", host)
}

fn parse_origin(value: &str) -> Option<Origin> {
    if value.eq_ignore_ascii_case("null") {
        return None;
    }
    let (scheme, rest) = value.split_once("://")?;
    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    parse_origin_authority(scheme, &rest[..authority_end])
}

fn parse_origin_authority(scheme: &str, authority: &str) -> Option<Origin> {
    let scheme = scheme.to_ascii_lowercase();
    let default_port = match scheme.as_str() {
        "http" => 80,
        "https" => 443,
        _ => return None,
    };
    let authority = authority.trim();
    if authority.is_empty() || authority.contains('@') {
        return None;
    }

    let (host, port) = split_host_port(authority)?;
    let host = normalize_host(host)?;
    Some(Origin {
        scheme,
        host,
        port: port.unwrap_or(default_port),
    })
}

fn split_host_port(authority: &str) -> Option<(&str, Option<u16>)> {
    if let Some(rest) = authority.strip_prefix('[') {
        let (host, rest) = rest.split_once(']')?;
        let port = if rest.is_empty() {
            None
        } else {
            Some(rest.strip_prefix(':')?.parse().ok()?)
        };
        return Some((host, port));
    }

    match authority.rsplit_once(':') {
        Some((host, port)) if !port.is_empty() && port.chars().all(|ch| ch.is_ascii_digit()) => {
            Some((host, Some(port.parse().ok()?)))
        }
        Some(_) if authority.matches(':').count() == 1 => None,
        _ => Some((authority, None)),
    }
}

fn normalize_host(host: &str) -> Option<String> {
    let host = host.trim().trim_end_matches('.').to_ascii_lowercase();
    (!host.is_empty()).then_some(host)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn service_request(headers: &[(&str, &str)]) -> Request {
        let mut builder = Request::builder()
            .uri("/some/path")
            .header(header::HOST, "sandbox--web.dev.openshell.localhost:8080");
        for (name, value) in headers {
            builder = builder.header(*name, *value);
        }
        builder.body(axum::body::Body::empty()).unwrap()
    }

    #[test]
    fn plaintext_service_browser_context_allows_direct_tools() {
        let req = service_request(&[]);

        assert!(browser_context_allows_plaintext_service_request(&req));
    }

    #[test]
    fn plaintext_service_browser_context_allows_same_origin_fetch_metadata() {
        let req = service_request(&[("sec-fetch-site", "same-origin")]);

        assert!(browser_context_allows_plaintext_service_request(&req));
    }

    #[test]
    fn plaintext_service_browser_context_allows_direct_navigation_fetch_metadata() {
        let req = service_request(&[("sec-fetch-site", "none")]);

        assert!(browser_context_allows_plaintext_service_request(&req));
    }

    #[test]
    fn plaintext_service_browser_context_rejects_cross_site_fetch_metadata() {
        let req = service_request(&[("sec-fetch-site", "cross-site")]);

        assert!(!browser_context_allows_plaintext_service_request(&req));
    }

    #[test]
    fn plaintext_service_browser_context_rejects_same_site_sibling_requests() {
        let req = service_request(&[("sec-fetch-site", "same-site")]);

        assert!(!browser_context_allows_plaintext_service_request(&req));
    }

    #[test]
    fn plaintext_service_browser_context_requires_matching_origin() {
        let req =
            service_request(&[("origin", "http://sandbox--web.dev.openshell.localhost:8080")]);

        assert!(browser_context_allows_plaintext_service_request(&req));

        let req = service_request(&[(
            "origin",
            "http://sandbox--other.dev.openshell.localhost:8080",
        )]);

        assert!(!browser_context_allows_plaintext_service_request(&req));
    }

    #[test]
    fn plaintext_service_browser_context_requires_matching_referer() {
        let req = service_request(&[(
            "referer",
            "http://sandbox--web.dev.openshell.localhost:8080/page",
        )]);

        assert!(browser_context_allows_plaintext_service_request(&req));

        let req = service_request(&[(
            "referer",
            "http://sandbox--other.dev.openshell.localhost:8080/page",
        )]);

        assert!(!browser_context_allows_plaintext_service_request(&req));
    }

    #[test]
    fn plaintext_service_browser_context_rejects_mismatched_origin_scheme() {
        let req = service_request(&[(
            "origin",
            "https://sandbox--web.dev.openshell.localhost:8080",
        )]);

        assert!(!browser_context_allows_plaintext_service_request(&req));
    }
}

#[cfg(test)]
mod readiness_tests {
    use super::*;
    use axum::body::Body;
    use http::Request;
    use http_body_util::BodyExt;
    use metrics::set_default_local_recorder;
    use metrics_exporter_prometheus::PrometheusBuilder;
    use tower::ServiceExt;

    async fn in_memory_store() -> Arc<Store> {
        Arc::new(
            Store::connect("sqlite::memory:")
                .await
                .expect("connect in-memory sqlite store"),
        )
    }

    async fn get(router: Router, path: &str) -> (StatusCode, serde_json::Value) {
        let response = router
            .oneshot(Request::get(path).body(Body::empty()).unwrap())
            .await
            .expect("router responds");
        let status = response.status();
        let bytes = response
            .into_body()
            .collect()
            .await
            .expect("collect body")
            .to_bytes();
        let body = if bytes.is_empty() {
            serde_json::Value::Null
        } else {
            serde_json::from_slice(&bytes).expect("response is valid JSON")
        };
        (status, body)
    }

    async fn get_text(router: Router, path: &str) -> (StatusCode, String) {
        let response = router
            .oneshot(Request::get(path).body(Body::empty()).unwrap())
            .await
            .expect("router responds");
        let status = response.status();
        let bytes = response
            .into_body()
            .collect()
            .await
            .expect("collect body")
            .to_bytes();
        let body = String::from_utf8(bytes.to_vec()).expect("metrics endpoint returns utf-8");
        (status, body)
    }

    fn metric_sample_value(rendered: &str, metric_name: &str) -> Option<f64> {
        rendered.lines().find_map(|line| {
            line.strip_prefix(metric_name)
                .and_then(|rest| rest.strip_prefix(' '))
                .and_then(|value| value.parse::<f64>().ok())
        })
    }

    fn metric_sample_value_with_outcome(
        rendered: &str,
        metric_name: &str,
        outcome: ProbeOutcome,
    ) -> Option<f64> {
        let prefix = format!(
            "{metric_name}{{{METRIC_OUTCOME_LABEL}=\"{}\"}} ",
            outcome.as_label()
        );
        rendered.lines().find_map(|line| {
            line.strip_prefix(&prefix)
                .and_then(|value| value.parse::<f64>().ok())
        })
    }

    #[tokio::test]
    async fn healthz_is_minimal_and_does_not_touch_the_database() {
        // Liveness must succeed even when the DB has been closed, otherwise a
        // transient Postgres outage would CrashLoopBackOff the gateway.
        let store = in_memory_store().await;
        store.close().await;
        let (status, body) = get(health_router(store), "/healthz").await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.is_null(), "healthz must return an empty body");
    }

    #[tokio::test]
    async fn readyz_returns_200_with_healthy_payload_when_db_is_reachable() {
        let store = in_memory_store().await;
        let (status, body) = get(health_router(store), "/readyz").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["status"], "healthy");
        assert_eq!(body["checks"]["database"]["status"], "healthy");
        assert!(
            body["checks"]["database"]["latency_ms"].is_number(),
            "expected latency_ms in healthy payload"
        );
        assert!(
            body["checks"]["database"]["error"].is_null(),
            "healthy payload must omit the error field"
        );
    }

    #[tokio::test]
    async fn health_alias_mirrors_readyz_when_db_is_reachable() {
        let store = in_memory_store().await;
        let (status, body) = get(health_router(store), "/health").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["status"], "healthy");
        assert_eq!(body["checks"]["database"]["status"], "healthy");
    }

    #[tokio::test]
    async fn readyz_returns_503_with_unhealthy_payload_when_db_is_unreachable() {
        let store = in_memory_store().await;
        store.close().await;
        let (status, body) = get(health_router(store), "/readyz").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body["status"], "unhealthy");
        assert_eq!(body["checks"]["database"]["status"], "unhealthy");
        assert_eq!(
            body["checks"]["database"]["error"],
            DATABASE_UNAVAILABLE_ERROR
        );
    }

    #[tokio::test]
    async fn health_alias_returns_503_when_db_is_unreachable() {
        let store = in_memory_store().await;
        store.close().await;
        let (status, body) = get(health_router(store), "/health").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body["status"], "unhealthy");
        assert_eq!(body["checks"]["database"]["status"], "unhealthy");
    }

    #[tokio::test]
    async fn timeout_reports_unhealthy_database_check_without_internal_error_details() {
        let check = run_database_probe(
            async {
                tokio::time::sleep(Duration::from_millis(25)).await;
                Ok::<(), crate::persistence::PersistenceError>(())
            },
            Duration::from_millis(1),
        )
        .await;
        assert_eq!(check.status, STATUS_UNHEALTHY);
        assert!(
            check.latency_ms.is_none(),
            "timeout should not report latency"
        );
        assert_eq!(check.error.as_deref(), Some(DATABASE_TIMEOUT_ERROR));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn database_probe_emits_prometheus_readiness_metrics() {
        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let _local_recorder = set_default_local_recorder(&recorder);
        let histogram_count_metric =
            format!("{METRIC_READINESS_DATABASE_PROBE_DURATION_SECONDS}_count");

        let healthy_check = run_database_probe(
            async { Ok::<(), crate::persistence::PersistenceError>(()) },
            Duration::from_millis(50),
        )
        .await;
        assert_eq!(healthy_check.status, STATUS_HEALTHY);
        let rendered = handle.render();
        assert_eq!(
            metric_sample_value(&rendered, METRIC_READINESS_DATABASE_HEALTHY),
            Some(1.0)
        );
        assert_eq!(
            metric_sample_value_with_outcome(
                &rendered,
                &histogram_count_metric,
                ProbeOutcome::Success
            ),
            Some(1.0)
        );

        let store = in_memory_store().await;
        store.close().await;
        let failed_check = run_database_probe(store.ping(), Duration::from_millis(50)).await;
        assert_eq!(failed_check.status, STATUS_UNHEALTHY);
        let rendered = handle.render();
        assert_eq!(
            metric_sample_value(&rendered, METRIC_READINESS_DATABASE_HEALTHY),
            Some(0.0)
        );
        assert_eq!(
            metric_sample_value_with_outcome(
                &rendered,
                &histogram_count_metric,
                ProbeOutcome::Success
            ),
            Some(1.0)
        );
        assert_eq!(
            metric_sample_value_with_outcome(
                &rendered,
                &histogram_count_metric,
                ProbeOutcome::DbError
            ),
            Some(1.0)
        );

        let timeout_check = run_database_probe(
            async {
                tokio::time::sleep(Duration::from_millis(25)).await;
                Ok::<(), crate::persistence::PersistenceError>(())
            },
            Duration::from_millis(1),
        )
        .await;
        assert_eq!(timeout_check.status, STATUS_UNHEALTHY);
        let rendered = handle.render();
        assert_eq!(
            metric_sample_value(&rendered, METRIC_READINESS_DATABASE_HEALTHY),
            Some(0.0)
        );
        assert_eq!(
            metric_sample_value_with_outcome(
                &rendered,
                &histogram_count_metric,
                ProbeOutcome::Success
            ),
            Some(1.0)
        );
        assert_eq!(
            metric_sample_value_with_outcome(
                &rendered,
                &histogram_count_metric,
                ProbeOutcome::DbError
            ),
            Some(1.0)
        );
        assert_eq!(
            metric_sample_value_with_outcome(
                &rendered,
                &histogram_count_metric,
                ProbeOutcome::Timeout
            ),
            Some(1.0)
        );

        let (status, metrics_payload) = get_text(metrics_router(handle.clone()), "/metrics").await;
        assert_eq!(status, StatusCode::OK);
        assert!(metrics_payload.contains(METRIC_READINESS_DATABASE_HEALTHY));
        assert!(metrics_payload.contains(&format!(
            "{histogram_count_metric}{{{METRIC_OUTCOME_LABEL}=\"{}\"}}",
            ProbeOutcome::Success.as_label()
        )));
        assert!(metrics_payload.contains(&format!(
            "{histogram_count_metric}{{{METRIC_OUTCOME_LABEL}=\"{}\"}}",
            ProbeOutcome::DbError.as_label()
        )));
        assert!(metrics_payload.contains(&format!(
            "{histogram_count_metric}{{{METRIC_OUTCOME_LABEL}=\"{}\"}}",
            ProbeOutcome::Timeout.as_label()
        )));
    }
}
