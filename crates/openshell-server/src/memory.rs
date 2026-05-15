// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Shared agent memory HTTP surface.
//!
//! The first implementation exposes an agent-neutral HTTP contract and dispatches
//! persistence through a backend-neutral store driver. Agent sandboxes call this
//! service; they never receive backend credentials directly.

use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::StatusCode,
    response::IntoResponse,
    routing::{get, post},
};
use futures::future::{BoxFuture, FutureExt};
use openshell_core::{Error, Result};
use redis::streams::StreamRangeReply;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex};
use tokio::task;

const MAX_QUERY_LIMIT: usize = 100;
const DEFAULT_QUERY_LIMIT: usize = 20;
const MEMORY_BACKEND_REDIS: &str = "redis";
const MEMORY_BACKEND_IN_MEMORY: &str = "in-memory";
const REGISTERED_MEMORY_BACKENDS: &[&str] = &[MEMORY_BACKEND_REDIS, MEMORY_BACKEND_IN_MEMORY];

#[derive(Debug, thiserror::Error)]
enum MemoryError {
    #[error("redis error: {0}")]
    Redis(#[from] redis::RedisError),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("memory operation failed: {0}")]
    Join(String),
    #[error("subscription not found")]
    SubscriptionNotFound,
}

impl From<MemoryError> for Error {
    fn from(value: MemoryError) -> Self {
        Self::execution(value.to_string())
    }
}

#[derive(Debug, Clone)]
pub struct MemoryStore {
    driver: Arc<dyn MemoryStoreDriver>,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct MemoryStoreCapabilities {
    pub backend: &'static str,
    pub durable: bool,
    pub query: bool,
    pub pull_subscriptions: bool,
    pub acknowledgements: bool,
}

trait MemoryStoreDriver: std::fmt::Debug + Send + Sync {
    fn backend_name(&self) -> &'static str;

    fn capabilities(&self) -> MemoryStoreCapabilities {
        MemoryStoreCapabilities {
            backend: self.backend_name(),
            durable: true,
            query: true,
            pull_subscriptions: true,
            acknowledgements: true,
        }
    }

    fn publish(
        &self,
        event: MemoryEvent,
    ) -> BoxFuture<'_, std::result::Result<MemoryEvent, MemoryError>>;

    fn query(
        &self,
        query: QueryMemoryEventsRequest,
    ) -> BoxFuture<'_, std::result::Result<Vec<MemoryEvent>, MemoryError>>;

    fn create_subscription(
        &self,
        subscription: MemorySubscription,
    ) -> BoxFuture<'_, std::result::Result<(), MemoryError>>;

    fn poll_subscription(
        &self,
        subscription_id: String,
        limit: usize,
    ) -> BoxFuture<'_, std::result::Result<Vec<MemoryEvent>, MemoryError>>;

    fn ack_events(
        &self,
        subscription_id: String,
        event_ids: Vec<String>,
    ) -> BoxFuture<'_, std::result::Result<usize, MemoryError>>;
}

#[derive(Debug, Clone)]
struct RedisMemoryStore {
    client: redis::Client,
}

#[derive(Debug, Clone, Default)]
struct InMemoryMemoryStore {
    events: Arc<Mutex<HashMap<String, Vec<MemoryEvent>>>>,
    subscriptions: Arc<Mutex<HashMap<String, MemorySubscription>>>,
    acked: Arc<Mutex<HashMap<String, BTreeSet<String>>>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MemoryProvenance {
    pub agent_id: String,
    pub runtime: String,
    pub sandbox_id: String,
    #[serde(default)]
    pub source: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct MemoryEvent {
    pub id: String,
    #[serde(rename = "type")]
    pub event_type: String,
    pub scope: String,
    pub subject: String,
    #[serde(default)]
    pub content: Value,
    pub provenance: MemoryProvenance,
    #[serde(default = "default_visibility")]
    pub visibility: String,
    #[serde(default = "default_sensitivity")]
    pub sensitivity: String,
    #[serde(default = "default_schema_version")]
    pub schema_version: u32,
    pub created_at: String,
}

#[derive(Debug, Deserialize)]
struct PublishMemoryEventRequest {
    #[serde(rename = "type")]
    event_type: String,
    scope: String,
    subject: String,
    #[serde(default)]
    content: Value,
    provenance: MemoryProvenance,
    #[serde(default = "default_visibility")]
    visibility: String,
    #[serde(default = "default_sensitivity")]
    sensitivity: String,
    #[serde(default = "default_schema_version")]
    schema_version: u32,
}

#[derive(Debug, Deserialize)]
struct QueryMemoryEventsRequest {
    scope: String,
    #[serde(rename = "type")]
    event_type: Option<String>,
    subject: Option<String>,
    agent_id: Option<String>,
    sandbox_id: Option<String>,
    limit: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct MemorySubscriber {
    agent_id: String,
    runtime: String,
    sandbox_id: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
struct MemorySubscriptionFilters {
    #[serde(default)]
    types: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct MemorySubscription {
    subscription_id: String,
    subscriber: MemorySubscriber,
    scope: String,
    #[serde(default)]
    filters: MemorySubscriptionFilters,
    #[serde(default = "default_delivery")]
    delivery: String,
}

#[derive(Debug, Deserialize)]
struct PollMemorySubscriptionRequest {
    limit: Option<usize>,
}

#[derive(Debug, Deserialize)]
struct AckMemoryEventsRequest {
    event_ids: Vec<String>,
}

#[derive(Debug, Serialize)]
struct MemoryEventsResponse {
    events: Vec<MemoryEvent>,
}

#[derive(Debug, Serialize)]
struct MemorySubscriptionResponse {
    subscription_id: String,
}

#[derive(Debug, Serialize)]
struct AckMemoryEventsResponse {
    acknowledged: usize,
}

#[derive(Debug, Serialize)]
struct ErrorResponse {
    error: String,
}

fn default_visibility() -> String {
    "shared".to_string()
}

fn default_sensitivity() -> String {
    "normal".to_string()
}

const fn default_schema_version() -> u32 {
    1
}

fn default_delivery() -> String {
    "pull".to_string()
}

fn now_ms_string() -> String {
    openshell_core::time::now_ms().to_string()
}

fn clamp_limit(limit: Option<usize>) -> usize {
    limit
        .unwrap_or(DEFAULT_QUERY_LIMIT)
        .clamp(1, MAX_QUERY_LIMIT)
}

fn scope_key(scope: &str) -> String {
    format!("mem:{scope}:events")
}

fn subscription_key(subscription_id: &str) -> String {
    format!("mem:subscription:{subscription_id}")
}

fn subscription_acked_key(subscription_id: &str) -> String {
    format!("mem:subscription:{subscription_id}:acked")
}

fn type_matches(actual: &str, requested: &str) -> bool {
    if let Some(prefix) = requested.strip_suffix(".*") {
        return actual.starts_with(&format!("{prefix}."));
    }
    actual == requested
}

fn event_matches_query(event: &MemoryEvent, query: &QueryMemoryEventsRequest) -> bool {
    if event.scope != query.scope {
        return false;
    }
    if let Some(event_type) = query.event_type.as_deref()
        && !type_matches(&event.event_type, event_type)
    {
        return false;
    }
    if let Some(subject) = query.subject.as_deref()
        && event.subject != subject
    {
        return false;
    }
    if let Some(agent_id) = query.agent_id.as_deref()
        && event.provenance.agent_id != agent_id
    {
        return false;
    }
    if let Some(sandbox_id) = query.sandbox_id.as_deref()
        && event.provenance.sandbox_id != sandbox_id
    {
        return false;
    }
    true
}

fn event_matches_subscription(event: &MemoryEvent, subscription: &MemorySubscription) -> bool {
    if event.scope != subscription.scope {
        return false;
    }
    subscription.filters.types.is_empty()
        || subscription
            .filters
            .types
            .iter()
            .any(|event_type| type_matches(&event.event_type, event_type))
}

fn events_from_stream_range(reply: StreamRangeReply) -> Vec<MemoryEvent> {
    reply
        .ids
        .into_iter()
        .filter_map(|stream_id| stream_id.get::<String>("event"))
        .filter_map(|value| serde_json::from_str::<MemoryEvent>(&value).ok())
        .collect()
}

fn contains_secret_candidate(value: &Value) -> bool {
    let Ok(serialized) = serde_json::to_string(value) else {
        return false;
    };
    let lower = serialized.to_ascii_lowercase();
    lower.contains("-----begin ")
        || lower.contains("api_key")
        || lower.contains("access_token")
        || lower.contains("secret")
        || lower.contains("password")
        || lower.contains("private_key")
}

fn validate_event_request(request: &PublishMemoryEventRequest) -> std::result::Result<(), String> {
    if request.event_type.trim().is_empty() {
        return Err("type is required".to_string());
    }
    if request.scope.trim().is_empty() {
        return Err("scope is required".to_string());
    }
    if request.subject.trim().is_empty() {
        return Err("subject is required".to_string());
    }
    if request.provenance.agent_id.trim().is_empty()
        || request.provenance.runtime.trim().is_empty()
        || request.provenance.sandbox_id.trim().is_empty()
    {
        return Err("provenance.agent_id, runtime, and sandbox_id are required".to_string());
    }
    if contains_secret_candidate(&request.content) {
        return Err("memory content looks like it may contain a secret".to_string());
    }
    Ok(())
}

impl MemoryStore {
    #[must_use]
    pub fn in_memory() -> Self {
        Self::from_driver(InMemoryMemoryStore::default())
    }

    fn from_driver(driver: impl MemoryStoreDriver + 'static) -> Self {
        Self {
            driver: Arc::new(driver),
        }
    }

    pub fn from_env() -> Result<Option<Self>> {
        let backend = std::env::var("OPENSHELL_MEMORY_BACKEND").unwrap_or_default();
        let redis_url = std::env::var("OPENSHELL_MEMORY_REDIS_URL").unwrap_or_default();
        Self::from_env_values(&backend, &redis_url)
    }

    fn from_env_values(backend: &str, redis_url: &str) -> Result<Option<Self>> {
        let backend = backend.trim();
        let redis_url = redis_url.trim();
        if backend.trim().is_empty() && redis_url.trim().is_empty() {
            return Ok(None);
        }
        let selected_backend = if backend.is_empty() {
            MEMORY_BACKEND_REDIS
        } else {
            backend
        };
        match selected_backend {
            MEMORY_BACKEND_REDIS => {
                if redis_url.is_empty() {
                    return Err(Error::config(
                        "OPENSHELL_MEMORY_REDIS_URL is required when OPENSHELL_MEMORY_BACKEND=redis",
                    ));
                }
                let client = redis::Client::open(redis_url)
                    .map_err(|err| Error::config(format!("invalid Redis URL: {err}")))?;
                Ok(Some(Self::from_driver(RedisMemoryStore { client })))
            }
            MEMORY_BACKEND_IN_MEMORY => Ok(Some(Self::in_memory())),
            unsupported => Err(Error::config(format!(
                "unsupported OPENSHELL_MEMORY_BACKEND '{unsupported}'. Registered memory backends: {}",
                REGISTERED_MEMORY_BACKENDS.join(", ")
            ))),
        }
    }

    #[must_use]
    pub fn backend_name(&self) -> &'static str {
        self.driver.backend_name()
    }

    #[must_use]
    pub fn capabilities(&self) -> MemoryStoreCapabilities {
        self.driver.capabilities()
    }

    async fn publish(&self, event: MemoryEvent) -> std::result::Result<MemoryEvent, MemoryError> {
        self.driver.publish(event).await
    }

    async fn query(
        &self,
        query: QueryMemoryEventsRequest,
    ) -> std::result::Result<Vec<MemoryEvent>, MemoryError> {
        self.driver.query(query).await
    }

    async fn create_subscription(
        &self,
        subscription: MemorySubscription,
    ) -> std::result::Result<(), MemoryError> {
        self.driver.create_subscription(subscription).await
    }

    async fn poll_subscription(
        &self,
        subscription_id: String,
        limit: usize,
    ) -> std::result::Result<Vec<MemoryEvent>, MemoryError> {
        self.driver.poll_subscription(subscription_id, limit).await
    }

    async fn ack_events(
        &self,
        subscription_id: String,
        event_ids: Vec<String>,
    ) -> std::result::Result<usize, MemoryError> {
        self.driver.ack_events(subscription_id, event_ids).await
    }
}

impl MemoryStoreDriver for InMemoryMemoryStore {
    fn backend_name(&self) -> &'static str {
        MEMORY_BACKEND_IN_MEMORY
    }

    fn capabilities(&self) -> MemoryStoreCapabilities {
        MemoryStoreCapabilities {
            backend: self.backend_name(),
            durable: false,
            query: true,
            pull_subscriptions: true,
            acknowledgements: true,
        }
    }

    fn publish(
        &self,
        event: MemoryEvent,
    ) -> BoxFuture<'_, std::result::Result<MemoryEvent, MemoryError>> {
        async move { InMemoryMemoryStore::publish(self, event) }.boxed()
    }

    fn query(
        &self,
        query: QueryMemoryEventsRequest,
    ) -> BoxFuture<'_, std::result::Result<Vec<MemoryEvent>, MemoryError>> {
        async move { Ok(InMemoryMemoryStore::query(self, &query)) }.boxed()
    }

    fn create_subscription(
        &self,
        subscription: MemorySubscription,
    ) -> BoxFuture<'_, std::result::Result<(), MemoryError>> {
        async move {
            InMemoryMemoryStore::create_subscription(self, subscription);
            Ok(())
        }
        .boxed()
    }

    fn poll_subscription(
        &self,
        subscription_id: String,
        limit: usize,
    ) -> BoxFuture<'_, std::result::Result<Vec<MemoryEvent>, MemoryError>> {
        async move { InMemoryMemoryStore::poll_subscription(self, &subscription_id, limit) }.boxed()
    }

    fn ack_events(
        &self,
        subscription_id: String,
        event_ids: Vec<String>,
    ) -> BoxFuture<'_, std::result::Result<usize, MemoryError>> {
        async move { InMemoryMemoryStore::ack_events(self, &subscription_id, event_ids) }.boxed()
    }
}

impl InMemoryMemoryStore {
    fn publish(&self, event: MemoryEvent) -> std::result::Result<MemoryEvent, MemoryError> {
        self.events
            .lock()
            .expect("memory events lock poisoned")
            .entry(event.scope.clone())
            .or_default()
            .push(event.clone());
        Ok(event)
    }

    fn query(&self, query: &QueryMemoryEventsRequest) -> Vec<MemoryEvent> {
        let limit = clamp_limit(query.limit);
        self.events
            .lock()
            .expect("memory events lock poisoned")
            .get(&query.scope)
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .filter(|event| event_matches_query(event, query))
            .take(limit)
            .collect()
    }

    fn create_subscription(&self, subscription: MemorySubscription) {
        self.subscriptions
            .lock()
            .expect("memory subscriptions lock poisoned")
            .insert(subscription.subscription_id.clone(), subscription);
    }

    fn poll_subscription(
        &self,
        subscription_id: &str,
        limit: usize,
    ) -> std::result::Result<Vec<MemoryEvent>, MemoryError> {
        let subscription = self
            .subscriptions
            .lock()
            .expect("memory subscriptions lock poisoned")
            .get(subscription_id)
            .cloned()
            .ok_or(MemoryError::SubscriptionNotFound)?;
        let acked = self
            .acked
            .lock()
            .expect("memory ack lock poisoned")
            .get(subscription_id)
            .cloned()
            .unwrap_or_default();
        Ok(self
            .events
            .lock()
            .expect("memory events lock poisoned")
            .get(&subscription.scope)
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .filter(|event| !acked.contains(&event.id))
            .filter(|event| event_matches_subscription(event, &subscription))
            .take(limit)
            .collect())
    }

    fn ack_events(
        &self,
        subscription_id: &str,
        event_ids: Vec<String>,
    ) -> std::result::Result<usize, MemoryError> {
        if !self
            .subscriptions
            .lock()
            .expect("memory subscriptions lock poisoned")
            .contains_key(subscription_id)
        {
            return Err(MemoryError::SubscriptionNotFound);
        }
        let mut acked = self.acked.lock().expect("memory ack lock poisoned");
        let set = acked.entry(subscription_id.to_string()).or_default();
        let before = set.len();
        set.extend(event_ids);
        Ok(set.len().saturating_sub(before))
    }
}

impl MemoryStoreDriver for RedisMemoryStore {
    fn backend_name(&self) -> &'static str {
        MEMORY_BACKEND_REDIS
    }

    fn publish(
        &self,
        event: MemoryEvent,
    ) -> BoxFuture<'_, std::result::Result<MemoryEvent, MemoryError>> {
        RedisMemoryStore::publish(self, event).boxed()
    }

    fn query(
        &self,
        query: QueryMemoryEventsRequest,
    ) -> BoxFuture<'_, std::result::Result<Vec<MemoryEvent>, MemoryError>> {
        RedisMemoryStore::query(self, query).boxed()
    }

    fn create_subscription(
        &self,
        subscription: MemorySubscription,
    ) -> BoxFuture<'_, std::result::Result<(), MemoryError>> {
        RedisMemoryStore::create_subscription(self, subscription).boxed()
    }

    fn poll_subscription(
        &self,
        subscription_id: String,
        limit: usize,
    ) -> BoxFuture<'_, std::result::Result<Vec<MemoryEvent>, MemoryError>> {
        RedisMemoryStore::poll_subscription(self, subscription_id, limit).boxed()
    }

    fn ack_events(
        &self,
        subscription_id: String,
        event_ids: Vec<String>,
    ) -> BoxFuture<'_, std::result::Result<usize, MemoryError>> {
        RedisMemoryStore::ack_events(self, subscription_id, event_ids).boxed()
    }
}

impl RedisMemoryStore {
    async fn publish(&self, event: MemoryEvent) -> std::result::Result<MemoryEvent, MemoryError> {
        let client = self.client.clone();
        let key = scope_key(&event.scope);
        let payload = serde_json::to_string(&event)?;
        let event_for_return = event.clone();
        task::spawn_blocking(move || -> std::result::Result<MemoryEvent, MemoryError> {
            let mut connection = client.get_connection()?;
            redis::cmd("XADD")
                .arg(&key)
                .arg("*")
                .arg("event")
                .arg(payload)
                .query::<String>(&mut connection)?;
            Ok(event_for_return)
        })
        .await
        .map_err(|err| MemoryError::Join(err.to_string()))?
    }

    async fn query(
        &self,
        query: QueryMemoryEventsRequest,
    ) -> std::result::Result<Vec<MemoryEvent>, MemoryError> {
        let client = self.client.clone();
        task::spawn_blocking(
            move || -> std::result::Result<Vec<MemoryEvent>, MemoryError> {
                let mut connection = client.get_connection()?;
                let reply: StreamRangeReply = redis::cmd("XRANGE")
                    .arg(scope_key(&query.scope))
                    .arg("-")
                    .arg("+")
                    .query(&mut connection)?;
                Ok(events_from_stream_range(reply)
                    .into_iter()
                    .filter(|event| event_matches_query(event, &query))
                    .take(clamp_limit(query.limit))
                    .collect())
            },
        )
        .await
        .map_err(|err| MemoryError::Join(err.to_string()))?
    }

    async fn create_subscription(
        &self,
        subscription: MemorySubscription,
    ) -> std::result::Result<(), MemoryError> {
        let client = self.client.clone();
        task::spawn_blocking(move || -> std::result::Result<(), MemoryError> {
            let mut connection = client.get_connection()?;
            let key = subscription_key(&subscription.subscription_id);
            let payload = serde_json::to_string(&subscription)?;
            redis::cmd("SET")
                .arg(key)
                .arg(payload)
                .query::<()>(&mut connection)?;
            Ok(())
        })
        .await
        .map_err(|err| MemoryError::Join(err.to_string()))?
    }

    async fn poll_subscription(
        &self,
        subscription_id: String,
        limit: usize,
    ) -> std::result::Result<Vec<MemoryEvent>, MemoryError> {
        let client = self.client.clone();
        task::spawn_blocking(
            move || -> std::result::Result<Vec<MemoryEvent>, MemoryError> {
                let mut connection = client.get_connection()?;
                let subscription_payload: Option<String> = redis::cmd("GET")
                    .arg(subscription_key(&subscription_id))
                    .query(&mut connection)?;
                let subscription: MemorySubscription = subscription_payload
                    .ok_or(MemoryError::SubscriptionNotFound)
                    .and_then(|payload| {
                        serde_json::from_str(&payload).map_err(MemoryError::from)
                    })?;
                let acked: BTreeSet<String> = redis::cmd("SMEMBERS")
                    .arg(subscription_acked_key(&subscription_id))
                    .query(&mut connection)
                    .unwrap_or_default();
                let reply: StreamRangeReply = redis::cmd("XRANGE")
                    .arg(scope_key(&subscription.scope))
                    .arg("-")
                    .arg("+")
                    .query(&mut connection)?;
                Ok(events_from_stream_range(reply)
                    .into_iter()
                    .filter(|event| !acked.contains(&event.id))
                    .filter(|event| event_matches_subscription(event, &subscription))
                    .take(limit)
                    .collect())
            },
        )
        .await
        .map_err(|err| MemoryError::Join(err.to_string()))?
    }

    async fn ack_events(
        &self,
        subscription_id: String,
        event_ids: Vec<String>,
    ) -> std::result::Result<usize, MemoryError> {
        let client = self.client.clone();
        task::spawn_blocking(move || -> std::result::Result<usize, MemoryError> {
            let mut connection = client.get_connection()?;
            let exists: bool = redis::cmd("EXISTS")
                .arg(subscription_key(&subscription_id))
                .query(&mut connection)?;
            if !exists {
                return Err(MemoryError::SubscriptionNotFound);
            }
            let added: usize = redis::cmd("SADD")
                .arg(subscription_acked_key(&subscription_id))
                .arg(event_ids)
                .query(&mut connection)?;
            Ok(added)
        })
        .await
        .map_err(|err| MemoryError::Join(err.to_string()))?
    }
}

pub fn router(state: Arc<crate::ServerState>) -> Router {
    Router::new()
        .route("/v1/memory/events", post(publish_event))
        .route("/v1/memory/query", get(query_events))
        .route("/v1/memory/subscriptions", post(create_subscription))
        .route(
            "/v1/memory/subscriptions/{subscription_id}/poll",
            get(poll_subscription),
        )
        .route(
            "/v1/memory/subscriptions/{subscription_id}/ack",
            post(ack_events),
        )
        .with_state(state)
}

fn memory_error(error: MemoryError) -> impl IntoResponse {
    let status = match error {
        MemoryError::SubscriptionNotFound => StatusCode::NOT_FOUND,
        MemoryError::Redis(_) | MemoryError::Json(_) | MemoryError::Join(_) => {
            StatusCode::INTERNAL_SERVER_ERROR
        }
    };
    (
        status,
        Json(ErrorResponse {
            error: error.to_string(),
        }),
    )
}

fn bad_request(message: impl Into<String>) -> impl IntoResponse {
    (
        StatusCode::BAD_REQUEST,
        Json(ErrorResponse {
            error: message.into(),
        }),
    )
}

async fn publish_event(
    State(state): State<Arc<crate::ServerState>>,
    Json(request): Json<PublishMemoryEventRequest>,
) -> impl IntoResponse {
    let Some(store) = state.memory_store.as_ref() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if let Err(message) = validate_event_request(&request) {
        return bad_request(message).into_response();
    }
    let event = MemoryEvent {
        id: format!("evt_{}", uuid::Uuid::new_v4()),
        event_type: request.event_type,
        scope: request.scope,
        subject: request.subject,
        content: request.content,
        provenance: request.provenance,
        visibility: request.visibility,
        sensitivity: request.sensitivity,
        schema_version: request.schema_version,
        created_at: now_ms_string(),
    };
    match store.publish(event).await {
        Ok(event) => (StatusCode::CREATED, Json(event)).into_response(),
        Err(error) => memory_error(error).into_response(),
    }
}

async fn query_events(
    State(state): State<Arc<crate::ServerState>>,
    Query(query): Query<QueryMemoryEventsRequest>,
) -> impl IntoResponse {
    let Some(store) = state.memory_store.as_ref() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    match store.query(query).await {
        Ok(events) => Json(MemoryEventsResponse { events }).into_response(),
        Err(error) => memory_error(error).into_response(),
    }
}

async fn create_subscription(
    State(state): State<Arc<crate::ServerState>>,
    Json(subscription): Json<MemorySubscription>,
) -> impl IntoResponse {
    let Some(store) = state.memory_store.as_ref() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if subscription.subscription_id.trim().is_empty() {
        return bad_request("subscription_id is required").into_response();
    }
    if subscription.scope.trim().is_empty() {
        return bad_request("scope is required").into_response();
    }
    if subscription.delivery != "pull" {
        return bad_request("only pull subscriptions are supported").into_response();
    }
    let subscription_id = subscription.subscription_id.clone();
    match store.create_subscription(subscription).await {
        Ok(()) => Json(MemorySubscriptionResponse { subscription_id }).into_response(),
        Err(error) => memory_error(error).into_response(),
    }
}

async fn poll_subscription(
    State(state): State<Arc<crate::ServerState>>,
    Path(subscription_id): Path<String>,
    Query(query): Query<PollMemorySubscriptionRequest>,
) -> impl IntoResponse {
    let Some(store) = state.memory_store.as_ref() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    match store
        .poll_subscription(subscription_id, clamp_limit(query.limit))
        .await
    {
        Ok(events) => Json(MemoryEventsResponse { events }).into_response(),
        Err(error) => memory_error(error).into_response(),
    }
}

async fn ack_events(
    State(state): State<Arc<crate::ServerState>>,
    Path(subscription_id): Path<String>,
    Json(request): Json<AckMemoryEventsRequest>,
) -> impl IntoResponse {
    let Some(store) = state.memory_store.as_ref() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if request.event_ids.is_empty() {
        return bad_request("event_ids must be non-empty").into_response();
    }
    match store.ack_events(subscription_id, request.event_ids).await {
        Ok(acknowledged) => Json(AckMemoryEventsResponse { acknowledged }).into_response(),
        Err(error) => memory_error(error).into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_event(event_type: &str, subject: &str) -> MemoryEvent {
        MemoryEvent {
            id: format!("evt_{}", uuid::Uuid::new_v4()),
            event_type: event_type.to_string(),
            scope: "workspace:nemoclaw".to_string(),
            subject: subject.to_string(),
            content: serde_json::json!({ "summary": "test" }),
            provenance: MemoryProvenance {
                agent_id: "hermes:planner".to_string(),
                runtime: "hermes".to_string(),
                sandbox_id: "hermes-demo".to_string(),
                source: "agent_observation".to_string(),
            },
            visibility: default_visibility(),
            sensitivity: default_sensitivity(),
            schema_version: default_schema_version(),
            created_at: now_ms_string(),
        }
    }

    #[tokio::test]
    async fn in_memory_store_publishes_queries_polls_and_acks() {
        let store = MemoryStore::in_memory();
        assert_eq!(store.backend_name(), MEMORY_BACKEND_IN_MEMORY);
        assert_eq!(
            store.capabilities(),
            MemoryStoreCapabilities {
                backend: MEMORY_BACKEND_IN_MEMORY,
                durable: false,
                query: true,
                pull_subscriptions: true,
                acknowledgements: true,
            }
        );
        let event = store
            .publish(test_event("project.convention.updated", "testing"))
            .await
            .unwrap();
        store
            .create_subscription(MemorySubscription {
                subscription_id: "sub_hermes".to_string(),
                subscriber: MemorySubscriber {
                    agent_id: "hermes:planner".to_string(),
                    runtime: "hermes".to_string(),
                    sandbox_id: "hermes-demo".to_string(),
                },
                scope: "workspace:nemoclaw".to_string(),
                filters: MemorySubscriptionFilters {
                    types: vec!["project.*".to_string()],
                },
                delivery: default_delivery(),
            })
            .await
            .unwrap();

        let queried = store
            .query(QueryMemoryEventsRequest {
                scope: "workspace:nemoclaw".to_string(),
                event_type: Some("project.*".to_string()),
                subject: None,
                agent_id: None,
                sandbox_id: None,
                limit: None,
            })
            .await
            .unwrap();
        assert_eq!(queried, vec![event.clone()]);

        let polled = store
            .poll_subscription("sub_hermes".to_string(), 20)
            .await
            .unwrap();
        assert_eq!(polled, vec![event.clone()]);

        assert_eq!(
            store
                .ack_events("sub_hermes".to_string(), vec![event.id.clone()])
                .await
                .unwrap(),
            1
        );
        assert!(
            store
                .poll_subscription("sub_hermes".to_string(), 20)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn memory_store_factory_selects_registered_backends() {
        assert!(MemoryStore::from_env_values("", "").unwrap().is_none());

        let in_memory = MemoryStore::from_env_values(MEMORY_BACKEND_IN_MEMORY, "")
            .unwrap()
            .unwrap();
        assert_eq!(in_memory.backend_name(), MEMORY_BACKEND_IN_MEMORY);

        let missing_redis_url = MemoryStore::from_env_values(MEMORY_BACKEND_REDIS, "")
            .unwrap_err()
            .to_string();
        assert!(missing_redis_url.contains("OPENSHELL_MEMORY_REDIS_URL is required"));

        let unsupported = MemoryStore::from_env_values("vendor-bluefield", "")
            .unwrap_err()
            .to_string();
        assert!(unsupported.contains("unsupported OPENSHELL_MEMORY_BACKEND 'vendor-bluefield'"));
        assert!(unsupported.contains("redis, in-memory"));
    }

    #[test]
    fn event_validation_rejects_secret_candidates() {
        let request = PublishMemoryEventRequest {
            event_type: "project.secret.found".to_string(),
            scope: "workspace:nemoclaw".to_string(),
            subject: "credentials".to_string(),
            content: serde_json::json!({ "api_key": "abc123" }),
            provenance: MemoryProvenance {
                agent_id: "openclaw:main".to_string(),
                runtime: "openclaw".to_string(),
                sandbox_id: "openclaw-demo".to_string(),
                source: "agent_observation".to_string(),
            },
            visibility: default_visibility(),
            sensitivity: default_sensitivity(),
            schema_version: default_schema_version(),
        };

        assert_eq!(
            validate_event_request(&request).unwrap_err(),
            "memory content looks like it may contain a secret"
        );
    }
}
