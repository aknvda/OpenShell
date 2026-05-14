// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Sandbox-local shared-memory HTTP API.
//!
//! Agents call `http://memory.local/v1/memory/...` through the sandbox proxy.
//! The proxy forwards the request to the OpenShell gateway memory facade, so
//! Redis credentials never enter the sandbox process environment.

use miette::{IntoDiagnostic, Result};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub const MEMORY_LOCAL_HOST: &str = "memory.local";

const MAX_MEMORY_LOCAL_BODY_BYTES: usize = 64 * 1024;
const MEMORY_LOCAL_BODY_READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(15);

#[derive(Debug)]
pub struct MemoryLocalContext {
    gateway_endpoint: Option<String>,
}

impl MemoryLocalContext {
    pub fn new(gateway_endpoint: Option<String>) -> Self {
        Self { gateway_endpoint }
    }
}

pub async fn handle_forward_request<S>(
    ctx: &MemoryLocalContext,
    method: &str,
    path: &str,
    initial_request: &[u8],
    client: &mut S,
) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let (route, _) = path.split_once('?').map_or((path, ""), |(r, q)| (r, q));
    if !route.starts_with("/v1/memory/") {
        return write_json_response(
            client,
            404,
            serde_json::json!({
                "error": "not_found",
                "detail": format!("memory.local route not found: {method} {route}")
            }),
        )
        .await;
    }

    let method = match method {
        "GET" => reqwest::Method::GET,
        "POST" => reqwest::Method::POST,
        _ => {
            return write_json_response(
                client,
                405,
                serde_json::json!({
                    "error": "method_not_allowed",
                    "detail": "memory.local supports GET and POST"
                }),
            )
            .await;
        }
    };

    let Some(endpoint) = ctx.gateway_endpoint.as_deref() else {
        return write_json_response(
            client,
            503,
            serde_json::json!({
                "error": "gateway_unavailable",
                "detail": "shared memory requires a gateway-connected sandbox"
            }),
        )
        .await;
    };

    let upstream_url = match build_upstream_url(endpoint, path) {
        Ok(url) => url,
        Err(error) => {
            return write_json_response(
                client,
                503,
                serde_json::json!({
                    "error": "gateway_endpoint_invalid",
                    "detail": error
                }),
            )
            .await;
        }
    };

    let body = read_request_body(initial_request, client).await?;
    let mut request = reqwest::Client::new()
        .request(method, upstream_url)
        .header(reqwest::header::ACCEPT, "application/json");
    if !body.is_empty() {
        request = request
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(body);
    }

    let response = match request.send().await {
        Ok(response) => response,
        Err(error) => {
            return write_json_response(
                client,
                502,
                serde_json::json!({
                    "error": "gateway_request_failed",
                    "detail": error.to_string()
                }),
            )
            .await;
        }
    };
    let status = response.status().as_u16();
    let body = match read_capped_response(response).await {
        Ok(body) => body,
        Err(error) => {
            return write_json_response(
                client,
                502,
                serde_json::json!({
                    "error": "gateway_response_failed",
                    "detail": error
                }),
            )
            .await;
        }
    };
    write_raw_response(client, status, &body).await
}

fn build_upstream_url(endpoint: &str, path: &str) -> std::result::Result<reqwest::Url, String> {
    let mut url = reqwest::Url::parse(endpoint).map_err(|error| error.to_string())?;
    if url.scheme() != "http" && url.scheme() != "https" {
        return Err("OPENSHELL_ENDPOINT must use http:// or https://".to_string());
    }
    let (route, query) = path
        .split_once('?')
        .map_or((path, None), |(route, query)| (route, Some(query)));
    url.set_path(route);
    url.set_query(query);
    Ok(url)
}

async fn read_capped_response(
    mut response: reqwest::Response,
) -> std::result::Result<Vec<u8>, String> {
    if let Some(content_length) = response.content_length()
        && content_length > MAX_MEMORY_LOCAL_BODY_BYTES as u64
    {
        return Err(format!(
            "memory.local upstream response exceeds {MAX_MEMORY_LOCAL_BODY_BYTES} bytes"
        ));
    }
    let mut body = Vec::new();
    loop {
        let Some(chunk) = response.chunk().await.map_err(|error| error.to_string())? else {
            return Ok(body);
        };
        if body.len() + chunk.len() > MAX_MEMORY_LOCAL_BODY_BYTES {
            return Err(format!(
                "memory.local upstream response exceeds {MAX_MEMORY_LOCAL_BODY_BYTES} bytes"
            ));
        }
        body.extend_from_slice(&chunk);
    }
}

async fn read_request_body<S>(initial_request: &[u8], client: &mut S) -> Result<Vec<u8>>
where
    S: AsyncRead + Unpin,
{
    let Some(header_end) = find_header_end(initial_request) else {
        return Ok(Vec::new());
    };
    let content_length = parse_content_length(&initial_request[..header_end])?;
    if content_length > MAX_MEMORY_LOCAL_BODY_BYTES {
        return Err(miette::miette!(
            "memory.local request body exceeds {MAX_MEMORY_LOCAL_BODY_BYTES} bytes"
        ));
    }

    let mut body = initial_request[header_end..].to_vec();
    if body.len() > content_length {
        body.truncate(content_length);
    }
    let read_loop = async {
        while body.len() < content_length {
            let remaining = content_length - body.len();
            let mut chunk = vec![0u8; remaining.min(8192)];
            let n = client.read(&mut chunk).await.into_diagnostic()?;
            if n == 0 {
                return Err(miette::miette!("memory.local request body ended early"));
            }
            body.extend_from_slice(&chunk[..n]);
        }
        Ok::<(), miette::Report>(())
    };
    tokio::time::timeout(MEMORY_LOCAL_BODY_READ_TIMEOUT, read_loop)
        .await
        .map_err(|_| miette::miette!("memory.local request body read timed out"))??;

    Ok(body)
}

fn parse_content_length(headers: &[u8]) -> Result<usize> {
    let headers = String::from_utf8_lossy(headers);
    for line in headers.lines().skip(1) {
        if let Some((name, value)) = line.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            return value
                .trim()
                .parse::<usize>()
                .into_diagnostic()
                .map_err(|_| miette::miette!("invalid memory.local Content-Length"));
        }
    }
    Ok(0)
}

fn find_header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4)
        .position(|window| window == b"\r\n\r\n")
        .map(|idx| idx + 4)
}

async fn write_json_response<S>(
    client: &mut S,
    status: u16,
    payload: serde_json::Value,
) -> Result<()>
where
    S: AsyncWrite + Unpin,
{
    write_raw_response(client, status, payload.to_string().as_bytes()).await
}

async fn write_raw_response<S>(client: &mut S, status: u16, body: &[u8]) -> Result<()>
where
    S: AsyncWrite + Unpin,
{
    let response_head = format!(
        "HTTP/1.1 {status} {}\r\n\
         Content-Type: application/json\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n\
         \r\n",
        status_text(status),
        body.len(),
    );
    client
        .write_all(response_head.as_bytes())
        .await
        .into_diagnostic()?;
    client.write_all(body).await.into_diagnostic()?;
    client.flush().await.into_diagnostic()?;
    Ok(())
}

fn status_text(status: u16) -> &'static str {
    match status {
        200 => "OK",
        201 => "Created",
        202 => "Accepted",
        400 => "Bad Request",
        404 => "Not Found",
        405 => "Method Not Allowed",
        500 => "Internal Server Error",
        502 => "Bad Gateway",
        503 => "Service Unavailable",
        _ => "OK",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;

    #[test]
    fn build_upstream_url_maps_memory_local_path_to_gateway_origin() {
        let url = build_upstream_url("http://127.0.0.1:8080/grpc", "/v1/memory/query?limit=5")
            .expect("url");

        assert_eq!(
            url.as_str(),
            "http://127.0.0.1:8080/v1/memory/query?limit=5"
        );
    }

    #[tokio::test]
    async fn handle_forward_request_rejects_non_memory_routes() {
        let ctx = MemoryLocalContext::new(Some("http://127.0.0.1:8080".to_string()));
        let (mut client, mut server) = tokio::io::duplex(4096);
        let request = b"GET http://memory.local/v1/other HTTP/1.1\r\nHost: memory.local\r\n\r\n";

        let task = tokio::spawn(async move {
            handle_forward_request(&ctx, "GET", "/v1/other", request, &mut server)
                .await
                .unwrap();
        });

        let mut received = Vec::new();
        client.read_to_end(&mut received).await.unwrap();
        task.await.unwrap();

        let response = String::from_utf8(received).unwrap();
        assert!(response.starts_with("HTTP/1.1 404 Not Found"));
        assert!(response.contains("memory.local route not found"));
    }
}
