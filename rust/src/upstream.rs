use std::collections::HashMap;
use std::io::{Read, Seek, SeekFrom, Write};
use std::time::Duration;

use bytes::Bytes;
use futures_util::StreamExt;
use http::HeaderMap;
use reqwest::redirect::Policy;
use serde_json::{json, Map, Value};
use tokio_util::io::ReaderStream;

use crate::config::Config;

#[derive(Debug, Clone, Copy)]
pub struct UpstreamError;

pub enum BodyData {
    Empty,
    Memory(Bytes),
    File(std::fs::File),
}

pub struct UpstreamPayload<'a> {
    pub body: Option<&'a mut BodyData>,
    pub content_type: Option<&'a str>,
    pub extra: &'a Map<String, Value>,
}

pub struct Upstream {
    upstream_base: String,
    bot_tokens: HashMap<String, String>,
    external_client: reqwest::Client,
    internal_client: reqwest::Client,
}

impl Upstream {
    pub fn new(cfg: &Config) -> Result<Self, String> {
        let mut ext_builder = reqwest::Client::builder()
            .redirect(Policy::none())
            .connect_timeout(Duration::from_secs(5))
            .pool_max_idle_per_host(2)
            .pool_idle_timeout(Duration::from_secs(30))
            .tcp_nodelay(true);
        if !cfg.proxy.is_empty() {
            let proxy = reqwest::Proxy::all(&cfg.proxy)
                .map_err(|_| "invalid proxy configuration".to_string())?;
            ext_builder = ext_builder.proxy(proxy);
        } else {
            ext_builder = ext_builder.no_proxy();
        }
        let external_client = ext_builder
            .build()
            .map_err(|e| format!("failed to build external http client: {e}"))?;

        let internal_client = reqwest::Client::builder()
            .redirect(Policy::none())
            .no_proxy()
            .connect_timeout(Duration::from_secs(3))
            .pool_max_idle_per_host(2)
            .pool_idle_timeout(Duration::from_secs(30))
            .tcp_nodelay(true)
            .build()
            .map_err(|e| format!("failed to build internal http client: {e}"))?;

        let bot_tokens = cfg
            .bots
            .iter()
            .map(|(k, b)| (k.clone(), b.token.clone()))
            .collect();

        Ok(Self {
            upstream_base: cfg.upstream_base.trim_end_matches('/').to_string(),
            bot_tokens,
            external_client,
            internal_client,
        })
    }

    pub fn url(&self, bot: &str, method_or_path: &str, is_file: bool) -> Result<String, UpstreamError> {
        let token = self.bot_tokens.get(bot).ok_or(UpstreamError)?;
        let prefix = if is_file { "/file/bot" } else { "/bot" };
        Ok(format!(
            "{}{}{}/{}",
            self.upstream_base, prefix, token, method_or_path
        ))
    }

    pub async fn api(
        &self,
        bot: &str,
        method: &str,
        params: &Map<String, Value>,
        payload: Option<UpstreamPayload<'_>>,
        timeout_secs: u64,
    ) -> (u16, Value) {
        match self
            .api_inner(bot, method, params, payload, timeout_secs)
            .await
        {
            Ok(pair) => pair,
            Err(UpstreamError) => (
                502,
                json!({
                    "ok": false,
                    "error_code": 502,
                    "description": "upstream_request_failed",
                    "gateway_uncertain": true
                }),
            ),
        }
    }

    async fn api_inner(
        &self,
        bot: &str,
        method: &str,
        params: &Map<String, Value>,
        payload: Option<UpstreamPayload<'_>>,
        timeout_secs: u64,
    ) -> Result<(u16, Value), UpstreamError> {
        let target_url = self.url(bot, method, false)?;
        let empty_extra = Map::new();
        let (body, content_type, extra) = match payload {
            Some(p) => (p.body, p.content_type, p.extra),
            None => (None, None, &empty_extra),
        };
        let ct = content_type.unwrap_or("application/x-www-form-urlencoded");
        let is_multipart = ct.trim().to_ascii_lowercase().starts_with("multipart/");

        let mut req = self.external_client.post(&target_url);

        match body {
            None | Some(BodyData::Empty) => {
                let encoded =
                    serde_json::to_vec(&Value::Object(params.clone())).map_err(|_| UpstreamError)?;
                req = req
                    .header(http::header::CONTENT_TYPE, "application/json")
                    .body(encoded);
            }
            Some(_) if !extra.is_empty() && !is_multipart => {
                let encoded =
                    serde_json::to_vec(&Value::Object(params.clone())).map_err(|_| UpstreamError)?;
                req = req
                    .header(http::header::CONTENT_TYPE, "application/json")
                    .body(encoded);
            }
            Some(BodyData::Memory(bytes)) => {
                req = req
                    .header(http::header::CONTENT_TYPE, ct)
                    .body(bytes.clone());
            }
            Some(BodyData::File(file)) => {
                if !extra.is_empty() {
                    append_multipart_extra(file, ct, extra)?;
                }
                file.seek(SeekFrom::Start(0)).map_err(|_| UpstreamError)?;
                let len = file.metadata().map_err(|_| UpstreamError)?.len();
                let mut cloned = file.try_clone().map_err(|_| UpstreamError)?;
                cloned.seek(SeekFrom::Start(0)).map_err(|_| UpstreamError)?;
                let async_file = tokio::fs::File::from_std(cloned);
                let stream = ReaderStream::with_capacity(async_file, 16 * 1024);
                req = req
                    .header(http::header::CONTENT_TYPE, ct)
                    .header(http::header::CONTENT_LENGTH, len)
                    .body(reqwest::Body::wrap_stream(stream));
            }
        }

        let read_dur = Duration::from_secs(timeout_secs);
        let response = tokio::time::timeout(
            Duration::from_secs(timeout_secs.saturating_add(5)),
            req.send(),
        )
        .await
        .map_err(|_| UpstreamError)?
        .map_err(|_| UpstreamError)?;

        let status = response.status().as_u16();
        let mut stream = response.bytes_stream();
        let mut data = Vec::new();
        while let Some(chunk_res) = tokio::time::timeout(read_dur, stream.next())
            .await
            .map_err(|_| UpstreamError)?
        {
            let chunk = chunk_res.map_err(|_| UpstreamError)?;
            if data.len() + chunk.len() > 8 * 1024 * 1024 {
                return Err(UpstreamError);
            }
            data.extend_from_slice(&chunk);
        }

        let value: Value = serde_json::from_slice(&data).map_err(|_| UpstreamError)?;
        if !value.is_object() || value.get("ok").is_none() {
            return Err(UpstreamError);
        }
        Ok((status, value))
    }

    pub async fn post_webhook(
        &self,
        endpoint: &str,
        headers: HeaderMap,
        payload: Vec<u8>,
    ) -> Result<u16, UpstreamError> {
        let req = self
            .internal_client
            .post(endpoint)
            .headers(headers)
            .body(payload)
            .timeout(Duration::from_secs(15));
        let resp = req.send().await.map_err(|_| UpstreamError)?;
        Ok(resp.status().as_u16())
    }

    pub async fn download_file(
        &self,
        bot: &str,
        relative: &str,
    ) -> Result<reqwest::Response, UpstreamError> {
        let target_url = self.url(bot, relative, true)?;
        let req = self
            .external_client
            .get(&target_url)
            .header(http::header::ACCEPT_ENCODING, "identity");
        tokio::time::timeout(Duration::from_secs(35), req.send())
            .await
            .map_err(|_| UpstreamError)?
            .map_err(|_| UpstreamError)
    }
}

pub fn parse_content_type_mime_and_boundary(content_type: &str) -> (String, Option<String>) {
    let mut parts = content_type.split(';');
    let mime = parts
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    let mut boundary = None;
    for param in parts {
        let Some((k, v)) = param.split_once('=') else {
            continue;
        };
        if k.trim().eq_ignore_ascii_case("boundary") {
            let trimmed = v.trim();
            let unquoted = trimmed
                .strip_prefix('"')
                .and_then(|s| s.strip_suffix('"'))
                .unwrap_or(trimmed);
            if !unquoted.is_empty() {
                boundary = Some(unquoted.to_string());
            }
        }
    }
    (mime, boundary)
}

fn append_multipart_extra(
    file: &mut std::fs::File,
    content_type: &str,
    extra: &Map<String, Value>,
) -> Result<(), UpstreamError> {
    let (_, Some(boundary)) = parse_content_type_mime_and_boundary(content_type) else {
        return Err(UpstreamError);
    };
    let ending = format!("--{boundary}--");
    let ending_bytes = ending.as_bytes();
    let size = file.seek(SeekFrom::End(0)).map_err(|_| UpstreamError)?;
    let lookback = (ending_bytes.len() + 8) as u64;
    let start_pos = size.saturating_sub(lookback);
    file.seek(SeekFrom::Start(start_pos))
        .map_err(|_| UpstreamError)?;
    let mut tail = Vec::new();
    file.read_to_end(&mut tail).map_err(|_| UpstreamError)?;

    let rel_pos = tail
        .windows(ending_bytes.len())
        .rposition(|w| w == ending_bytes)
        .ok_or(UpstreamError)?;
    let truncate_at = start_pos + rel_pos as u64;
    file.seek(SeekFrom::Start(truncate_at))
        .map_err(|_| UpstreamError)?;
    file.set_len(truncate_at).map_err(|_| UpstreamError)?;

    for (key, val) in extra {
        let val_str = match val {
            Value::String(s) => s.clone(),
            other => other.to_string(),
        };
        let part = format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"{key}\"\r\n\r\n{val_str}\r\n"
        );
        file.write_all(part.as_bytes()).map_err(|_| UpstreamError)?;
    }
    file.write_all(ending_bytes).map_err(|_| UpstreamError)?;
    file.write_all(b"\r\n").map_err(|_| UpstreamError)?;
    file.flush().map_err(|_| UpstreamError)?;
    Ok(())
}
