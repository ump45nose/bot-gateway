use std::convert::Infallible;
use std::io::{BufRead, BufReader, Seek, SeekFrom, Write};
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use futures_util::StreamExt;
use http::header::{
    AUTHORIZATION, CACHE_CONTROL, CONNECTION, CONTENT_LENGTH, CONTENT_TYPE, SERVER,
    TRANSFER_ENCODING,
};
use http::{Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::{Frame, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use percent_encoding::percent_decode_str;
use serde_json::{json, Map, Value};
use subtle::ConstantTimeEq;
use tokio::net::TcpListener;
use tokio::task::JoinSet;

use crate::config::BindingConfig;
use crate::engine::{failure, ok_json, Gateway};
use crate::store::InvalidInput;
use crate::upstream::{parse_content_type_mime_and_boundary, BodyData};

type BoxBody = http_body_util::combinators::BoxBody<Bytes, std::io::Error>;

pub async fn serve_on_listener(
    listener: TcpListener,
    gateway: Arc<Gateway>,
) -> Result<(), String> {
    let mut connections = JoinSet::new();
    loop {
        let accept_res = tokio::select! {
            res = listener.accept() => Some(res),
            _ = wait_until_stopped(&gateway) => None,
        };
        let Some(res) = accept_res else {
            break;
        };
        let (stream, _) = match res {
            Ok(pair) => pair,
            Err(_) => continue,
        };
        let _ = stream.set_nodelay(true);
        let gw = Arc::clone(&gateway);
        connections.spawn(async move {
            let io = TokioIo::new(stream);
            let svc = service_fn(move |req| {
                let gw = Arc::clone(&gw);
                async move { Ok::<_, Infallible>(handle_request(gw, req).await) }
            });
            let _ = http1::Builder::new()
                .keep_alive(true)
                .serve_connection(io, svc)
                .await;
        });
    }

    // Drain active HTTP connections cleanly within shutdown window.
    let _ = tokio::time::timeout(Duration::from_secs(10), async {
        while connections.join_next().await.is_some() {}
    })
    .await;
    connections.abort_all();
    Ok(())
}

pub async fn bind_listener(host: &str, port: u16) -> Result<(TcpListener, SocketAddr), String> {
    let addr_str = if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    };
    let listener = TcpListener::bind(&addr_str)
        .await
        .map_err(|e| format!("failed to bind {addr_str}: {e}"))?;
    let local_addr = listener
        .local_addr()
        .map_err(|e| format!("failed to read local_addr: {e}"))?;
    Ok((listener, local_addr))
}

async fn wait_until_stopped(gateway: &Gateway) {
    gateway.wait_stopped().await;
}

fn json_response(status: u16, value: &Value) -> Response<BoxBody> {
    let raw = encode_api_json(value);
    let len = raw.len();
    let mut builder = Response::builder()
        .status(StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR))
        .header(SERVER, "BotGateway/1")
        .header(CONTENT_TYPE, "application/json; charset=utf-8")
        .header(CACHE_CONTROL, "no-store")
        .header(CONTENT_LENGTH, len.to_string());
    if status >= 400 {
        builder = builder.header(CONNECTION, "close");
    }
    let body = Full::new(Bytes::from(raw))
        .map_err(|never| match never {})
        .boxed();
    builder.body(body).unwrap()
}

/// Compact JSON serializer keeping `"ok"` first to match Python / ShellCrash shell parsers 1:1.
pub fn encode_api_json(value: &Value) -> Vec<u8> {
    let Some(map) = value.as_object() else {
        return serde_json::to_vec(value).unwrap_or_default();
    };
    if !map.contains_key("ok") {
        return serde_json::to_vec(value).unwrap_or_default();
    }
    let mut out = Vec::with_capacity(128);
    out.push(b'{');
    let priority = [
        "ok",
        "result",
        "error_code",
        "description",
        "parameters",
        "gateway_uncertain",
    ];
    let mut first = true;
    for key in priority {
        if let Some(v) = map.get(key) {
            if !first {
                out.push(b',');
            }
            first = false;
            let _ = serde_json::to_writer(&mut out, key);
            out.push(b':');
            let _ = serde_json::to_writer(&mut out, v);
        }
    }
    for (k, v) in map {
        if priority.contains(&k.as_str()) {
            continue;
        }
        if !first {
            out.push(b',');
        }
        first = false;
        let _ = serde_json::to_writer(&mut out, k);
        out.push(b':');
        let _ = serde_json::to_writer(&mut out, v);
    }
    out.push(b'}');
    out
}

async fn handle_request(gateway: Arc<Gateway>, req: Request<Incoming>) -> Response<BoxBody> {
    if req.method() != Method::GET && req.method() != Method::POST {
        let (code, val) = failure(501, "unsupported_method");
        return json_response(code, &val);
    }

    let method_is_get = req.method() == Method::GET;
    let method_is_post = req.method() == Method::POST;
    let path = req.uri().path().to_string();
    let query = req.uri().query().unwrap_or("").to_string();

    if path == "/health" && method_is_get {
        return json_response(200, &json!({ "ok": true }));
    }

    let admin = path.starts_with("/v1/admin/");
    if admin {
        let auth_hdr = req
            .headers()
            .get(AUTHORIZATION)
            .and_then(|h| h.to_str().ok())
            .unwrap_or("");
        let cred = auth_hdr.strip_prefix("Bearer ").unwrap_or(auth_hdr);
        if !bool::from(cred.as_bytes().ct_eq(gateway.cfg.admin_secret.as_bytes())) {
            let (code, val) = failure(401, "unauthorized");
            return json_response(code, &val);
        }
    }

    let route_match = parse_bot_route(&path);
    let binding: Option<BindingConfig> = if let Some((_, ref raw_cred, _)) = route_match {
        let Ok(decoded_cred) = percent_decode_str(raw_cred).decode_utf8() else {
            let (code, val) = failure(400, "invalid_request");
            return json_response(code, &val);
        };
        gateway.authenticate(&decoded_cred).cloned()
    } else {
        None
    };

    if !admin && binding.is_none() {
        let (code, val) = failure(401, "unauthorized");
        return json_response(code, &val);
    }

    if req.headers().contains_key(TRANSFER_ENCODING) {
        let (code, val) = failure(413, "request_too_large_or_chunked");
        return json_response(code, &val);
    }

    let length: u64 = match req.headers().get(CONTENT_LENGTH) {
        None => 0,
        Some(hdr) => {
            let Ok(s) = hdr.to_str() else {
                let (code, val) = failure(400, "invalid_request");
                return json_response(code, &val);
            };
            let Ok(parsed) = s.trim().parse::<i64>() else {
                let (code, val) = failure(400, "invalid_request");
                return json_response(code, &val);
            };
            if parsed < 0 || (parsed as u64) > gateway.cfg.max_request_bytes {
                let (code, val) = failure(413, "request_too_large_or_chunked");
                return json_response(code, &val);
            }
            parsed as u64
        }
    };

    let content_type = req
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/x-www-form-urlencoded")
        .to_string();

    let request_id = match req.headers().get("x-request-id") {
        None => None,
        Some(hdr) => {
            let Ok(s) = hdr.to_str() else {
                let (code, val) = failure(400, "invalid_request");
                return json_response(code, &val);
            };
            if s.is_empty() {
                None
            } else if s.chars().count() > 128 || !is_python_printable(s) {
                let (code, val) = failure(400, "invalid_request");
                return json_response(code, &val);
            } else {
                Some(s.to_string())
            }
        }
    };

    let mut body_data = match read_request_body(
        req.into_body(),
        length,
        &content_type,
        &gateway.store.root,
    )
    .await
    {
        Ok(b) => b,
        Err(ReadBodyError::Invalid) => {
            let (code, val) = failure(400, "invalid_request");
            return json_response(code, &val);
        }
        Err(ReadBodyError::TimeoutOrIo) => {
            let (code, val) = failure(400, "invalid_request");
            return json_response(code, &val);
        }
    };

    let mut params = parse_query_params(&query);
    match extract_body_fields(&mut body_data, &content_type) {
        Ok(body_fields) => {
            for (k, v) in body_fields {
                params.insert(k, v);
            }
        }
        Err(InvalidInput) => {
            let (code, val) = failure(400, "invalid_request");
            return json_response(code, &val);
        }
    }

    if admin {
        if path == "/v1/admin/status" && method_is_get {
            return match gateway.store.status() {
                Ok(st) => match serde_json::to_value(st) {
                    Ok(v) => json_response(200, &ok_json(v)),
                    Err(_) => {
                        let (c, v) = failure(500, "gateway_internal_error");
                        json_response(c, &v)
                    }
                },
                Err(_) => {
                    let (c, v) = failure(500, "gateway_internal_error");
                    json_response(c, &v)
                }
            };
        } else if let Some(bot_name) = parse_admin_bot_active_path(&path) {
            if method_is_post {
                let (code, val) = gateway.activate(bot_name, params.get("active")).await;
                return json_response(code, &val);
            }
        }
        let (code, val) = failure(404, "not_found");
        return json_response(code, &val);
    }

    let Some((is_file, _, tail)) = route_match else {
        let (code, val) = failure(401, "unauthorized");
        return json_response(code, &val);
    };
    let binding = binding.unwrap();

    if is_file {
        let Ok(relative) = percent_decode_str(&tail).decode_utf8() else {
            let (code, val) = failure(400, "invalid_request");
            return json_response(code, &val);
        };
        return handle_file_proxy(&gateway, &binding, &relative).await;
    }

    let outbound_body = if length > 0 && method_is_post {
        Some(body_data)
    } else {
        None
    };

    match gateway
        .api(
            &binding,
            &tail,
            params,
            outbound_body,
            Some(&content_type),
            request_id.as_deref(),
        )
        .await
    {
        Ok((code, val)) => json_response(code, &val),
        Err(InvalidInput) => {
            let (code, val) = failure(400, "invalid_request");
            json_response(code, &val)
        }
    }
}

async fn handle_file_proxy(
    gateway: &Gateway,
    binding: &BindingConfig,
    relative: &str,
) -> Response<BoxBody> {
    if !binding.capabilities.contains("files")
        || relative.split('/').any(|seg| seg == "..")
        || !gateway.store.file_allowed_by_path(binding, relative)
    {
        let (code, val) = failure(403, "file_permission_denied");
        return json_response(code, &val);
    }

    let Ok(upstream_resp) = gateway.upstream.download_file(&binding.bot, relative).await else {
        let (code, val) = failure(502, "upstream_request_failed");
        return json_response(code, &val);
    };

    let status = upstream_resp.status();
    let ct = upstream_resp
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/octet-stream")
        .to_string();

    let byte_stream = upstream_resp.bytes_stream().map(|res| {
        res.map(Frame::data)
            .map_err(std::io::Error::other)
    });
    let timed_stream = TimeoutStream::new(Box::pin(byte_stream), Duration::from_secs(35));
    let boxed_body = BodyExt::boxed(StreamBody::new(timed_stream));

    Response::builder()
        .status(status)
        .header(SERVER, "BotGateway/1")
        .header(CONTENT_TYPE, ct)
        .header(CACHE_CONTROL, "no-store")
        .header(CONNECTION, "close")
        .body(boxed_body)
        .unwrap()
}

struct TimeoutStream<S> {
    inner: Pin<Box<S>>,
    timeout: Duration,
    deadline: Pin<Box<tokio::time::Sleep>>,
}

impl<S> TimeoutStream<S> {
    fn new(inner: Pin<Box<S>>, timeout: Duration) -> Self {
        Self {
            inner,
            timeout,
            deadline: Box::pin(tokio::time::sleep(timeout)),
        }
    }
}

impl<S> futures_util::Stream for TimeoutStream<S>
where
    S: futures_util::Stream<Item = Result<Frame<Bytes>, std::io::Error>>,
{
    type Item = Result<Frame<Bytes>, std::io::Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.inner.as_mut().poll_next(cx) {
            Poll::Ready(Some(item)) => {
                let next_deadline = tokio::time::Instant::now() + self.timeout;
                self.deadline.as_mut().reset(next_deadline);
                Poll::Ready(Some(item))
            }
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => match self.deadline.as_mut().poll(cx) {
                Poll::Ready(()) => Poll::Ready(Some(Err(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "upstream file stream timeout",
                )))),
                Poll::Pending => Poll::Pending,
            },
        }
    }
}

use std::future::Future;

enum ReadBodyError {
    Invalid,
    TimeoutOrIo,
}

async fn read_request_body(
    mut incoming: Incoming,
    expected_len: u64,
    content_type: &str,
    state_dir: &std::path::Path,
) -> Result<BodyData, ReadBodyError> {
    if expected_len == 0 {
        return Ok(BodyData::Empty);
    }

    let is_multipart = content_type
        .trim()
        .to_ascii_lowercase()
        .starts_with("multipart/");
    let use_disk = is_multipart || expected_len > 65536;

    let read_fut = async {
        if use_disk {
            let mut tmp =
                tempfile::tempfile_in(state_dir).map_err(|_| ReadBodyError::TimeoutOrIo)?;
            let mut received: u64 = 0;
            while received < expected_len {
                let Some(frame_res) = incoming.frame().await else {
                    return Err(ReadBodyError::Invalid);
                };
                let frame = frame_res.map_err(|_| ReadBodyError::Invalid)?;
                if let Ok(data) = frame.into_data() {
                    let to_take =
                        ((expected_len - received) as usize).min(data.len());
                    if (to_take as u64) < data.len() as u64 {
                        return Err(ReadBodyError::Invalid);
                    }
                    tmp.write_all(&data[..to_take])
                        .map_err(|_| ReadBodyError::TimeoutOrIo)?;
                    received += to_take as u64;
                }
            }
            tmp.flush().map_err(|_| ReadBodyError::TimeoutOrIo)?;
            Ok(BodyData::File(tmp))
        } else {
            let mut buf = BytesMut::with_capacity(expected_len as usize);
            while (buf.len() as u64) < expected_len {
                let Some(frame_res) = incoming.frame().await else {
                    return Err(ReadBodyError::Invalid);
                };
                let frame = frame_res.map_err(|_| ReadBodyError::Invalid)?;
                if let Ok(data) = frame.into_data() {
                    if (buf.len() + data.len()) as u64 > expected_len {
                        return Err(ReadBodyError::Invalid);
                    }
                    buf.extend_from_slice(&data);
                }
            }
            Ok(BodyData::Memory(buf.freeze()))
        }
    };

    tokio::time::timeout(Duration::from_secs(40), read_fut)
        .await
        .map_err(|_| ReadBodyError::TimeoutOrIo)?
}

fn parse_bot_route(path: &str) -> Option<(bool, String, String)> {
    let (is_file, rest) = if let Some(r) = path.strip_prefix("/file/bot") {
        (true, r)
    } else {
        let r = path.strip_prefix("/bot")?;
        (false, r)
    };
    let (cred, tail) = rest.split_once('/')?;
    if cred.is_empty() || tail.is_empty() {
        return None;
    }
    Some((is_file, cred.to_string(), tail.to_string()))
}

fn parse_admin_bot_active_path(path: &str) -> Option<&str> {
    let rest = path.strip_prefix("/v1/admin/bots/")?;
    let bot = rest.strip_suffix("/active")?;
    if bot.is_empty() || bot.contains('/') {
        return None;
    }
    let bytes = bot.as_bytes();
    if !bytes[0].is_ascii_lowercase() {
        return None;
    }
    if bytes[1..]
        .iter()
        .all(|&b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
    {
        Some(bot)
    } else {
        None
    }
}

fn parse_query_params(query: &str) -> Map<String, Value> {
    let mut map = Map::new();
    if query.is_empty() {
        return map;
    }
    for (k, v) in form_urlencoded::parse(query.as_bytes()) {
        map.insert(k.into_owned(), Value::String(v.into_owned()));
    }
    map
}

pub fn extract_body_fields(
    body: &mut BodyData,
    content_type: &str,
) -> Result<Map<String, Value>, InvalidInput> {
    let (kind, boundary_opt) = parse_content_type_mime_and_boundary(content_type);
    if kind == "multipart/form-data" {
        let Some(boundary) = boundary_opt else {
            return Err(InvalidInput);
        };
        if boundary.is_empty() || boundary.len() > 200 {
            return Err(InvalidInput);
        }
        return match body {
            BodyData::Empty => Ok(Map::new()),
            BodyData::Memory(bytes) => {
                let mut reader = BufReader::new(bytes.as_ref());
                parse_multipart_fields(&mut reader, &boundary).map_err(|_| InvalidInput)
            }
            BodyData::File(file) => {
                file.seek(SeekFrom::Start(0)).map_err(|_| InvalidInput)?;
                let mut reader = BufReader::with_capacity(16 * 1024, &*file);
                parse_multipart_fields(&mut reader, &boundary).map_err(|_| InvalidInput)
            }
        };
    }

    let raw_bytes: Vec<u8> = match body {
        BodyData::Empty => return Ok(Map::new()),
        BodyData::Memory(bytes) => {
            if bytes.len() > 1024 * 1024 {
                return Err(InvalidInput);
            }
            bytes.to_vec()
        }
        BodyData::File(file) => {
            file.seek(SeekFrom::Start(0)).map_err(|_| InvalidInput)?;
            let len = file.metadata().map_err(|_| InvalidInput)?.len();
            if len > 1024 * 1024 {
                return Err(InvalidInput);
            }
            let mut v = Vec::with_capacity(len as usize);
            std::io::Read::read_to_end(file, &mut v).map_err(|_| InvalidInput)?;
            v
        }
    };

    if raw_bytes.is_empty() {
        return Ok(Map::new());
    }
    if kind == "application/json" {
        let parsed: Value = serde_json::from_slice(&raw_bytes).map_err(|_| InvalidInput)?;
        let Some(obj) = parsed.as_object() else {
            return Err(InvalidInput);
        };
        return Ok(obj.clone());
    }

    let decoded = std::str::from_utf8(&raw_bytes).map_err(|_| InvalidInput)?;
    let mut map = Map::new();
    for (k, v) in form_urlencoded::parse(decoded.as_bytes()) {
        map.insert(k.into_owned(), Value::String(v.into_owned()));
    }
    Ok(map)
}

fn parse_multipart_fields<R: BufRead>(
    reader: &mut R,
    boundary: &str,
) -> Result<Map<String, Value>, ()> {
    let marker = format!("--{boundary}").into_bytes();
    let end_marker = format!("--{boundary}--").into_bytes();

    let mut result = Map::new();
    let mut in_headers = false;
    let mut headers: Vec<Vec<u8>> = Vec::new();
    let mut headers_bytes_total: usize = 0;
    let mut value: Vec<u8> = Vec::new();
    let mut name: Option<String> = None;
    let mut line = Vec::with_capacity(256);

    while read_bounded_line(reader, &mut line, 65536)? > 0 {
        let stripped = strip_crlf(&line);
        if stripped == marker.as_slice() || stripped == end_marker.as_slice() {
            if let Some(field_name) = name.take() {
                let val_trimmed = strip_crlf(&value);
                let val_str = std::str::from_utf8(val_trimmed).map_err(|_| ())?;
                result.insert(field_name, Value::String(val_str.to_string()));
            }
            in_headers = true;
            headers.clear();
            headers_bytes_total = 0;
            value.clear();
            if stripped == end_marker.as_slice() {
                break;
            }
        } else if in_headers {
            if line == b"\r\n" || line == b"\n" {
                name = extract_non_file_part_name(&headers)?;
                in_headers = false;
            } else {
                headers_bytes_total += line.len();
                if headers_bytes_total > 8192 {
                    return Err(());
                }
                headers.push(line.clone());
            }
        } else if name.is_some() {
            if value.len() + line.len() > 1024 * 1024 {
                return Err(());
            }
            value.extend_from_slice(&line);
        }
    }

    Ok(result)
}

/// Bounded equivalent of Python's `body.readline(65536)` so binary parts without `\n` never allocate > 64 KiB.
fn read_bounded_line<R: BufRead>(
    reader: &mut R,
    out: &mut Vec<u8>,
    max_bytes: usize,
) -> Result<usize, ()> {
    out.clear();
    while out.len() < max_bytes {
        let available = reader.fill_buf().map_err(|_| ())?;
        if available.is_empty() {
            break;
        }
        let limit = (max_bytes - out.len()).min(available.len());
        let slice = &available[..limit];
        if let Some(nl_pos) = slice.iter().position(|&b| b == b'\n') {
            let consume = nl_pos + 1;
            out.extend_from_slice(&slice[..consume]);
            reader.consume(consume);
            break;
        } else {
            out.extend_from_slice(slice);
            reader.consume(limit);
        }
    }
    Ok(out.len())
}

fn strip_crlf(mut bytes: &[u8]) -> &[u8] {
    while let Some(&last) = bytes.last() {
        if last == b'\r' || last == b'\n' {
            bytes = &bytes[..bytes.len() - 1];
        } else {
            break;
        }
    }
    bytes
}

fn extract_non_file_part_name(headers: &[Vec<u8>]) -> Result<Option<String>, ()> {
    let mut part_name = None;
    let mut has_filename = false;
    for raw in headers {
        let line = std::str::from_utf8(raw).map_err(|_| ())?;
        let Some((key, val)) = line.split_once(':') else {
            return Err(());
        };
        if key.trim().eq_ignore_ascii_case("content-disposition") {
            for param in val.split(';').skip(1) {
                let Some((pk, pv)) = param.split_once('=') else {
                    continue;
                };
                let pk_trim = pk.trim();
                let pv_trim = pv.trim();
                let unquoted = pv_trim
                    .strip_prefix('"')
                    .and_then(|s| s.strip_suffix('"'))
                    .unwrap_or(pv_trim);
                if pk_trim.eq_ignore_ascii_case("filename")
                    || pk_trim.eq_ignore_ascii_case("filename*")
                {
                    has_filename = true;
                } else if pk_trim.eq_ignore_ascii_case("name") {
                    part_name = Some(unquoted.to_string());
                }
            }
        }
    }
    if has_filename {
        Ok(None)
    } else {
        Ok(part_name)
    }
}

fn is_python_printable(s: &str) -> bool {
    s.chars().all(|c| {
        if c.is_ascii() {
            (0x20..=0x7E).contains(&(c as u8))
        } else {
            !c.is_control()
                && c != '\u{2028}'
                && c != '\u{2029}'
                && (!c.is_whitespace() || c == ' ')
        }
    })
}
