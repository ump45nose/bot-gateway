use std::collections::{HashMap, HashSet};
use std::io::{Read, Seek, SeekFrom};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use http::header::{HeaderMap, HeaderName, HeaderValue, CONTENT_TYPE};
use indexmap::{IndexMap, IndexSet};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tokio::sync::{Mutex as AsyncMutex, Notify};
use tokio::task::JoinHandle;

use crate::commands::{application_update, public_name};
use crate::config::{
    is_valid_command, AppMode, BindingConfig, Config,
};
use crate::logging;
use crate::router::choose;
use crate::store::{
    now_secs, parse_json_i64, python_sorted_json, InvalidInput, OutboundCheck, ReplyThreadError,
    Store,
};
use crate::upstream::{BodyData, Upstream, UpstreamError, UpstreamPayload};

const READ_METHODS: &[&str] = &[
    "getMe",
    "getFile",
    "getChat",
    "getChatMember",
    "getChatAdministrators",
    "getUserProfilePhotos",
];

const SEND_METHODS: &[&str] = &[
    "sendMessage",
    "sendPhoto",
    "sendVideo",
    "sendDocument",
    "sendAudio",
    "sendVoice",
    "sendAnimation",
    "sendVideoNote",
    "sendSticker",
    "sendMediaGroup",
    "sendLocation",
    "sendContact",
    "sendPoll",
    "sendChatAction",
    "editMessageText",
    "editMessageCaption",
    "editMessageMedia",
    "editMessageReplyMarkup",
    "deleteMessage",
    "forwardMessage",
    "copyMessage",
    "answerCallbackQuery",
];

const TOPIC_METHODS: &[&str] = &[
    "createForumTopic",
    "editForumTopic",
    "closeForumTopic",
    "reopenForumTopic",
    "deleteForumTopic",
    "unpinAllForumTopicMessages",
];

pub fn failure(code: u16, description: &str) -> (u16, Value) {
    (
        code,
        json!({
            "ok": false,
            "error_code": code,
            "description": description
        }),
    )
}

pub fn ok_json(result: Value) -> Value {
    json!({
        "ok": true,
        "result": result
    })
}

pub struct Gateway {
    pub cfg: Config,
    pub store: Store,
    pub upstream: Upstream,
    stopped: AtomicBool,
    stop_notify: Notify,
    changed: Notify,
    poll_locks: HashMap<String, AsyncMutex<()>>,
    bot_locks: HashMap<String, AsyncMutex<()>>,
    menu_dirty: Mutex<HashMap<String, u64>>,
    credentials: HashMap<String, BindingConfig>,
}

impl Gateway {
    pub fn new(cfg: Config) -> Result<Arc<Self>, String> {
        let state_dir = cfg
            .state_dir
            .as_deref()
            .ok_or_else(|| "state_dir is required".to_string())?;
        let store = Store::open(state_dir)?;
        store.init_bots(cfg.bots.values())?;
        let upstream = Upstream::new(&cfg)?;

        let poll_locks = cfg
            .bindings
            .keys()
            .map(|name| (name.clone(), AsyncMutex::new(())))
            .collect();
        let bot_locks = cfg
            .bots
            .keys()
            .map(|name| (name.clone(), AsyncMutex::new(())))
            .collect();
        let menu_dirty = cfg.bots.keys().map(|name| (name.clone(), 1_u64)).collect();
        let credentials = cfg
            .bindings
            .values()
            .map(|b| (b.credential_hash.clone(), b.clone()))
            .collect();

        Ok(Arc::new(Self {
            cfg,
            store,
            upstream,
            stopped: AtomicBool::new(false),
            stop_notify: Notify::new(),
            changed: Notify::new(),
            poll_locks,
            bot_locks,
            menu_dirty: Mutex::new(menu_dirty),
            credentials,
        }))
    }

    pub fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::Relaxed)
    }

    pub async fn wait_stopped(&self) {
        while !self.is_stopped() {
            let notified = self.stop_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.is_stopped() {
                break;
            }
            notified.await;
        }
    }

    pub fn request_stop(&self) {
        self.stopped.store(true, Ordering::SeqCst);
        self.stop_notify.notify_waiters();
        self.changed.notify_waiters();
    }

    async fn wait_or_stop(&self, duration: Duration) -> bool {
        if self.is_stopped() {
            return true;
        }
        let notified = self.stop_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if self.is_stopped() {
            return true;
        }
        tokio::time::timeout(duration, notified).await.is_ok() || self.is_stopped()
    }

    pub fn authenticate(&self, credential: &str) -> Option<&BindingConfig> {
        let hash = hex::encode(Sha256::digest(credential.as_bytes()));
        let binding = self.credentials.get(&hash)?;
        if bool::from(credential.as_bytes().ct_eq(binding.credential.as_bytes())) {
            Some(binding)
        } else {
            None
        }
    }

    pub fn start_workers(self: &Arc<Self>) -> Vec<JoinHandle<()>> {
        let mut handles = Vec::new();
        for bot_name in self.cfg.bots.keys() {
            let gw = Arc::clone(self);
            let bot = bot_name.clone();
            handles.push(tokio::spawn(async move {
                gw.receive_loop(&bot).await;
            }));
        }
        for (bname, binding) in &self.cfg.bindings {
            if self.cfg.apps[&binding.app].mode == AppMode::Webhook {
                let gw = Arc::clone(self);
                let name = bname.clone();
                handles.push(tokio::spawn(async move {
                    gw.deliver_loop(&name).await;
                }));
            }
        }
        let gw = Arc::clone(self);
        handles.push(tokio::spawn(async move {
            gw.menus_loop().await;
        }));
        handles
    }

    pub async fn identity(&self, bot: &str) -> bool {
        let empty = Map::new();
        let (_, response) = self.upstream.api(bot, "getMe", &empty, None, 12).await;
        let expected_id = self.cfg.bots.get(bot).map(|b| b.id);
        let ok = response.get("ok").and_then(Value::as_bool) == Some(true);
        let actual_id = response
            .get("result")
            .and_then(|r| r.get("id"))
            .and_then(Value::as_i64);
        if !ok || actual_id != expected_id {
            let _ = self
                .store
                .set_bot_error(bot, Some("bot_identity_unavailable"));
            return false;
        }
        if let Ok(serialized) = serde_json::to_string(&response["result"]) {
            let _ = self.store.set_bot_identity(bot, &serialized);
            true
        } else {
            false
        }
    }

    pub async fn activate(&self, bot: &str, active_val: Option<&Value>) -> (u16, Value) {
        let Some(active) = active_val.and_then(Value::as_bool) else {
            return failure(400, "invalid_bot_activation");
        };
        let Some(lock) = self.bot_locks.get(bot) else {
            return failure(400, "invalid_bot_activation");
        };
        let _guard = lock.lock().await;
        let Ok(state) = self.store.bot(bot) else {
            return failure(500, "gateway_internal_error");
        };
        if active && !state.initialized {
            let mut req_params = Map::new();
            req_params.insert("offset".to_string(), Value::from(-1));
            req_params.insert("timeout".to_string(), Value::from(0));
            req_params.insert(
                "allowed_updates".to_string(),
                json!(["message", "callback_query"]),
            );
            let (status, result) = self
                .upstream
                .api(bot, "getUpdates", &req_params, None, 10)
                .await;
            if result.get("ok").and_then(Value::as_bool) != Some(true) {
                return (status, result);
            }
            let cursor = result
                .get("result")
                .and_then(Value::as_array)
                .and_then(|arr| {
                    arr.iter()
                        .filter_map(|u| u.get("update_id").and_then(Value::as_i64))
                        .map(|id| id + 1)
                        .max()
                })
                .unwrap_or(0);
            if self.store.set_bot_initialized_cursor(bot, cursor).is_err() {
                return failure(500, "gateway_internal_error");
            }
        }
        if self.store.set_bot_active(bot, active).is_err() {
            return failure(500, "gateway_internal_error");
        }
        (200, ok_json(json!({ "bot": bot, "active": active })))
    }

    async fn receive_loop(&self, bot: &str) {
        let mut delay: u64 = 1;
        while !self.is_stopped() {
            if let Err(err_kind) = self.receive_step(bot, &mut delay).await {
                let _ = self.store.set_bot_error(bot, Some("receiver_internal_error"));
                logging::error(&format!("bot={bot} receiver_error={err_kind}"));
                let _ = self.wait_or_stop(Duration::from_secs(5)).await;
            }
        }
    }

    async fn receive_step(&self, bot: &str, delay: &mut u64) -> Result<(), &'static str> {
        let state = self.store.bot(bot).map_err(|_| "StoreError")?;
        if state.identity.as_deref().unwrap_or("").is_empty() && !self.identity(bot).await {
            let _ = self.wait_or_stop(Duration::from_secs(10)).await;
            return Ok(());
        }
        if !state.active {
            let _ = self.wait_or_stop(Duration::from_secs(1)).await;
            return Ok(());
        }
        if !state.initialized {
            let (_, result) = self.activate(bot, Some(&Value::Bool(true))).await;
            if result.get("ok").and_then(Value::as_bool) != Some(true) {
                let _ = self.wait_or_stop(Duration::from_secs(5)).await;
            }
            return Ok(());
        }

        let (status, result) = {
            let lock = &self.bot_locks[bot];
            let _guard = lock.lock().await;
            let mut req_params = Map::new();
            req_params.insert("offset".to_string(), Value::from(state.cursor));
            req_params.insert("timeout".to_string(), Value::from(20));
            req_params.insert(
                "allowed_updates".to_string(),
                json!(["message", "callback_query"]),
            );
            self.upstream
                .api(bot, "getUpdates", &req_params, None, 30)
                .await
        };

        let _ = self.store.set_bot_poll_at(bot, now_secs());

        if result.get("ok").and_then(Value::as_bool) != Some(true) {
            let code = result
                .get("error_code")
                .and_then(Value::as_i64)
                .unwrap_or(i64::from(status));
            let err_label = match code {
                409 => "receiver_conflict",
                429 => "telegram_rate_limited",
                _ => "telegram_unavailable",
            };
            let _ = self.store.set_bot_error(bot, Some(err_label));
            logging::warn(&format!("bot={bot} receive={err_label}"));
            let wait_raw = result
                .get("parameters")
                .and_then(|p| p.get("retry_after"))
                .and_then(Value::as_i64)
                .unwrap_or(*delay as i64);
            let wait_secs = wait_raw.clamp(1, 300) as u64;
            let _ = self.wait_or_stop(Duration::from_secs(wait_secs)).await;
            *delay = (*delay * 2).min(60);
            return Ok(());
        }

        *delay = 1;
        let _ = self.store.set_bot_error(bot, None);

        if let Some(updates) = result.get("result").and_then(Value::as_array) {
            for update in updates {
                if update.get("update_id").and_then(Value::as_i64).is_none() {
                    return Err("ValueError");
                }
                let (binding_opt, reason, ctx) = choose(&self.cfg, &self.store, bot, update);
                let lease = binding_opt
                    .as_deref()
                    .and_then(|bname| self.cfg.bindings.get(bname))
                    .map(|b| {
                        if b.conversation_callbacks.contains(&ctx.data) {
                            600_u64
                        } else {
                            0_u64
                        }
                    })
                    .unwrap_or(0);
                self.store
                    .ingest(bot, update, binding_opt.as_deref(), reason, &ctx, lease)
                    .map_err(|_| "StoreError")?;
                if let (Some(cb_id), Some(_)) = (&ctx.callback_id, &binding_opt) {
                    self.ack_callback(bot, cb_id).await;
                }
            }
        }
        self.changed.notify_waiters();
        Ok(())
    }

    async fn ack_callback(&self, bot: &str, callback_id: &str) {
        let mut req_params = Map::new();
        req_params.insert(
            "callback_query_id".to_string(),
            Value::String(callback_id.to_string()),
        );
        let (_, result) = self
            .upstream
            .api(bot, "answerCallbackQuery", &req_params, None, 5)
            .await;
        if result.get("ok").and_then(Value::as_bool) == Some(true) {
            let _ = self.store.mark_callback_acked(bot, callback_id);
        }
    }

    pub async fn poll(
        &self,
        binding: &BindingConfig,
        params: &Map<String, Value>,
    ) -> (u16, Value) {
        if self.cfg.apps[&binding.app].mode != AppMode::Poll {
            return failure(403, "application_does_not_poll");
        }
        let offset = match params.get("offset") {
            Some(v) => match parse_json_i64(v) {
                Ok(n) if n > i64::MIN => n,
                _ => return failure(400, "invalid_poll_parameters"),
            },
            None => 0,
        };
        let raw_limit = match params.get("limit") {
            Some(v) => match parse_json_i64(v) {
                Ok(n) if (1..=100).contains(&n) => n as usize,
                _ => return failure(400, "invalid_poll_parameters"),
            },
            None => 100,
        };
        let timeout_secs = match params.get("timeout") {
            Some(v) => match parse_json_i64(v) {
                Ok(n) => n.clamp(0, 30) as u64,
                Err(InvalidInput) => return failure(400, "invalid_poll_parameters"),
            },
            None => 0,
        };
        let limit = raw_limit.min(binding.poll_limit);

        let lock = &self.poll_locks[&binding.name];
        let Ok(_guard) = lock.try_lock() else {
            return failure(409, "another_application_poll_is_active");
        };

        let deadline = tokio::time::Instant::now() + Duration::from_secs(timeout_secs);
        while !self.is_stopped() {
            let notified = self.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            let updates = match self
                .store
                .poll(&binding.name, offset, limit, binding.ack_on_delivery)
            {
                Ok(u) => u,
                Err(_) => return failure(500, "gateway_internal_error"),
            };
            let now = tokio::time::Instant::now();
            if !updates.is_empty() || now >= deadline {
                let transformed: Vec<Value> = updates
                    .iter()
                    .map(|u| application_update(&binding.command_prefix, u))
                    .collect();
                return (200, ok_json(Value::Array(transformed)));
            }
            let wait_dur = (deadline - now).min(Duration::from_secs(1));
            tokio::select! {
                _ = tokio::time::sleep(wait_dur) => {}
                _ = &mut notified => {}
                _ = self.stop_notify.notified() => break,
            }
        }
        (200, ok_json(Value::Array(Vec::new())))
    }

    async fn deliver_loop(&self, binding_name: &str) {
        let binding = &self.cfg.bindings[binding_name];
        let app = &self.cfg.apps[&binding.app];
        let endpoint = app.endpoint.as_deref().unwrap_or("");
        let secret_val = app.webhook_secret.as_deref().unwrap_or("");
        let bot_id_str = self.cfg.bots[&binding.bot].id.to_string();

        while !self.is_stopped() {
            let Ok(bot_state) = self.store.bot(&binding.bot) else {
                let _ = self.wait_or_stop(Duration::from_secs(3)).await;
                continue;
            };
            if !bot_state.active {
                let _ = self.wait_or_stop(Duration::from_millis(500)).await;
                continue;
            }
            let row = match self.store.due(binding_name) {
                Ok(Some(r)) => r,
                Ok(None) => {
                    let _ = self.wait_or_stop(Duration::from_millis(500)).await;
                    continue;
                }
                Err(_) => {
                    logging::error(&format!("binding={binding_name} delivery_error=StoreError"));
                    let _ = self.wait_or_stop(Duration::from_secs(3)).await;
                    continue;
                }
            };

            let step_res: Result<(), &'static str> = async {
                let raw_update: Value =
                    serde_json::from_str(&row.body).map_err(|_| "JSONDecodeError")?;
                let payload_val = application_update(&binding.command_prefix, &raw_update);
                let payload_bytes =
                    serde_json::to_vec(&payload_val).map_err(|_| "JSONEncodeError")?;

                let username = bot_state
                    .identity
                    .as_deref()
                    .and_then(|s| serde_json::from_str::<Value>(s).ok())
                    .and_then(|v| {
                        v.get("username")
                            .and_then(Value::as_str)
                            .map(str::to_string)
                    })
                    .unwrap_or_default();

                let mut headers = HeaderMap::new();
                headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
                let secret_hdr_name = HeaderName::from_bytes(app.secret_header.as_bytes())
                    .map_err(|_| "InvalidHeader")?;
                let secret_hdr_val =
                    HeaderValue::from_str(secret_val).map_err(|_| "InvalidHeader")?;
                headers.insert(secret_hdr_name, secret_hdr_val);
                headers.insert(
                    HeaderName::from_static("x-telegram-bot-id"),
                    HeaderValue::from_str(&bot_id_str).map_err(|_| "InvalidHeader")?,
                );
                headers.insert(
                    HeaderName::from_static("x-telegram-bot-username"),
                    HeaderValue::from_str(&username).map_err(|_| "InvalidHeader")?,
                );

                let exp = (row.attempts.saturating_add(1)).clamp(0, 8) as u32;
                let delay = 2_u64.pow(exp).min(300);

                match self
                    .upstream
                    .post_webhook(endpoint, headers, payload_bytes)
                    .await
                {
                    Ok(code) => {
                        let accepted = (200..300).contains(&code);
                        let permanent = matches!(code, 400 | 404 | 410 | 422);
                        let err_str = if accepted {
                            None
                        } else {
                            Some(format!("webhook_http_{code}"))
                        };
                        self.store
                            .delivery(&row, accepted, err_str.as_deref(), permanent, delay)
                            .map_err(|_| "StoreError")?;
                    }
                    Err(UpstreamError) => {
                        self.store
                            .delivery(&row, false, Some("webhook_unavailable"), false, delay)
                            .map_err(|_| "StoreError")?;
                    }
                }
                Ok(())
            }
            .await;

            if let Err(err_kind) = step_res {
                logging::error(&format!("binding={binding_name} delivery_error={err_kind}"));
                let _ = self.wait_or_stop(Duration::from_secs(3)).await;
            }
        }
    }

    pub fn authorized(
        &self,
        binding: &BindingConfig,
        method: &str,
        params: &Map<String, Value>,
    ) -> Result<bool, InvalidInput> {
        let caps = &binding.capabilities;
        if READ_METHODS.contains(&method) {
            if method == "getFile" {
                if !caps.contains("files") {
                    return Ok(false);
                }
                let fid = params.get("file_id").and_then(json_value_as_cow_str);
                if !self.store.file_allowed_by_id(binding, fid.as_deref()) {
                    return Ok(false);
                }
            }
        } else if TOPIC_METHODS.contains(&method) {
            if !caps.contains("topics") {
                return Ok(false);
            }
        } else if !SEND_METHODS.contains(&method) || !caps.contains("send") {
            return Ok(false);
        }

        if let Some(chat_val) = params.get("chat_id") {
            let chat_str = json_param_to_py_str(chat_val);
            if !binding.allowed_chats.iter().any(|c| c == &chat_str) {
                return Ok(false);
            }
            if !binding.topics.is_empty() {
                let req_thread = match params.get("message_thread_id") {
                    None | Some(Value::Null) => 0,
                    Some(v) => parse_json_i64(v)?,
                };
                let matches_topic = binding
                    .topics
                    .iter()
                    .any(|t| t.chat_id == chat_str && t.thread_id == req_thread);
                if !matches_topic && !method.starts_with("edit") && method != "deleteMessage" {
                    return Ok(false);
                }
            }
        }

        if let Some(from_chat_val) = params.get("from_chat_id") {
            let from_chat_str = json_param_to_py_str(from_chat_val);
            if !binding.allowed_chats.iter().any(|c| c == &from_chat_str) {
                return Ok(false);
            }
        }

        if is_param_truthy(params.get("message_id")) && is_param_truthy(params.get("chat_id")) {
            let mid = parse_json_i64(&params["message_id"])?;
            let chat_str = json_param_to_py_str(&params["chat_id"]);
            if let Some(owner) = crate::router::RouterStore::owner(&self.store, &binding.bot, &chat_str, mid) {
                if owner != binding.name {
                    return Ok(false);
                }
            }
        }

        if method == "answerCallbackQuery" {
            let Some(cb_id) = params
                .get("callback_query_id")
                .and_then(json_value_as_cow_str)
            else {
                return Ok(false);
            };
            let owner = self.store.callback_binding(&binding.bot, &cb_id);
            if owner.as_deref() != Some(binding.name.as_str()) {
                return Ok(false);
            }
        }

        Ok(true)
    }

    pub async fn api(
        &self,
        binding: &BindingConfig,
        method: &str,
        mut params: Map<String, Value>,
        mut body: Option<BodyData>,
        content_type: Option<&str>,
        request_id: Option<&str>,
    ) -> Result<(u16, Value), InvalidInput> {
        let bot = &binding.bot;
        if method == "getUpdates" {
            return Ok(self.poll(binding, &params).await);
        }
        if matches!(
            method,
            "getMyCommands" | "setMyCommands" | "deleteMyCommands"
        ) {
            return Ok(self.commands(binding, method, &params));
        }
        if method == "getWebhookInfo" {
            return Ok((
                200,
                ok_json(json!({
                    "url": "",
                    "has_custom_certificate": false,
                    "pending_update_count": 0
                })),
            ));
        }
        if method == "deleteWebhook" {
            return Ok((200, ok_json(Value::Bool(true))));
        }
        if method == "getMe" {
            let mut identity = self.store.bot(bot).ok().and_then(|b| b.identity);
            if identity.as_deref().unwrap_or("").is_empty() {
                if !self.identity(bot).await {
                    return Ok(failure(503, "bot_identity_unavailable"));
                }
                identity = self.store.bot(bot).ok().and_then(|b| b.identity);
            }
            let parsed: Value = identity
                .as_deref()
                .and_then(|s| serde_json::from_str(s).ok())
                .ok_or(InvalidInput)?;
            return Ok((200, ok_json(parsed)));
        }

        let mut extra = Map::new();
        if (method.starts_with("send")
            || method.starts_with("forward")
            || method.starts_with("copy"))
            && !params.contains_key("message_thread_id")
        {
            match self.store.reply_thread(binding, &params) {
                Ok(Some(thread)) if thread != 0 => {
                    params.insert("message_thread_id".to_string(), Value::from(thread));
                    extra.insert("message_thread_id".to_string(), Value::from(thread));
                }
                Ok(_) => {}
                Err(ReplyThreadError::Required) => {
                    return Ok(failure(400, "message_thread_id_required"));
                }
                Err(ReplyThreadError::InvalidParam) => return Err(InvalidInput),
            }
        }

        if !self.authorized(binding, method, &params)? {
            return Ok(failure(403, "application_permission_denied"));
        }

        let bot_state = self.store.bot(bot).map_err(|_| InvalidInput)?;
        if !bot_state.active {
            return Ok(failure(503, "bot_not_active"));
        }

        if method == "answerCallbackQuery" && !is_param_truthy(params.get("text")) {
            if let Some(cb_id) = params
                .get("callback_query_id")
                .and_then(json_value_as_cow_str)
            {
                if self.store.callback_acked(bot, &cb_id) {
                    return Ok((200, ok_json(Value::Bool(true))));
                }
            }
        }

        let receipt = match request_id {
            Some(rid) if !rid.is_empty() => format!("{}:{rid}", binding.name),
            _ => random_hex_32(),
        };

        let fingerprint = compute_fingerprint(
            method,
            &params,
            if request_id.is_some_and(|r| !r.is_empty()) {
                body.as_mut()
            } else {
                None
            },
        )?;

        let chat_str = params
            .get("chat_id")
            .map(json_param_to_py_str)
            .unwrap_or_default();
        let thread_i64 = match params.get("message_thread_id") {
            None | Some(Value::Null) => 0,
            Some(v) => parse_json_i64(v)?,
        };

        match self
            .store
            .outbound_begin(&receipt, &binding.name, method, &chat_str, thread_i64, &fingerprint)
            .map_err(|_| InvalidInput)?
        {
            OutboundCheck::Conflict(desc) => return Ok(failure(409, desc)),
            OutboundCheck::Cached(code, cached) => return Ok((code, cached)),
            OutboundCheck::Proceed => {}
        }

        let latest_state = self.store.bot(bot).map_err(|_| InvalidInput)?;
        let now = now_secs();
        let (status, result) = if latest_state.pause_until > now {
            let retry_after = ((latest_state.pause_until - now) as i64 + 1).max(1);
            (
                429,
                json!({
                    "ok": false,
                    "error_code": 429,
                    "description": "bot_rate_limited",
                    "parameters": { "retry_after": retry_after }
                }),
            )
        } else {
            self.upstream
                .api(
                    bot,
                    method,
                    &params,
                    Some(UpstreamPayload {
                        body: body.as_mut(),
                        content_type,
                        extra: &extra,
                    }),
                    35,
                )
                .await
        };

        if result.get("ok").and_then(Value::as_bool) == Some(true) {
            if let Some(res_val) = result.get("result") {
                let _ = self.store.remember(bot, &binding.name, res_val);
                if method == "getFile" {
                    if let (Some(fpath), Some(fid)) = (
                        res_val.get("file_path").and_then(Value::as_str),
                        params.get("file_id").and_then(json_value_as_cow_str),
                    ) {
                        if !fpath.is_empty() {
                            let _ = self.store.set_file_path(bot, &binding.name, &fid, fpath);
                        }
                    }
                }
            }
        } else if result.get("error_code").and_then(Value::as_i64) == Some(429) {
            let retry_after = result
                .get("parameters")
                .and_then(|p| p.get("retry_after"))
                .and_then(Value::as_i64)
                .unwrap_or(1);
            let _ = self
                .store
                .set_bot_pause_until(bot, now_secs() + retry_after as f64);
        }

        let _ = self.store.outbound_finish(&receipt, &result);
        Ok((status, result))
    }

    pub fn commands(
        &self,
        binding: &BindingConfig,
        method: &str,
        params: &Map<String, Value>,
    ) -> (u16, Value) {
        if !binding.capabilities.contains("commands") {
            return failure(403, "application_permission_denied");
        }
        let res: Result<(u16, Value), ()> = (|| {
            let scope_val = match params.get("scope") {
                None => json!({ "type": "default" }),
                Some(Value::String(s)) => serde_json::from_str::<Value>(s).map_err(|_| ())?,
                Some(other) => other.clone(),
            };
            let Some(scope_obj) = scope_val.as_object() else {
                return Err(());
            };
            if !scope_obj.contains_key("type") {
                return Err(());
            }
            if let Some(cid) = scope_obj.get("chat_id") {
                if !cid.is_null() {
                    let cid_str = json_param_to_py_str(cid);
                    if !binding.allowed_chats.iter().any(|c| c == &cid_str) {
                        return Ok(failure(403, "application_permission_denied"));
                    }
                }
            }

            let scope_key = python_sorted_json(&scope_val, true);
            let language = match params.get("language_code") {
                None => String::new(),
                Some(Value::String(s)) => s.clone(),
                Some(_) => return Err(()),
            };
            if !language.is_empty()
                && (!(2..=3).contains(&language.len())
                    || !language.bytes().all(|b| b.is_ascii_lowercase()))
            {
                return Err(());
            }

            if method == "getMyCommands" {
                if let Some(body) = self
                    .store
                    .get_commands(&binding.name, &scope_key, &language)
                    .map_err(|_| ())?
                {
                    let parsed: Value = serde_json::from_str(&body).map_err(|_| ())?;
                    return Ok((200, ok_json(parsed)));
                }
                let default_menu = serde_json::to_value(&binding.menu).map_err(|_| ())?;
                return Ok((200, ok_json(default_menu)));
            }

            let commands_val = if method == "setMyCommands" {
                match params.get("commands") {
                    None => Value::Array(Vec::new()),
                    Some(Value::String(s)) => serde_json::from_str::<Value>(s).map_err(|_| ())?,
                    Some(other) => other.clone(),
                }
            } else {
                Value::Array(Vec::new())
            };

            let Some(commands_arr) = commands_val.as_array() else {
                return Err(());
            };
            if commands_arr.len() > 100 {
                return Err(());
            }
            for item in commands_arr {
                let Some(obj) = item.as_object() else {
                    return Err(());
                };
                let cmd = obj.get("command").and_then(Value::as_str).unwrap_or("");
                let Some(desc) = obj.get("description").and_then(Value::as_str) else {
                    return Err(());
                };
                let desc_chars = desc.chars().count();
                if !is_valid_command(cmd)
                    || !is_valid_command(&public_name(&binding.command_prefix, cmd))
                    || !(1..=256).contains(&desc_chars)
                {
                    return Err(());
                }
            }

            let serialized = serde_json::to_string(commands_arr).map_err(|_| ())?;
            self.store
                .set_commands(&binding.name, &scope_key, &language, &serialized)
                .map_err(|_| ())?;
            if let Ok(mut guard) = self.menu_dirty.lock() {
                *guard.entry(binding.bot.clone()).or_insert(0) += 1;
            }
            Ok((200, ok_json(Value::Bool(true))))
        })();

        match res {
            Ok(resp) => resp,
            Err(()) => failure(400, "invalid_commands"),
        }
    }

    async fn menus_loop(&self) {
        while !self.wait_or_stop(Duration::from_secs(1)).await {
            for bot in self.cfg.bots.keys() {
                let Ok(state) = self.store.bot(bot) else {
                    continue;
                };
                let revision = self
                    .menu_dirty
                    .lock()
                    .ok()
                    .and_then(|g| g.get(bot).copied())
                    .unwrap_or(0);
                if revision == 0 || !state.active || state.pause_until > now_secs() {
                    continue;
                }
                if let Err(err_kind) = self.sync_bot_menus(bot, revision).await {
                    logging::error(&format!("bot={bot} menu_error={err_kind}"));
                    let _ = self.wait_or_stop(Duration::from_secs(5)).await;
                }
            }
        }
    }

    async fn sync_bot_menus(&self, bot: &str, revision: u64) -> Result<(), &'static str> {
        let bindings: Vec<&BindingConfig> = self
            .cfg
            .bindings
            .values()
            .filter(|b| b.bot == bot)
            .collect();
        let bnames: Vec<&str> = bindings.iter().map(|b| b.name.as_str()).collect();
        let rows_by_binding = self
            .store
            .all_commands_for_bindings(&bnames)
            .map_err(|_| "StoreError")?;

        let mut scopes: IndexSet<(String, String)> = IndexSet::new();
        scopes.insert(("{\"type\":\"default\"}".to_string(), String::new()));
        for rows in rows_by_binding.values() {
            for r in rows {
                scopes.insert((r.scope.clone(), r.language.clone()));
            }
        }

        let mut claimed: HashMap<String, String> = HashMap::new();
        for b in &bindings {
            let mut cmds: HashSet<&str> = b.commands.iter().map(String::as_str).collect();
            for m in &b.menu {
                cmds.insert(m.command.as_str());
            }
            for cmd in cmds {
                claimed.insert(public_name(&b.command_prefix, cmd), b.name.clone());
            }
        }

        let mut all_okay = true;
        for (scope_str, language) in scopes {
            let mut merged: IndexMap<String, Value> = IndexMap::new();
            for b in &bindings {
                let selected_row = rows_by_binding
                    .get(&b.name)
                    .and_then(|list| {
                        list.iter()
                            .find(|r| r.scope == scope_str && r.language == language)
                    });
                let commands_list: Vec<Value> = if let Some(row) = selected_row {
                    serde_json::from_str(&row.body).map_err(|_| "JSONDecodeError")?
                } else if scope_str == "{\"type\":\"default\"}" && language.is_empty() {
                    serde_json::to_value(&b.menu)
                        .ok()
                        .and_then(|v| v.as_array().cloned())
                        .unwrap_or_default()
                } else {
                    Vec::new()
                };

                for mut cmd_obj in commands_list {
                    let Some(raw_cmd) = cmd_obj.get("command").and_then(Value::as_str) else {
                        continue;
                    };
                    let pub_cmd = public_name(&b.command_prefix, raw_cmd);
                    let owner = claimed
                        .get(&pub_cmd)
                        .map(String::as_str)
                        .unwrap_or(b.name.as_str());
                    if owner == b.name {
                        merged.entry(pub_cmd.clone()).or_insert_with(|| {
                            if let Some(map) = cmd_obj.as_object_mut() {
                                map.insert("command".to_string(), Value::String(pub_cmd));
                            }
                            cmd_obj
                        });
                    }
                }
            }

            if merged.len() > 100 {
                return Err("ValueError");
            }

            let scope_json: Value =
                serde_json::from_str(&scope_str).map_err(|_| "JSONDecodeError")?;
            let mut req_params = Map::new();
            req_params.insert(
                "commands".to_string(),
                Value::Array(merged.into_values().collect()),
            );
            req_params.insert("scope".to_string(), scope_json);
            req_params.insert("language_code".to_string(), Value::String(language));

            let (_, result) = self
                .upstream
                .api(bot, "setMyCommands", &req_params, None, 10)
                .await;
            if result.get("error_code").and_then(Value::as_i64) == Some(429) {
                let retry_after = result
                    .get("parameters")
                    .and_then(|p| p.get("retry_after"))
                    .and_then(Value::as_i64)
                    .unwrap_or(1);
                let _ = self
                    .store
                    .set_bot_pause_until(bot, now_secs() + retry_after as f64);
            }
            all_okay = all_okay && (result.get("ok").and_then(Value::as_bool) == Some(true));
        }

        if all_okay {
            if let Ok(mut guard) = self.menu_dirty.lock() {
                if guard.get(bot).copied() == Some(revision) {
                    guard.insert(bot.to_string(), 0);
                }
            }
        }
        Ok(())
    }
}

fn json_param_to_py_str(val: &Value) -> String {
    match val {
        Value::String(s) => s.clone(),
        Value::Number(n) => n.to_string(),
        Value::Bool(true) => "True".to_string(),
        Value::Bool(false) => "False".to_string(),
        Value::Null => "None".to_string(),
        other => other.to_string(),
    }
}

fn json_value_as_cow_str(val: &Value) -> Option<String> {
    match val {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

fn is_param_truthy(opt: Option<&Value>) -> bool {
    match opt {
        None | Some(Value::Null) => false,
        Some(Value::Bool(b)) => *b,
        Some(Value::Number(n)) => n.as_i64() != Some(0) && n.as_f64() != Some(0.0),
        Some(Value::String(s)) => !s.is_empty(),
        Some(Value::Array(a)) => !a.is_empty(),
        Some(Value::Object(o)) => !o.is_empty(),
    }
}

fn compute_fingerprint(
    method: &str,
    params: &Map<String, Value>,
    body: Option<&mut BodyData>,
) -> Result<String, InvalidInput> {
    let mut hasher = Sha256::new();
    let sorted = python_sorted_json(&Value::Object(params.clone()), false);
    hasher.update(method.as_bytes());
    hasher.update(sorted.as_bytes());
    if let Some(body_data) = body {
        match body_data {
            BodyData::Empty => {}
            BodyData::Memory(bytes) => hasher.update(bytes),
            BodyData::File(file) => {
                file.seek(SeekFrom::Start(0)).map_err(|_| InvalidInput)?;
                let mut buf = [0_u8; 16 * 1024];
                loop {
                    let n = file.read(&mut buf).map_err(|_| InvalidInput)?;
                    if n == 0 {
                        break;
                    }
                    hasher.update(&buf[..n]);
                }
            }
        }
    }
    Ok(hex::encode(hasher.finalize()))
}

fn random_hex_32() -> String {
    let mut buf = [0_u8; 16];
    let rc = unsafe { libc::getrandom(buf.as_mut_ptr() as *mut libc::c_void, buf.len(), 0) };
    if rc != 16 {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        buf.copy_from_slice(&nanos.to_le_bytes());
    }
    hex::encode(buf)
}
