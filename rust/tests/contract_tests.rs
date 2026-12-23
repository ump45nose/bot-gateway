use std::collections::VecDeque;
use std::convert::Infallible;
use std::fs;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use http::{Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::net::TcpListener;

use bot_gateway::adapters::patch_shellcrash;
use bot_gateway::commands::{application_update, public_name};
use bot_gateway::config::{self, Config};
use bot_gateway::engine::Gateway;
use bot_gateway::logging;
use bot_gateway::router::{self, RouteContext, RouterStore};
use bot_gateway::server::{bind_listener, encode_api_json, serve_on_listener};

#[derive(Default)]
struct MockRouterStore {
    identity: Option<String>,
    owner: Option<String>,
    conversation: Option<String>,
}

impl RouterStore for MockRouterStore {
    fn bot_identity(&self, _bot: &str) -> Option<String> {
        self.identity.clone()
    }
    fn owner(&self, _bot: &str, _chat: &str, _message_id: i64) -> Option<String> {
        self.owner.clone()
    }
    fn conversation(&self, _bot: &str, _ctx: &RouteContext) -> Option<String> {
        self.conversation.clone()
    }
}

fn write_url_host_test_cfg(dir: &Path) -> Config {
    for (name, val) in [
        ("admin", "admin-secret"),
        ("bot", "12345:REAL_BOT_TOKEN"),
        ("hook", "hook-secret"),
        ("fav", "12345:FAV_KEY"),
        ("mp", "12345:MP_KEY"),
    ] {
        fs::write(dir.join(name), val).unwrap();
    }
    let cfg_path = dir.join("gateway.toml");
    let toml_text = format!(
        r#"
admin_token_file = "{admin}"
[bots.notice]
token_file = "{bot}"
allowed_users = [100]
[apps.favsync]
mode = "webhook"
endpoint = "http://127.0.0.1:18082/v1/telegram/crawl/webhook"
secret_file = "{hook}"
[apps.moviepilot]
mode = "poll"
[[bindings]]
name = "notice-favsync"
bot = "notice"
app = "favsync"
credential_file = "{fav}"
command_prefix = "tg"
commands = ["crawl", "laowang", "laowang_status", "laowang_pwd", "laowang_retry"]
telegram_links = true
date_ranges = true
url_hosts = ["laowang.vip", "www.laowang.vip"]
[[bindings]]
name = "notice-moviepilot"
bot = "notice"
app = "moviepilot"
credential_file = "{mp}"
command_prefix = "mp"
default = true
"#,
        admin = dir.join("admin").display(),
        bot = dir.join("bot").display(),
        hook = dir.join("hook").display(),
        fav = dir.join("fav").display(),
        mp = dir.join("mp").display(),
    );
    fs::write(&cfg_path, toml_text).unwrap();
    config::load(&cfg_path).unwrap()
}

fn msg(text: &str) -> Value {
    json!({
        "update_id": 1,
        "message": {
            "message_id": 1,
            "from": { "id": 100 },
            "chat": { "id": 100 },
            "text": text
        }
    })
}

#[test]
fn test_bare_laowang_urls_route_to_favsync_not_default() {
    let tmp = TempDir::new().unwrap();
    let cfg = write_url_host_test_cfg(tmp.path());
    let store = MockRouterStore::default();

    for text in [
        "https://laowang.vip/thread-3436919-1-1.html",
        "https://laowang.vip/thread-3436919-1-1.html mypass123",
        "https://www.laowang.vip/forum.php?mod=viewthread&tid=3436919",
    ] {
        let (binding, reason, _) = router::choose(&cfg, &store, "notice", &msg(text));
        assert_eq!(
            (binding.as_deref(), reason),
            (Some("notice-favsync"), "content_route"),
            "failed on {text}"
        );
    }

    // Normal URLs go to default route; t.me and @channel and date_ranges go to favsync.
    let (binding, reason, _) = router::choose(&cfg, &store, "notice", &msg("https://example.com/a"));
    assert_eq!(
        (binding.as_deref(), reason),
        (Some("notice-moviepilot"), "default_route")
    );
    let (binding, reason, _) = router::choose(&cfg, &store, "notice", &msg("https://t.me/somechan"));
    assert_eq!(
        (binding.as_deref(), reason),
        (Some("notice-favsync"), "content_route")
    );
    let (binding, reason, _) = router::choose(&cfg, &store, "notice", &msg("@some_channel"));
    assert_eq!(
        (binding.as_deref(), reason),
        (Some("notice-favsync"), "content_route")
    );
    let (binding, reason, _) =
        router::choose(&cfg, &store, "notice", &msg("2026-01-01 2026-01-31"));
    assert_eq!(
        (binding.as_deref(), reason),
        (Some("notice-favsync"), "content_route")
    );

    // Credentials or bare root rejected from url_hosts.
    for rejected in [
        "https://user@laowang.vip/thread-1-1-1.html",
        "https://@laowang.vip/thread-1-1-1.html",
        "https://laowang.vip/",
        "https://laowang.vip",
    ] {
        let (binding, reason, _) = router::choose(&cfg, &store, "notice", &msg(rejected));
        assert_eq!(
            (binding.as_deref(), reason),
            (Some("notice-moviepilot"), "default_route"),
            "should reject {rejected}"
        );
    }
}

#[test]
fn test_config_example_and_live_toml_shapes_parse_cleanly() {
    let example_path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../config.example.toml");
    let raw_example = fs::read_to_string(&example_path).unwrap();
    let mut counter = 0_u32;
    let parsed_example = config::load_with_secret_reader(&raw_example, |secret_path| {
        counter += 1;
        if secret_path.contains("real-token") {
            Ok("99999:SYNTHETIC_REAL_TOKEN".to_string())
        } else if secret_path.ends_with("-key") {
            Ok(format!("99999:SYNTHETIC_CRED_{counter}"))
        } else {
            Ok(format!("synthetic_secret_{counter}"))
        }
    })
    .expect("config.example.toml must parse cleanly");
    assert_eq!(parsed_example.bindings.len(), 3);

    // Read-only structural verification of live gateway.toml if present on NAS (never reading real secret files).
    let live_path = Path::new("/var/lib/compose/bot-gateway/config/gateway.toml");
    if let Ok(raw_live) = fs::read_to_string(live_path) {
        let mut idx = 0_u32;
        let parsed_live = config::load_with_secret_reader(&raw_live, |secret_path| {
            idx += 1;
            if secret_path.contains("real-token") || secret_path.contains("bot") && !secret_path.contains("key") && idx == 2 {
                Ok("888888:SYNTHETIC_BOT_TOKEN".to_string())
            } else if secret_path.contains("admin") || secret_path.contains("webhook") || secret_path.contains("secret") && !secret_path.contains("key") {
                Ok(format!("synthetic_plain_{idx}"))
            } else {
                Ok(format!("888888:SYNTHETIC_APP_CRED_{idx}"))
            }
        })
        .expect("live gateway.toml structure must parse cleanly");
        assert!(!parsed_live.bots.is_empty());
        assert!(!parsed_live.bindings.is_empty());
    }
}

#[test]
fn test_config_validation_rules() {
    let base_reader = |p: &str| -> Result<String, String> {
        match p {
            "admin" => Ok("adm".to_string()),
            "bot1" => Ok("111:REAL_ONE".to_string()),
            "cred1" => Ok("111:CRED_ONE".to_string()),
            "cred2" => Ok("111:CRED_TWO".to_string()),
            _ => Err("invalid secret file".to_string()),
        }
    };

    // serial infer_thread requires poll_limit = 1
    let bad_serial = r#"
admin_token_file = "admin"
[bots.b]
token_file = "bot1"
allowed_users = [1]
[apps.a]
mode = "poll"
[[bindings]]
name = "b-a"
bot = "b"
app = "a"
credential_file = "cred1"
infer_thread = "serial"
"#;
    assert_eq!(
        config::load_with_secret_reader(bad_serial, base_reader).unwrap_err(),
        "serial reply context requires poll_limit=1"
    );

    // send-only binding cannot receive updates
    let bad_send = r#"
admin_token_file = "admin"
[bots.b]
token_file = "bot1"
allowed_users = [1]
[apps.a]
mode = "send"
[[bindings]]
name = "b-a"
bot = "b"
app = "a"
credential_file = "cred1"
default = true
"#;
    assert_eq!(
        config::load_with_secret_reader(bad_send, base_reader).unwrap_err(),
        "send-only binding cannot receive updates"
    );

    // url_hosts collision on same bot
    let bad_host_collision = r#"
admin_token_file = "admin"
[bots.b]
token_file = "bot1"
allowed_users = [1]
[apps.a]
mode = "poll"
[[bindings]]
name = "b-one"
bot = "b"
app = "a"
credential_file = "cred1"
url_hosts = ["Example.COM"]
[[bindings]]
name = "b-two"
bot = "b"
app = "a"
credential_file = "cred2"
url_hosts = ["example.com"]
"#;
    assert_eq!(
        config::load_with_secret_reader(bad_host_collision, base_reader).unwrap_err(),
        "url host route collision"
    );
}

#[test]
fn test_command_namespace_rewriting_and_entities() {
    assert_eq!(public_name("tg", "crawl"), "tg_crawl");
    assert_eq!(public_name("", "crawl"), "crawl");

    let update = json!({
        "update_id": 10,
        "message": {
            "text": "/tg_crawl@NoticeBot https://t.me/group",
            "entities": [
                { "type": "bot_command", "offset": 0, "length": 19 },
                { "type": "url", "offset": 20, "length": 18 }
            ]
        }
    });
    let rewritten = application_update("tg", &update);
    assert_eq!(
        rewritten["message"]["text"],
        "/crawl@NoticeBot https://t.me/group"
    );
    assert_eq!(rewritten["message"]["entities"][0]["length"], 16);
    assert_eq!(rewritten["message"]["entities"][1]["offset"], 17);

    // Unprefixed legacy command passes through untouched.
    let plain = json!({
        "update_id": 11,
        "message": { "text": "/crawl https://t.me/group" }
    });
    assert_eq!(application_update("tg", &plain), plain);
}

#[test]
fn test_shellcrash_adapter_patch_idempotent() {
    let tmp = TempDir::new().unwrap();
    let menus = tmp.path().join("menus");
    fs::create_dir_all(&menus).unwrap();
    let script = menus.join("bot_tg.sh");
    fs::write(
        &script,
        "#!/bin/sh\nAPI=\"https://api.telegram.org/bot$TG_TOKEN\"\nAPI_FILE=\"https://api.telegram.org/file/bot$TG_TOKEN\"\n",
    )
    .unwrap();

    assert!(patch_shellcrash(tmp.path()).unwrap());
    let patched = fs::read_to_string(&script).unwrap();
    assert!(patched.contains("${TG_API_BASE:-https://api.telegram.org}/bot$TG_TOKEN"));
    assert!(patched.contains("${TG_API_BASE:-https://api.telegram.org}/file/bot$TG_TOKEN"));

    // Second invocation is idempotent.
    assert!(!patch_shellcrash(tmp.path()).unwrap());
}

#[test]
fn test_log_sanitization_never_leaks_secrets() {
    logging::register_secret("my-super-admin-secret-value");
    let dirty = "POST https://api.telegram.org/bot123456:ABCdef_12345/sendMessage auth=Bearer my-super-admin-secret-value path=/v1/admin/bots/notice/active raw=987654:ZyXwVu_987654";
    let clean = logging::sanitize(dirty);
    assert!(!clean.contains("my-super-admin-secret-value"));
    assert!(!clean.contains("ABCdef_12345"));
    assert!(!clean.contains("ZyXwVu_987654"));
    assert!(clean.contains("/v1/admin/bots/notice/active"));

    // Verify compact JSON puts "ok" first for ShellCrash shell grep compatibility.
    let encoded = String::from_utf8(encode_api_json(&json!({
        "description": "unauthorized",
        "error_code": 401,
        "ok": false
    })))
    .unwrap();
    assert_eq!(
        encoded,
        r#"{"ok":false,"error_code":401,"description":"unauthorized"}"#
    );
}

#[derive(Default)]
struct MockTelegramState {
    updates: VecDeque<Value>,
    sent_messages: Vec<(String, String, Vec<u8>)>,
    answered_callbacks: Vec<String>,
    set_commands: Vec<Value>,
    rate_limit_next_send: bool,
}

#[tokio::test]
async fn test_end_to_end_gateway_routes_adapters_and_store() {
    let tg_state = Arc::new(Mutex::new(MockTelegramState::default()));
    // Pre-activation update 50 should be skipped on initial bootstrap!
    tg_state.lock().unwrap().updates.push_back(json!({
        "update_id": 50,
        "message": { "message_id": 50, "from": { "id": 100 }, "chat": { "id": 100 }, "text": "old" }
    }));

    let tg_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tg_addr = tg_listener.local_addr().unwrap();
    let tg_state_srv = Arc::clone(&tg_state);
    let tg_task = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = tg_listener.accept().await else {
                break;
            };
            let st = Arc::clone(&tg_state_srv);
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let svc = service_fn(move |req: Request<Incoming>| {
                    let st = Arc::clone(&st);
                    async move {
                        let path = req.uri().path().to_string();
                        let ct = req
                            .headers()
                            .get(http::header::CONTENT_TYPE)
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_string();
                        let body_bytes = req
                            .into_body()
                            .collect()
                            .await
                            .map(|c| c.to_bytes().to_vec())
                            .unwrap_or_default();

                        if path == "/file/bot12345:REAL_TOKEN/photos/pic1.jpg" {
                            return Ok::<_, Infallible>(
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .header("Content-Type", "image/jpeg")
                                    .body(Full::new(Bytes::from_static(b"JPEG_BYTES_DATA")))
                                    .unwrap(),
                            );
                        }

                        let method = path.rsplit('/').next().unwrap_or("");
                        let parsed_json: Value =
                            serde_json::from_slice(&body_bytes).unwrap_or_else(|_| json!({}));

                        let (status, resp_json) = {
                            let mut guard = st.lock().unwrap();
                            match method {
                                "getMe" => (
                                    200,
                                    json!({
                                        "ok": true,
                                        "result": { "id": 12345, "is_bot": true, "username": "NoticeBot" }
                                    }),
                                ),
                                "getUpdates" => {
                                    let offset = parsed_json
                                        .get("offset")
                                        .and_then(Value::as_i64)
                                        .unwrap_or(0);
                                    if offset == -1 {
                                        let tail: Vec<Value> =
                                            guard.updates.iter().rev().take(1).cloned().collect();
                                        (200, json!({ "ok": true, "result": tail }))
                                    } else {
                                        while guard
                                            .updates
                                            .front()
                                            .and_then(|u| u.get("update_id"))
                                            .and_then(Value::as_i64)
                                            .is_some_and(|id| id < offset)
                                        {
                                            guard.updates.pop_front();
                                        }
                                        let batch: Vec<Value> =
                                            guard.updates.iter().cloned().collect();
                                        (200, json!({ "ok": true, "result": batch }))
                                    }
                                }
                                "answerCallbackQuery" => {
                                    if let Some(cid) = parsed_json
                                        .get("callback_query_id")
                                        .and_then(Value::as_str)
                                    {
                                        guard.answered_callbacks.push(cid.to_string());
                                    }
                                    (200, json!({ "ok": true, "result": true }))
                                }
                                "setMyCommands" => {
                                    guard.set_commands.push(parsed_json);
                                    (200, json!({ "ok": true, "result": true }))
                                }
                                "getFile" => (
                                    200,
                                    json!({
                                        "ok": true,
                                        "result": {
                                            "file_id": parsed_json.get("file_id").cloned().unwrap_or(Value::Null),
                                            "file_path": "photos/pic1.jpg"
                                        }
                                    }),
                                ),
                                "sendMessage" | "sendDocument" => {
                                    if guard.rate_limit_next_send {
                                        guard.rate_limit_next_send = false;
                                        (
                                            429,
                                            json!({
                                                "ok": false,
                                                "error_code": 429,
                                                "description": "Too Many Requests",
                                                "parameters": { "retry_after": 2 }
                                            }),
                                        )
                                    } else {
                                        guard.sent_messages.push((
                                            method.to_string(),
                                            ct.clone(),
                                            body_bytes.clone(),
                                        ));
                                        let msg_id = 500 + guard.sent_messages.len() as i64;
                                        let chat_id = parsed_json
                                            .get("chat_id")
                                            .and_then(|v| {
                                                v.as_i64().or_else(|| {
                                                    v.as_str().and_then(|s| s.parse().ok())
                                                })
                                            })
                                            .unwrap_or(100);
                                        (
                                            200,
                                            json!({
                                                "ok": true,
                                                "result": {
                                                    "message_id": msg_id,
                                                    "chat": { "id": chat_id },
                                                    "text": "ok"
                                                }
                                            }),
                                        )
                                    }
                                }
                                _ => (200, json!({ "ok": true, "result": true })),
                            }
                        };

                        Ok::<_, Infallible>(
                            Response::builder()
                                .status(StatusCode::from_u16(status).unwrap())
                                .header("Content-Type", "application/json")
                                .body(Full::new(Bytes::from(
                                    serde_json::to_vec(&resp_json).unwrap(),
                                )))
                                .unwrap(),
                        )
                    }
                });
                let _ = http1::Builder::new().serve_connection(io, svc).await;
            });
        }
    });

    // Start mock FavSync webhook receiver.
    let webhook_received: Arc<Mutex<Vec<(String, String, Value)>>> =
        Arc::new(Mutex::new(Vec::new()));
    let wh_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let wh_addr = wh_listener.local_addr().unwrap();
    let wh_store = Arc::clone(&webhook_received);
    let wh_task = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = wh_listener.accept().await else {
                break;
            };
            let wh_store = Arc::clone(&wh_store);
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let svc = service_fn(move |req: Request<Incoming>| {
                    let wh_store = Arc::clone(&wh_store);
                    async move {
                        let secret = req
                            .headers()
                            .get("x-telegram-bot-api-secret-token")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_string();
                        let bot_user = req
                            .headers()
                            .get("x-telegram-bot-username")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_string();
                        let raw = req.into_body().collect().await.unwrap().to_bytes();
                        let val: Value = serde_json::from_slice(&raw).unwrap();
                        wh_store.lock().unwrap().push((secret, bot_user, val));
                        Ok::<_, Infallible>(
                            Response::builder()
                                .status(StatusCode::OK)
                                .body(Full::new(Bytes::from_static(b"ok")))
                                .unwrap(),
                        )
                    }
                });
                let _ = http1::Builder::new().serve_connection(io, svc).await;
            });
        }
    });

    // Configure & launch Gateway.
    let tmp = TempDir::new().unwrap();
    let root = tmp.path();
    let state_dir = root.join("data");
    for (k, v) in [
        ("admin", "adm-secret-123"),
        ("bot", "12345:REAL_TOKEN"),
        ("hook", "fav-hook-secret"),
        ("fav_cred", "12345:FAV_CRED"),
        ("mp_cred", "12345:MP_CRED"),
        ("sc_cred", "12345:SC_CRED"),
        ("nt_cred", "12345:NT_CRED"),
    ] {
        fs::write(root.join(k), v).unwrap();
    }
    let cfg_file = root.join("gateway.toml");
    fs::write(
        &cfg_file,
        format!(
            r#"
host = "127.0.0.1"
port = 0
state_dir = "{state_dir}"
admin_token_file = "{admin}"
upstream_base = "http://{tg_addr}"

[bots.notice]
token_file = "{bot}"
allowed_users = [100]
initially_active = false

[apps.favsync]
mode = "webhook"
endpoint = "http://{wh_addr}/webhook"
secret_file = "{hook}"

[apps.moviepilot]
mode = "poll"

[apps.shellcrash]
mode = "poll"

[apps.notices]
mode = "send"

[[bindings]]
name = "notice-favsync"
bot = "notice"
app = "favsync"
credential_file = "{fav_cred}"
command_prefix = "tg"
commands = ["crawl"]
telegram_links = true
url_hosts = ["laowang.vip"]
menu = [{{ command = "crawl", description = "归档群组" }}]

[[bindings]]
name = "notice-moviepilot"
bot = "notice"
app = "moviepilot"
credential_file = "{mp_cred}"
command_prefix = "mp"
default = true
capabilities = ["send", "files", "commands", "topics"]

[[bindings]]
name = "notice-shellcrash"
bot = "notice"
app = "shellcrash"
credential_file = "{sc_cred}"
command_prefix = "sc"
commands = ["crash"]
callback_prefixes = ["sc:"]
conversation_callbacks = ["sc:ask"]
poll_limit = 1
infer_thread = "serial"
ack_on_delivery = true
capabilities = ["send", "files", "commands"]

[[bindings]]
name = "notice-notices"
bot = "notice"
app = "notices"
credential_file = "{nt_cred}"
capabilities = ["send", "topics"]
"#,
            state_dir = state_dir.display(),
            admin = root.join("admin").display(),
            tg_addr = tg_addr,
            bot = root.join("bot").display(),
            wh_addr = wh_addr,
            hook = root.join("hook").display(),
            fav_cred = root.join("fav_cred").display(),
            mp_cred = root.join("mp_cred").display(),
            sc_cred = root.join("sc_cred").display(),
            nt_cred = root.join("nt_cred").display(),
        ),
    )
    .unwrap();

    let cfg = config::load(&cfg_file).unwrap();
    let gateway = Gateway::new(cfg).unwrap();
    let (gw_listener, gw_addr) = bind_listener("127.0.0.1", 0).await.unwrap();
    let workers = gateway.start_workers();
    let gw_srv = Arc::clone(&gateway);
    let srv_task = tokio::spawn(async move {
        let _ = serve_on_listener(gw_listener, gw_srv).await;
    });

    let base = format!("http://{gw_addr}");
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. Healthcheck & Admin auth
    let health_resp = client.get(format!("{base}/health")).send().await.unwrap();
    assert_eq!(health_resp.status(), 200);
    assert_eq!(health_resp.text().await.unwrap(), r#"{"ok":true}"#);

    let unauth = client
        .get(format!("{base}/v1/admin/status"))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth.status(), 401);

    // 2. Inactive bot rejects outbound send with 503 bot_not_active, while getMe works.
    let get_me = client
        .get(format!("{base}/bot12345:MP_CRED/getMe"))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(get_me["result"]["username"], "NoticeBot");

    let send_inactive = client
        .post(format!("{base}/bot12345:NT_CRED/sendMessage"))
        .json(&json!({ "chat_id": 100, "text": "hello" }))
        .send()
        .await
        .unwrap();
    assert_eq!(send_inactive.status(), 503);

    // 3. Activate bot via admin API; update 50 is skipped!
    let act_resp = client
        .post(format!("{base}/v1/admin/bots/notice/active"))
        .header("Authorization", "Bearer adm-secret-123")
        .json(&json!({ "active": true }))
        .send()
        .await
        .unwrap();
    assert_eq!(act_resp.status(), 200);

    // 4. Enqueue updates on mock Telegram:
    // - 51: /tg_crawl -> favsync webhook (rewritten to /crawl)
    // - 52: /sc_crash in thread 42 -> shellcrash poll (ack_on_delivery + serial thread inference)
    // - 53: callback sc:ask -> shellcrash + 600s conversation lease
    // - 54: plain text "1.1.1.1" -> routed to shellcrash via conversation_route (and consumes lease!)
    // - 55: photo message -> moviepilot default_route (registers file_id "FILE_PIC_1")
    {
        let mut g = tg_state.lock().unwrap();
        g.updates.push_back(json!({
            "update_id": 51,
            "message": {
                "message_id": 101,
                "from": { "id": 100 },
                "chat": { "id": 100 },
                "text": "/tg_crawl https://t.me/archive_me",
                "entities": [{ "type": "bot_command", "offset": 0, "length": 9 }]
            }
        }));
        g.updates.push_back(json!({
            "update_id": 52,
            "message": {
                "message_id": 102,
                "message_thread_id": 42,
                "from": { "id": 100 },
                "chat": { "id": 100 },
                "text": "/sc_crash"
            }
        }));
        g.updates.push_back(json!({
            "update_id": 53,
            "callback_query": {
                "id": "cb-1",
                "from": { "id": 100 },
                "data": "sc:ask",
                "message": {
                    "message_id": 102,
                    "message_thread_id": 42,
                    "from": { "id": 8547841775_i64, "is_bot": true, "username": "NoticeBot" },
                    "chat": { "id": 100 }
                }
            }
        }));
        g.updates.push_back(json!({
            "update_id": 54,
            "message": {
                "message_id": 103,
                "message_thread_id": 42,
                "from": { "id": 100 },
                "chat": { "id": 100 },
                "text": "1.1.1.1"
            }
        }));
        g.updates.push_back(json!({
            "update_id": 55,
            "message": {
                "message_id": 104,
                "from": { "id": 100 },
                "chat": { "id": 100 },
                "text": "check photo",
                "photo": [{ "file_id": "FILE_PIC_1" }]
            }
        }));
    }

    // Wait for receiver + webhook delivery to process.
    for _ in 0..40 {
        if !webhook_received.lock().unwrap().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    {
        let wh = webhook_received.lock().unwrap();
        assert_eq!(wh.len(), 1);
        assert_eq!(wh[0].0, "fav-hook-secret");
        assert_eq!(wh[0].1, "NoticeBot");
        assert_eq!(wh[0].2["message"]["text"], "/crawl https://t.me/archive_me");
        assert_eq!(wh[0].2["message"]["entities"][0]["length"], 6);
    }

    // 5. ShellCrash polling: poll_limit=1 & ack_on_delivery=true delivers 52, then 53, then 54 without offset!
    let sc_u1 = client
        .get(format!("{base}/bot12345:SC_CRED/getUpdates"))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(sc_u1["result"].as_array().unwrap().len(), 1);
    assert_eq!(sc_u1["result"][0]["update_id"], 52);
    assert_eq!(sc_u1["result"][0]["message"]["text"], "/crash");

    let sc_u2_raw = client
        .get(format!("{base}/bot12345:SC_CRED/getUpdates"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    // ShellCrash menus/bot_tg.sh extracts CHATID via `grep -o '"id":[0-9]*' | tail -n1 | cut -d: -f2`.
    // Preserving Telegram field order keeps `message.from` (bot id) before `message.chat` (user id).
    let last_id = sc_u2_raw
        .match_indices("\"id\":")
        .filter_map(|(pos, _)| {
            let rest = &sc_u2_raw[pos + 5..];
            let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
            if digits.is_empty() { None } else { Some(digits) }
        })
        .last()
        .expect("raw callback update must contain numeric id fields");
    assert_eq!(
        last_id, "100",
        "last numeric id in raw ShellCrash update must be user chat id, not bot id; body={sc_u2_raw}"
    );
    let sc_u2: Value = serde_json::from_str(&sc_u2_raw).unwrap();
    assert_eq!(sc_u2["result"][0]["update_id"], 53);

    let sc_u3 = client
        .get(format!("{base}/bot12345:SC_CRED/getUpdates"))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(sc_u3["result"][0]["update_id"], 54);

    // 4th poll is empty because ack_on_delivery acknowledged 52..=54 automatically!
    let sc_u4 = client
        .get(format!("{base}/bot12345:SC_CRED/getUpdates"))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert!(sc_u4["result"].as_array().unwrap().is_empty());

    // 6. Multipart sendDocument from ShellCrash WITHOUT message_thread_id gets thread 42 injected!
    let boundary = "----GatewayTestBoundary7MA4YWxk";
    let multipart_body = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"chat_id\"\r\n\r\n100\r\n--{boundary}\r\nContent-Disposition: form-data; name=\"document\"; filename=\"test.txt\"\r\nContent-Type: text/plain\r\n\r\nhello-world\r\n--{boundary}--\r\n"
    );
    let mp_upload = client
        .post(format!("{base}/bot12345:SC_CRED/sendDocument"))
        .header(
            "Content-Type",
            format!("multipart/form-data; boundary={boundary}"),
        )
        .body(multipart_body)
        .send()
        .await
        .unwrap();
    assert_eq!(mp_upload.status(), 200);
    {
        let g = tg_state.lock().unwrap();
        let (_, _, ref raw_sent) = g.sent_messages.last().unwrap();
        let sent_str = String::from_utf8_lossy(raw_sent);
        assert!(
            sent_str.contains("name=\"message_thread_id\"\r\n\r\n42\r\n"),
            "multipart extra injection missing: {sent_str}"
        );
    }

    // 7. File isolation & proxy download on MoviePilot (update 55).
    let mp_updates = client
        .get(format!("{base}/bot12345:MP_CRED/getUpdates"))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(mp_updates["result"][0]["update_id"], 55);

    // ShellCrash cannot access MoviePilot's file_id.
    let sc_steal = client
        .get(format!(
            "{base}/bot12345:SC_CRED/getFile?file_id=FILE_PIC_1"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(sc_steal.status(), 403);

    let mp_get_file = client
        .get(format!(
            "{base}/bot12345:MP_CRED/getFile?file_id=FILE_PIC_1"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(mp_get_file.status(), 200);

    let dl_bytes = client
        .get(format!(
            "{base}/file/bot12345:MP_CRED/photos/pic1.jpg"
        ))
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(&dl_bytes[..], b"JPEG_BYTES_DATA");

    // Path traversal blocked.
    let traversal = client
        .get(format!(
            "{base}/file/bot12345:MP_CRED/photos/../pic1.jpg"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(traversal.status(), 403);

    // 8. Outbound X-Request-Id idempotency & conflict detection.
    let count_before = tg_state.lock().unwrap().sent_messages.len();
    let idem1 = client
        .post(format!("{base}/bot12345:NT_CRED/sendMessage"))
        .header("X-Request-Id", "req-001")
        .json(&json!({ "chat_id": 100, "text": "once" }))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    let idem2 = client
        .post(format!("{base}/bot12345:NT_CRED/sendMessage"))
        .header("X-Request-Id", "req-001")
        .json(&json!({ "chat_id": 100, "text": "once" }))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(idem1["result"]["message_id"], idem2["result"]["message_id"]);
    assert_eq!(tg_state.lock().unwrap().sent_messages.len(), count_before + 1);

    let conflict = client
        .post(format!("{base}/bot12345:NT_CRED/sendMessage"))
        .header("X-Request-Id", "req-001")
        .json(&json!({ "chat_id": 100, "text": "different!" }))
        .send()
        .await
        .unwrap();
    assert_eq!(conflict.status(), 409);

    // 9. Rate limit 429 propagates pause_until.
    tg_state.lock().unwrap().rate_limit_next_send = true;
    let rl1 = client
        .post(format!("{base}/bot12345:NT_CRED/sendMessage"))
        .json(&json!({ "chat_id": 100, "text": "hit429" }))
        .send()
        .await
        .unwrap();
    assert_eq!(rl1.status(), 429);
    let rl2 = client
        .post(format!("{base}/bot12345:NT_CRED/sendMessage"))
        .json(&json!({ "chat_id": 100, "text": "paused" }))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(rl2["description"], "bot_rate_limited");

    gateway.request_stop();
    let _ = srv_task.await;
    for w in workers {
        let _ = w.await;
    }
    tg_task.abort();
    wh_task.abort();
}

#[test]
fn test_router_full_priority_cascade_and_isolation() {
    let reader = |p: &str| -> Result<String, String> {
        match p {
            "adm" => Ok("adm-tok".to_string()),
            "bot" => Ok("55555:BOT_TOK".to_string()),
            "c1" => Ok("55555:CRED_ONE".to_string()),
            "c2" => Ok("55555:CRED_TWO".to_string()),
            "c3" => Ok("55555:CRED_THREE".to_string()),
            _ => Err("invalid secret file".to_string()),
        }
    };
    let raw = r#"
admin_token_file = "adm"
[bots.b]
token_file = "bot"
allowed_users = [100, 200]
[apps.poll_app]
mode = "poll"
[[bindings]]
name = "bind-restricted"
bot = "b"
app = "poll_app"
credential_file = "c1"
allowed_users = [100]
command_prefix = "rs"
commands = ["secret_cmd"]
callback_prefixes = ["rs:"]
[[bindings]]
name = "bind-topic"
bot = "b"
app = "poll_app"
credential_file = "c2"
topics = [{ chat_id = -100999, thread_id = 77 }]
allowed_chats = [100, 200, -100999]
[[bindings]]
name = "bind-default"
bot = "b"
app = "poll_app"
credential_file = "c3"
default = true
allowed_chats = [100, 200, -100999]
"#;
    let cfg = config::load_with_secret_reader(raw, reader).unwrap();

    // 1. Forbidden user (user 999 not in bot allowed_users)
    let st = MockRouterStore {
        identity: Some(r#"{"id":55555,"username":"MyNoticeBot"}"#.to_string()),
        ..Default::default()
    };
    let u_forbidden = json!({
        "update_id": 1,
        "message": { "message_id": 1, "from": { "id": 999 }, "chat": { "id": 999 }, "text": "hi" }
    });
    assert_eq!(
        router::choose(&cfg, &st, "b", &u_forbidden).1,
        "forbidden_user"
    );

    // 2. Command addressed to another bot vs our bot (case-insensitive)
    let u_other_bot = json!({
        "update_id": 2,
        "message": { "message_id": 2, "from": { "id": 100 }, "chat": { "id": 100 }, "text": "/secret_cmd@SomeoneElseBot" }
    });
    assert_eq!(
        router::choose(&cfg, &st, "b", &u_other_bot).1,
        "other_bot_command"
    );
    let u_our_bot = json!({
        "update_id": 3,
        "message": { "message_id": 3, "from": { "id": 100 }, "chat": { "id": 100 }, "text": "/rs_secret_cmd@mynoticebot" }
    });
    let (b_match, r_match, _) = router::choose(&cfg, &st, "b", &u_our_bot);
    assert_eq!(
        (b_match.as_deref(), r_match),
        (Some("bind-restricted"), "command_namespace")
    );

    // 3. User 200 invoking user-100-only `/rs_secret_cmd` gets `no_route` (blocked from falling through to default!)
    let u_blocked_ns = json!({
        "update_id": 4,
        "message": { "message_id": 4, "from": { "id": 200 }, "chat": { "id": 200 }, "text": "/rs_secret_cmd" }
    });
    let (b_blk, r_blk, _) = router::choose(&cfg, &st, "b", &u_blocked_ns);
    assert_eq!((b_blk, r_blk), (None, "no_route"));

    // 4. Callback on message owned by `bind-restricted` clicked by user 200 -> `forbidden_binding`
    let st_owned = MockRouterStore {
        owner: Some("bind-restricted".to_string()),
        ..Default::default()
    };
    let u_cb_forbidden = json!({
        "update_id": 5,
        "callback_query": {
            "id": "cb9",
            "from": { "id": 200 },
            "data": "any",
            "message": { "message_id": 10, "chat": { "id": 200 } }
        }
    });
    assert_eq!(
        router::choose(&cfg, &st_owned, "b", &u_cb_forbidden),
        (
            None,
            "forbidden_binding",
            router::context(&u_cb_forbidden)
        )
    );

    // 5. Reply route takes priority over topic & default route
    let st_reply = MockRouterStore {
        owner: Some("bind-restricted".to_string()),
        ..Default::default()
    };
    let u_reply = json!({
        "update_id": 6,
        "message": {
            "message_id": 11,
            "from": { "id": 100 },
            "chat": { "id": 100 },
            "reply_to_message": { "message_id": 9 },
            "text": "plain reply"
        }
    });
    let (b_rep, r_rep, _) = router::choose(&cfg, &st_reply, "b", &u_reply);
    assert_eq!(
        (b_rep.as_deref(), r_rep),
        (Some("bind-restricted"), "reply_route")
    );

    // 6. Topic route beats default route
    let u_topic = json!({
        "update_id": 7,
        "message": {
            "message_id": 12,
            "message_thread_id": 77,
            "from": { "id": 200 },
            "chat": { "id": -100999 },
            "text": "hello topic"
        }
    });
    let (b_top, r_top, _) = router::choose(&cfg, &st, "b", &u_topic);
    assert_eq!(
        (b_top.as_deref(), r_top),
        (Some("bind-topic"), "topic_route")
    );
}

#[tokio::test]
async fn test_commands_menu_merge_concurrent_poll_and_chunked_rejection() {
    let set_cmds_log: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let tg_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tg_addr = tg_listener.local_addr().unwrap();
    let cmds_srv = Arc::clone(&set_cmds_log);
    let tg_task = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = tg_listener.accept().await else {
                break;
            };
            let cmds_srv = Arc::clone(&cmds_srv);
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let svc = service_fn(move |req: Request<Incoming>| {
                    let cmds_srv = Arc::clone(&cmds_srv);
                    async move {
                        let path = req.uri().path().to_string();
                        let raw = req.into_body().collect().await.unwrap().to_bytes();
                        let val: Value = serde_json::from_slice(&raw).unwrap_or_else(|_| json!({}));
                        let method = path.rsplit('/').next().unwrap_or("");
                        let resp = match method {
                            "getMe" => json!({"ok": true, "result": {"id": 777, "username": "MenuBot"}}),
                            "getUpdates" => json!({"ok": true, "result": []}),
                            "setMyCommands" => {
                                cmds_srv.lock().unwrap().push(val);
                                json!({"ok": true, "result": true})
                            }
                            _ => json!({"ok": true, "result": {"message_id": 1, "chat": {"id": 100}}}),
                        };
                        Ok::<_, Infallible>(
                            Response::builder()
                                .status(StatusCode::OK)
                                .header("Content-Type", "application/json")
                                .body(Full::new(Bytes::from(serde_json::to_vec(&resp).unwrap())))
                                .unwrap(),
                        )
                    }
                });
                let _ = http1::Builder::new().serve_connection(io, svc).await;
            });
        }
    });

    let tmp = TempDir::new().unwrap();
    let root = tmp.path();
    for (k, v) in [
        ("adm", "adm-tok"),
        ("bot", "777:REAL_TOK"),
        ("c1", "777:CRED_A"),
        ("c2", "777:CRED_B"),
    ] {
        fs::write(root.join(k), v).unwrap();
    }
    let cfg_path = root.join("gateway.toml");
    fs::write(
        &cfg_path,
        format!(
            r#"
state_dir = "{state}"
admin_token_file = "{adm}"
upstream_base = "http://{tg_addr}"
[bots.notice]
token_file = "{bot}"
allowed_users = [100]
initially_active = true
[apps.a]
mode = "poll"
[[bindings]]
name = "b-one"
bot = "notice"
app = "a"
credential_file = "{c1}"
command_prefix = "mp"
menu = [{{ command = "sites", description = "站点列表" }}]
[[bindings]]
name = "b-two"
bot = "notice"
app = "a"
credential_file = "{c2}"
command_prefix = "sc"
topics = [{{ chat_id = 100, thread_id = 88 }}]
capabilities = ["send", "commands", "topics"]
"#,
            state = root.join("data").display(),
            adm = root.join("adm").display(),
            tg_addr = tg_addr,
            bot = root.join("bot").display(),
            c1 = root.join("c1").display(),
            c2 = root.join("c2").display(),
        ),
    )
    .unwrap();

    let cfg = config::load(&cfg_path).unwrap();
    let gateway = Gateway::new(cfg).unwrap();
    let (listener, addr) = bind_listener("127.0.0.1", 0).await.unwrap();
    let workers = gateway.start_workers();
    let gw_srv = Arc::clone(&gateway);
    let srv_task = tokio::spawn(async move {
        let _ = serve_on_listener(listener, gw_srv).await;
    });

    let base = format!("http://{addr}");
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // Dynamic setMyCommands merges with static menu as namespaced `mp_sites` + `sc_crash`.
    let set_res = client
        .post(format!("{base}/bot777:CRED_B/setMyCommands"))
        .json(&json!({
            "commands": [{ "command": "crash", "description": "控制面板" }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(set_res.status(), 200);

    let get_cmds = client
        .get(format!("{base}/bot777:CRED_B/getMyCommands"))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(get_cmds["result"][0]["command"], "crash");

    for _ in 0..30 {
        let has_both = set_cmds_log.lock().unwrap().iter().any(|entry| {
            let names: Vec<&str> = entry["commands"]
                .as_array()
                .map(|arr| {
                    arr.iter()
                        .filter_map(|c| c.get("command").and_then(Value::as_str))
                        .collect()
                })
                .unwrap_or_default();
            names.contains(&"mp_sites") && names.contains(&"sc_crash")
        });
        if has_both {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        set_cmds_log.lock().unwrap().iter().any(|entry| {
            let names: Vec<&str> = entry["commands"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|c| c["command"].as_str())
                .collect();
            names == vec!["mp_sites", "sc_crash"]
        }),
        "expected merged namespaced menu [mp_sites, sc_crash]"
    );

    // Concurrent long-poll on b-one yields 409 another_application_poll_is_active.
    let c_long = client.clone();
    let base_long = base.clone();
    let long_poll = tokio::spawn(async move {
        c_long
            .get(format!("{base_long}/bot777:CRED_A/getUpdates?timeout=3"))
            .send()
            .await
            .unwrap()
    });
    tokio::time::sleep(Duration::from_millis(150)).await;
    let second_poll = client
        .get(format!("{base}/bot777:CRED_A/getUpdates?timeout=1"))
        .send()
        .await
        .unwrap();
    assert_eq!(second_poll.status(), 409);

    // Topic-restricted binding cannot sendMessage to wrong thread, but CAN editMessageText without thread_id!
    let wrong_topic = client
        .post(format!("{base}/bot777:CRED_B/sendMessage"))
        .json(&json!({ "chat_id": 100, "message_thread_id": 99, "text": "nope" }))
        .send()
        .await
        .unwrap();
    assert_eq!(wrong_topic.status(), 403);

    let right_topic = client
        .post(format!("{base}/bot777:CRED_B/sendMessage"))
        .json(&json!({ "chat_id": 100, "message_thread_id": 88, "text": "ok" }))
        .send()
        .await
        .unwrap();
    assert_eq!(right_topic.status(), 200);

    let edit_topic = client
        .post(format!("{base}/bot777:CRED_B/editMessageText"))
        .json(&json!({ "chat_id": 100, "message_id": 1, "text": "edited" }))
        .send()
        .await
        .unwrap();
    assert_eq!(edit_topic.status(), 200);

    // Chunked Transfer-Encoding is rejected with 413.
    let stream_chunks = futures_util::stream::iter(vec![Ok::<_, std::io::Error>(
        Bytes::from_static(b"{}"),
    )]);
    let chunked_resp = client
        .post(format!("{base}/bot777:CRED_A/getWebhookInfo"))
        .header("Content-Type", "application/json")
        .body(reqwest::Body::wrap_stream(stream_chunks))
        .send()
        .await
        .unwrap();
    assert_eq!(chunked_resp.status(), 413);

    gateway.request_stop();
    let _ = long_poll.await;
    let _ = srv_task.await;
    for w in workers {
        let _ = w.await;
    }
    tg_task.abort();
}
