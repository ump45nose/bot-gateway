use std::fs::{File, OpenOptions};
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;

use bot_gateway::adapters::patch_shellcrash;
use bot_gateway::config::{healthcheck_url_from_config, load};
use bot_gateway::engine::Gateway;
use bot_gateway::logging;
use bot_gateway::server::{bind_listener, serve_on_listener};
use bot_gateway::store::ensure_state_dir;
use serde_json::Value;
use tokio::signal::unix::{signal, SignalKind};

enum CliAction {
    Run { config_path: PathBuf },
    Healthcheck { url: String },
    PatchShellCrash { root: PathBuf },
    Help,
}

fn parse_cli<I>(args: I) -> Result<CliAction, String>
where
    I: IntoIterator<Item = String>,
{
    let mut iter = args.into_iter();
    let _prog = iter.next();

    let mut config_path: Option<PathBuf> = None;
    let mut healthcheck: Option<Option<String>> = None;
    let mut patch_sc: Option<PathBuf> = None;
    let mut rest_peek: Vec<String> = iter.collect();
    let mut idx = 0;

    while idx < rest_peek.len() {
        let arg = &rest_peek[idx];
        if arg == "-h" || arg == "--help" {
            return Ok(CliAction::Help);
        } else if arg == "--config" {
            idx += 1;
            if idx >= rest_peek.len() {
                return Err("--config requires a path".to_string());
            }
            config_path = Some(PathBuf::from(&rest_peek[idx]));
        } else if let Some(val) = arg.strip_prefix("--config=") {
            if val.is_empty() {
                return Err("--config requires a path".to_string());
            }
            config_path = Some(PathBuf::from(val));
        } else if arg == "--healthcheck" {
            if idx + 1 < rest_peek.len() && !rest_peek[idx + 1].starts_with('-') {
                idx += 1;
                healthcheck = Some(Some(rest_peek[idx].clone()));
            } else {
                healthcheck = Some(None);
            }
        } else if let Some(val) = arg.strip_prefix("--healthcheck=") {
            if val.is_empty() {
                return Err("--healthcheck= requires a URL".to_string());
            }
            healthcheck = Some(Some(val.to_string()));
        } else if arg == "--patch-shellcrash" {
            if idx + 1 < rest_peek.len() && !rest_peek[idx + 1].starts_with('-') {
                idx += 1;
                patch_sc = Some(PathBuf::from(&rest_peek[idx]));
            } else {
                patch_sc = Some(PathBuf::from("/etc/ShellCrash"));
            }
        } else if let Some(val) = arg.strip_prefix("--patch-shellcrash=") {
            patch_sc = Some(PathBuf::from(if val.is_empty() {
                "/etc/ShellCrash"
            } else {
                val
            }));
        } else {
            return Err(format!("unrecognized argument: {arg}"));
        }
        idx += 1;
    }
    rest_peek.clear();

    if let Some(root) = patch_sc {
        return Ok(CliAction::PatchShellCrash { root });
    }

    if let Some(opt_url) = healthcheck {
        let url = match opt_url {
            Some(u) => u,
            None => {
                let candidate_cfg = config_path
                    .as_deref()
                    .unwrap_or_else(|| Path::new("/config/gateway.toml"));
                healthcheck_url_from_config(candidate_cfg)
                    .unwrap_or_else(|| "http://127.0.0.1:18198/health".to_string())
            }
        };
        return Ok(CliAction::Healthcheck { url });
    }

    let Some(config_path) = config_path else {
        return Err("the following required arguments were not provided: --config <PATH>".to_string());
    };
    Ok(CliAction::Run { config_path })
}

pub async fn run_healthcheck(url: &str) -> Result<(), String> {
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(3))
        .timeout(Duration::from_secs(3))
        .build()
        .map_err(|e| format!("healthcheck client error: {e}"))?;
    let resp = client
        .get(url)
        .send()
        .await
        .map_err(|_| "healthcheck request failed".to_string())?;
    if !resp.status().is_success() {
        return Err(format!("healthcheck status {}", resp.status().as_u16()));
    }
    let body: Value = resp
        .json()
        .await
        .map_err(|_| "healthcheck invalid json".to_string())?;
    if body.get("ok").and_then(Value::as_bool) == Some(true) {
        Ok(())
    } else {
        Err("healthcheck not ok".to_string())
    }
}

fn acquire_lock(state_dir: &Path) -> Result<File, String> {
    ensure_state_dir(state_dir)?;
    let lock_path = state_dir.join("gateway.lock");
    let file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&lock_path)
        .map_err(|e| format!("failed to open lock file: {e}"))?;
    let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if rc != 0 {
        return Err("gateway lock is already held by another process".to_string());
    }
    Ok(file)
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> ExitCode {
    #[cfg(target_os = "linux")]
    unsafe {
        libc::mallopt(libc::M_ARENA_MAX, 2);
        libc::mallopt(libc::M_TRIM_THRESHOLD, 64 * 1024);
    }

    let action = match parse_cli(std::env::args()) {
        Ok(a) => a,
        Err(msg) => {
            logging::error(&msg);
            return ExitCode::from(2);
        }
    };

    match action {
        CliAction::Help => {
            eprintln!("Usage: bot-gateway --config <PATH> | --healthcheck [URL] | --patch-shellcrash [ROOT]");
            ExitCode::SUCCESS
        }
        CliAction::PatchShellCrash { root } => match patch_shellcrash(&root) {
            Ok(true) => {
                println!("updated");
                ExitCode::SUCCESS
            }
            Ok(false) => {
                println!("already configured");
                ExitCode::SUCCESS
            }
            Err(err) => {
                logging::error(&err);
                ExitCode::FAILURE
            }
        },
        CliAction::Healthcheck { url } => match run_healthcheck(&url).await {
            Ok(()) => ExitCode::SUCCESS,
            Err(err) => {
                logging::error(&err);
                ExitCode::FAILURE
            }
        },
        CliAction::Run { config_path } => {
            let cfg = match load(&config_path) {
                Ok(c) => c,
                Err(err) => {
                    logging::error(&format!("config error: {err}"));
                    return ExitCode::FAILURE;
                }
            };
            let Some(state_dir) = cfg.state_dir.clone() else {
                logging::error("config error: state_dir is required");
                return ExitCode::FAILURE;
            };
            let _lock_guard = match acquire_lock(&state_dir) {
                Ok(f) => f,
                Err(err) => {
                    logging::error(&err);
                    return ExitCode::FAILURE;
                }
            };

            let gateway = match Gateway::new(cfg) {
                Ok(g) => g,
                Err(err) => {
                    logging::error(&err);
                    return ExitCode::FAILURE;
                }
            };

            let (listener, local_addr) =
                match bind_listener(&gateway.cfg.host, gateway.cfg.port).await {
                    Ok(pair) => pair,
                    Err(err) => {
                        logging::error(&err);
                        return ExitCode::FAILURE;
                    }
                };

            logging::info(&format!(
                "listening={} bots={} bindings={}",
                local_addr,
                gateway.cfg.bots.len(),
                gateway.cfg.bindings.len()
            ));

            let workers = gateway.start_workers();

            let gw_sig = std::sync::Arc::clone(&gateway);
            tokio::spawn(async move {
                let mut sigterm = signal(SignalKind::terminate()).ok();
                let mut sigint = signal(SignalKind::interrupt()).ok();
                tokio::select! {
                    _ = async {
                        if let Some(ref mut s) = sigterm { s.recv().await; } else { std::future::pending::<()>().await; }
                    } => {}
                    _ = async {
                        if let Some(ref mut s) = sigint { s.recv().await; } else { std::future::pending::<()>().await; }
                    } => {}
                }
                gw_sig.request_stop();
            });

            let serve_res = serve_on_listener(listener, std::sync::Arc::clone(&gateway)).await;
            gateway.request_stop();

            let _ = tokio::time::timeout(Duration::from_secs(35), async {
                for handle in workers {
                    let _ = handle.await;
                }
            })
            .await;

            if let Err(err) = serve_res {
                logging::error(&err);
                ExitCode::FAILURE
            } else {
                ExitCode::SUCCESS
            }
        }
    }
}
