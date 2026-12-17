//! `mcode-daemon`: headless single-threaded `epoll` + sans-IO TLS agent server.

mod config;
mod error;
mod fs_safe;
mod ipc;
mod mcp;
mod media;
mod memory;
mod provider;
mod reactor;
mod sandbox;
mod session;
mod tls;
mod tools;
mod wal_io;

use std::os::unix::io::AsRawFd;
use std::path::PathBuf;
use std::process::ExitCode;

use crate::error::{Error, Result};
use crate::reactor::{
    DaemonConfig, DaemonReactor, create_shutdown_pipe, install_term_handlers, resolve_sock_path,
};
use crate::session::{
    DEFAULT_BASE_URL, DEFAULT_EFFORT, DEFAULT_MODEL, DEFAULT_OFFICIAL_BASE_URL,
    DEFAULT_OFFICIAL_MODELS, is_valid_effort, is_valid_model_id, resolve_api_key,
    resolve_official_api_key, state_root,
};
use crate::tls::BaseUrl;

fn parse_args() -> Result<DaemonConfig> {
    let mut sock_override: Option<PathBuf> = None;
    let mut state_override: Option<PathBuf> = None;
    let mut standalone = false;
    let mut yolo = false;
    let mut workdir_override: Option<PathBuf> = None;
    let mut base_url_raw =
        std::env::var("MCODE_BASE_URL").unwrap_or_else(|_| DEFAULT_BASE_URL.into());
    let mut model = std::env::var("MCODE_MODEL").unwrap_or_else(|_| DEFAULT_MODEL.into());
    let mut effort = std::env::var("MCODE_EFFORT").unwrap_or_else(|_| DEFAULT_EFFORT.into());

    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--sock" => {
                sock_override =
                    Some(PathBuf::from(args.next().ok_or_else(|| {
                        Error::Config("--sock requires a path".into())
                    })?));
            }
            "--state-dir" => {
                state_override =
                    Some(PathBuf::from(args.next().ok_or_else(|| {
                        Error::Config("--state-dir requires a path".into())
                    })?));
            }
            "--standalone" => standalone = true,
            "--yolo" => yolo = true,
            "--workdir" => {
                workdir_override =
                    Some(PathBuf::from(args.next().ok_or_else(|| {
                        Error::Config("--workdir requires a path".into())
                    })?));
            }
            "--base-url" => {
                base_url_raw = args
                    .next()
                    .ok_or_else(|| Error::Config("--base-url requires a URL".into()))?;
            }
            "--model" => {
                model = args
                    .next()
                    .ok_or_else(|| Error::Config("--model requires an identifier".into()))?;
            }
            "--effort" => {
                effort = args
                    .next()
                    .ok_or_else(|| Error::Config("--effort requires low|medium|high".into()))?;
            }
            "--version" | "-V" => {
                println!("mcode-daemon {}", env!("CARGO_PKG_VERSION"));
                std::process::exit(0);
            }
            "--help" | "-h" => {
                println!(
                    "mcode-daemon {}\nFlags: --sock PATH --state-dir PATH --standalone --yolo --base-url URL --model ID --effort LEVEL",
                    env!("CARGO_PKG_VERSION")
                );
                std::process::exit(0);
            }
            other => {
                return Err(Error::Config(format!("unknown flag {other:?}")));
            }
        }
    }

    if !is_valid_model_id(&model) {
        return Err(Error::Config(format!("invalid model identifier {model:?}")));
    }
    if !is_valid_effort(&effort) {
        return Err(Error::Config(format!(
            "invalid effort {effort:?} (expected low|medium|high)"
        )));
    }

    let state_dir = if standalone {
        state_override.unwrap_or_else(|| {
            PathBuf::from(format!("/tmp/mcode-test-{}-state", std::process::id()))
        })
    } else {
        state_root(state_override.as_deref())
    };
    let sock_path = resolve_sock_path(sock_override.as_deref(), standalone);
    let base_url = BaseUrl::parse(&base_url_raw)?;
    let api_key = resolve_api_key(&state_dir)?;
    let official_base_url_raw = std::env::var("MCODE_OFFICIAL_BASE_URL")
        .unwrap_or_else(|_| DEFAULT_OFFICIAL_BASE_URL.into());
    let official_base_url = BaseUrl::parse(&official_base_url_raw)?;
    let official_models: Vec<String> = std::env::var("MCODE_OFFICIAL_MODELS")
        .unwrap_or_else(|_| DEFAULT_OFFICIAL_MODELS.into())
        .split(',')
        .map(str::trim)
        .filter(|id| is_valid_model_id(id))
        .map(str::to_string)
        .collect();
    let official_api_key = resolve_official_api_key(&state_dir, api_key.as_deref())?;
    let workdir = if let Some(p) = workdir_override {
        p.canonicalize()
            .map_err(|e| Error::Config(format!("invalid --workdir: {e}")))?
    } else {
        parse_workdir()?
    };

    Ok(DaemonConfig {
        sock_path,
        state_dir,
        standalone,
        yolo,
        base_url,
        default_model: model,
        default_effort: effort,
        api_key,
        official_base_url,
        official_api_key,
        official_models,
        version: env!("CARGO_PKG_VERSION"),
        workdir,
    })
}

fn parse_workdir() -> Result<PathBuf> {
    if let Ok(v) = std::env::var("MCODE_WORKDIR")
        && !v.trim().is_empty()
    {
        let p = PathBuf::from(v.trim());
        return p
            .canonicalize()
            .map_err(|e| Error::Config(format!("invalid MCODE_WORKDIR: {e}")));
    }
    std::env::current_dir().map_err(|e| Error::Config(format!("current dir unavailable: {e}")))
}

fn run_daemon() -> Result<()> {
    // Ignore SIGPIPE so client disconnects return EPIPE instead of killing the daemon.
    // SAFETY: `SIG_IGN` is the standard POSIX disposition with no signal handler pointer.
    unsafe {
        libc::signal(libc::SIGPIPE, libc::SIG_IGN);
    }

    let cfg = parse_args()?;
    let (sig_r, sig_w) = create_shutdown_pipe()?;
    install_term_handlers(sig_w.as_raw_fd())?;
    let mut reactor = DaemonReactor::bind(cfg, sig_r)?;
    reactor.run()?;
    drop(sig_w);
    Ok(())
}

fn main() -> ExitCode {
    match run_daemon() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("mcode-daemon: {e}");
            ExitCode::FAILURE
        }
    }
}
