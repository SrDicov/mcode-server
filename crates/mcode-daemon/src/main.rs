//! `mcode-daemon`: headless single-threaded `epoll` + sans-IO TLS agent server.

mod config;
mod discover;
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
    DEFAULT_EFFORT, DEFAULT_MODEL, is_valid_effort, is_valid_model_id, state_root,
};

fn parse_args() -> Result<DaemonConfig> {
    let mut sock_override: Option<PathBuf> = None;
    let mut state_override: Option<PathBuf> = None;
    let mut standalone = false;
    let mut yolo = false;
    let mut workdir_override: Option<PathBuf> = None;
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
                    "mcode-daemon {}\nFlags: --sock PATH --state-dir PATH --standalone --yolo --workdir PATH --effort LEVEL\nProviders and models are configured in {}/mcode/config.json.",
                    env!("CARGO_PKG_VERSION"),
                    std::env::var("XDG_CONFIG_HOME").unwrap_or_else(|_| "~/.config".into()),
                );
                std::process::exit(0);
            }
            other => {
                return Err(Error::Config(format!("unknown flag {other:?}")));
            }
        }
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
    let workdir = if let Some(p) = workdir_override {
        p.canonicalize()
            .map_err(|e| Error::Config(format!("invalid --workdir: {e}")))?
    } else {
        parse_workdir()?
    };
    let runtime = config::load_config(&workdir)?;

    // Default model/effort come from the configured providers: the default
    // provider's first model, else the first provider, else an empty catalog.
    let default_model = runtime
        .default_provider
        .as_deref()
        .and_then(|id| runtime.provider_by_id(id))
        .and_then(|p| p.models.first())
        .or_else(|| runtime.providers.first().and_then(|p| p.models.first()))
        .map(|m| m.id.clone())
        .unwrap_or_else(|| DEFAULT_MODEL.to_string());
    if !is_valid_model_id(&default_model) {
        return Err(Error::Config(format!(
            "invalid model identifier {default_model:?}"
        )));
    }

    Ok(DaemonConfig {
        sock_path,
        state_dir,
        standalone,
        yolo,
        default_model,
        default_effort: effort,
        providers: runtime.providers,
        default_provider: runtime.default_provider,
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
