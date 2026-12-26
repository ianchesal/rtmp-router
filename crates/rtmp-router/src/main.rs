#![forbid(unsafe_code)]

use std::io::{BufRead, BufReader, IsTerminal, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use anyhow::{Context, bail};
use clap::{Parser, Subcommand};
use rtmp_router::app::{self, StartOptions};
use rtmp_router::config::Config;
use tokio::signal::unix::{SignalKind, signal};
use tracing_subscriber::EnvFilter;

const HEALTHCHECK_TIMEOUT: Duration = Duration::from_secs(5);

/// Copies one RTMP stream to several destinations.
#[derive(Parser)]
#[command(version, args_conflicts_with_subcommands = true)]
struct Cli {
    #[arg(
        long,
        value_name = "PATH",
        default_value = "/etc/rtmp-router/config.toml"
    )]
    config: PathBuf,
    /// Write the raw bytes of each ingest connection to files in DIR.
    #[arg(long, value_name = "DIR", hide = true)]
    capture_ingest: Option<PathBuf>,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand)]
enum Command {
    /// Exit with 0 if a running router answers, 1 otherwise.
    Healthcheck {
        #[arg(long, default_value = "http://127.0.0.1:8080/api/status")]
        url: String,
    },
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    let result = match cli.command {
        Some(Command::Healthcheck { url }) => healthcheck(&url),
        None => {
            init_logging();
            run(cli.config, cli.capture_ingest)
        }
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("error: {error:#}");
            ExitCode::FAILURE
        }
    }
}

#[tokio::main]
async fn run(config_path: PathBuf, capture_dir: Option<PathBuf>) -> anyhow::Result<()> {
    let config = Config::load(&config_path)?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    let opts = StartOptions {
        config_path: Some(config_path),
        capture_dir,
    };
    let router = app::start(config, opts).await?;
    tokio::select! {
        _ = interrupt.recv() => {}
        _ = terminate.recv() => {}
    }
    tracing::info!("shutting down");
    router.shutdown().await;
    Ok(())
}

/// JSON for log collectors, readable text for a terminal.
fn init_logging() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let logs = tracing_subscriber::fmt().with_env_filter(filter);
    if std::io::stdout().is_terminal() {
        logs.pretty().init();
    } else {
        logs.json().init();
    }
}

fn healthcheck(url: &str) -> anyhow::Result<()> {
    let (authority, path) = split_url(url)?;
    let addr = if authority
        .rsplit(']')
        .next()
        .is_some_and(|s| s.contains(':'))
    {
        authority.to_owned()
    } else {
        format!("{authority}:80")
    };
    let mut stream = connect(&addr)?;
    stream.set_read_timeout(Some(HEALTHCHECK_TIMEOUT))?;
    stream.set_write_timeout(Some(HEALTHCHECK_TIMEOUT))?;
    let request = format!("GET {path} HTTP/1.1\r\nHost: {authority}\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes())?;

    let mut status_line = String::new();
    BufReader::new(stream.take(1024))
        .read_line(&mut status_line)
        .context("no HTTP response")?;
    let mut words = status_line.split_ascii_whitespace();
    let is_http = words.next().is_some_and(|word| word.starts_with("HTTP/1."));
    if !is_http || words.next() != Some("200") {
        bail!("unhealthy response: {:?}", status_line.trim_end());
    }
    Ok(())
}

/// The authority and path of a plain `http://` URL.
fn split_url(url: &str) -> anyhow::Result<(&str, &str)> {
    let rest = url
        .strip_prefix("http://")
        .context("the URL must start with http://")?;
    let (authority, path) = match rest.find('/') {
        Some(slash) => rest.split_at(slash),
        None => (rest, "/"),
    };
    if authority.is_empty() {
        bail!("the URL has no host");
    }
    Ok((authority, path))
}

fn connect(addr: &str) -> anyhow::Result<TcpStream> {
    let mut last_error = None;
    for addr in addr.to_socket_addrs().context("cannot resolve the host")? {
        match TcpStream::connect_timeout(&addr, HEALTHCHECK_TIMEOUT) {
            Ok(stream) => return Ok(stream),
            Err(error) => last_error = Some(error),
        }
    }
    match last_error {
        Some(error) => Err(error).context("cannot connect"),
        None => bail!("the host has no address"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_url_accepts_plain_http_only() {
        assert_eq!(split_url("http://h:1/a/b").unwrap(), ("h:1", "/a/b"));
        assert_eq!(split_url("http://[::1]:8080").unwrap(), ("[::1]:8080", "/"));
        assert!(split_url("https://h/").is_err());
        assert!(split_url("http:///a").is_err());
    }

    #[test]
    fn cli_parses_both_forms() {
        let cli = Cli::parse_from(["rtmp-router", "--config", "x", "--capture-ingest", "d"]);
        assert_eq!(cli.config, PathBuf::from("x"));
        assert_eq!(cli.capture_ingest, Some(PathBuf::from("d")));
        let cli = Cli::parse_from(["rtmp-router"]);
        assert_eq!(cli.config, PathBuf::from("/etc/rtmp-router/config.toml"));
        let cli = Cli::parse_from(["rtmp-router", "healthcheck"]);
        assert!(matches!(cli.command, Some(Command::Healthcheck { .. })));
    }
}
