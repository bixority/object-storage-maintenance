mod archive;
mod storage;

use async_compression::Level;
use chrono::{DateTime, Utc};
use clap::builder::RangedU64ValueParser;
use clap::{Parser, Subcommand, ValueEnum};
use url::Url;

#[derive(Parser)]
#[command(version, about = "Object storage maintenance tool")]
struct Args {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Pack objects into one tar.xz object and delete the originals
    Archive {
        /// Objects to archive, for example `s3://bucket/prefix`
        #[arg(long, value_parser = parse_url)]
        src: Url,

        /// Where to put the archive, for example `s3://bucket/archives`
        #[arg(long, value_parser = parse_url)]
        dst: Url,

        /// Take only objects changed before this time, for example 2025-01-01T00:00:00Z [default: now]
        #[arg(long)]
        cutoff: Option<DateTime<Utc>>,

        /// Size of an upload part in bytes, from 5 MiB to 5 GiB
        #[arg(
            long,
            default_value_t = 32 << 20,
            value_parser = RangedU64ValueParser::<usize>::new().range(5 << 20..=5 << 30)
        )]
        buffer: usize,

        #[arg(long, value_enum, default_value_t = Compression::Fastest)]
        compression: Compression,
    },
}

#[derive(Clone, ValueEnum)]
enum Compression {
    Fastest,
    Best,
}

impl From<Compression> for Level {
    fn from(compression: Compression) -> Self {
        match compression {
            Compression::Fastest => Self::Fastest,
            Compression::Best => Self::Best,
        }
    }
}

/// Refuses URLs that would destroy objects without a warning.
fn parse_url(url: &str) -> Result<Url, String> {
    // The path ends there, so more objects than the user wants would be selected.
    if url.contains(['?', '#']) {
        return Err("write %3F instead of ? and %23 instead of #".to_owned());
    }
    let url: Url = url.parse().map_err(|e: url::ParseError| e.to_string())?;
    if url.scheme() == "memory" {
        return Err("an archive in memory is gone when the program ends".to_owned());
    }
    Ok(url)
}

/// Is ready after Ctrl-C, or after the signal that stops a container.
async fn interrupt() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        if let Ok(mut terminate) = signal(SignalKind::terminate()) {
            tokio::select! {
                _ = terminate.recv() => {}
                _ = tokio::signal::ctrl_c() => {}
            }
            return;
        }
    }
    let _ = tokio::signal::ctrl_c().await;
}

#[tokio::main]
async fn main() {
    let Command::Archive {
        src,
        dst,
        cutoff,
        buffer,
        compression,
    } = Args::parse().command;

    let level = compression.into();
    if let Err(e) = archive::archive(&src, &dst, cutoff, buffer, level, interrupt()).await {
        eprintln!("Error: {e}");
        std::process::exit(1);
    }
}
