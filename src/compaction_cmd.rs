use anyhow::{anyhow, bail, Context, Result};
use clap::Subcommand;
use reqwest::{redirect, StatusCode};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

const DEFAULT_API_URL: &str = "http://127.0.0.1:6000";

#[derive(Subcommand)]
pub enum CompactionCommand {
    /// Inspect and redrive durably quarantined Compaction deliveries.
    Quarantine {
        #[command(subcommand)]
        command: CompactionQuarantineCommand,
    },
}

#[derive(Subcommand)]
pub enum CompactionQuarantineCommand {
    /// List tenant-scoped quarantine records using an opaque cursor.
    List {
        /// Filter by quarantined, redrive-pending, redriving, recovered, or redrive-failed.
        #[arg(long)]
        state: Option<String>,
        /// Opaque cursor returned by the previous page.
        #[arg(long)]
        cursor: Option<String>,
        /// Page size, from 1 through 100.
        #[arg(long, default_value_t = 50)]
        limit: u32,
    },
    /// Idempotently request redrive of one exact quarantined payload.
    Redrive {
        id: Uuid,
        /// Stable caller-selected key. Repeating the same key returns the same redrive.
        #[arg(long)]
        idempotency_key: String,
    },
}

#[derive(Deserialize, Serialize)]
struct QuarantineRecord {
    id: String,
    tenant_id: String,
    workflow_instance_id: Option<String>,
    payload_digest: String,
    source: String,
    source_reference: String,
    state: String,
    failure_class: String,
    error_fingerprint: String,
    latest_error: String,
    attempts: u64,
    first_seen_at: String,
    last_seen_at: String,
    redrive_id: Option<String>,
    redrive_requested_at: Option<String>,
    redrive_started_at: Option<String>,
    redrive_completed_at: Option<String>,
    redrive_error: Option<String>,
}

#[derive(Deserialize, Serialize)]
struct QuarantinePage {
    items: Vec<QuarantineRecord>,
    next_cursor: Option<String>,
}

#[derive(Deserialize, Serialize)]
struct RedriveResponse {
    id: String,
    redrive_id: String,
    state: String,
}

pub async fn run(command: CompactionCommand) -> Result<()> {
    match command {
        CompactionCommand::Quarantine { command } => match command {
            CompactionQuarantineCommand::List {
                state,
                cursor,
                limit,
            } => list(state, cursor, limit).await,
            CompactionQuarantineCommand::Redrive {
                id,
                idempotency_key,
            } => redrive(id, idempotency_key).await,
        },
    }
}

async fn list(state: Option<String>, cursor: Option<String>, limit: u32) -> Result<()> {
    if !(1..=100).contains(&limit) {
        bail!("--limit must be between 1 and 100");
    }
    if let Some(state) = state.as_deref() {
        if !matches!(
            state,
            "quarantined" | "redrive-pending" | "redriving" | "recovered" | "redrive-failed"
        ) {
            bail!(
                "--state must be quarantined, redrive-pending, redriving, recovered, or redrive-failed"
            );
        }
    }
    if let Some(cursor) = cursor.as_deref() {
        Uuid::parse_str(cursor).context("--cursor is not a valid opaque cursor")?;
    }
    let client = client()?;
    let mut request = client
        .get(format!("{}/api/compaction/quarantine", api_url()))
        .query(&[("limit", limit.to_string())]);
    if let Some(state) = state {
        request = request.query(&[("state", state)]);
    }
    if let Some(cursor) = cursor {
        request = request.query(&[("cursor", cursor)]);
    }
    let response = request
        .send()
        .await
        .context("query Compaction quarantine")?;
    let status = response.status();
    let body = response.text().await.context("read quarantine response")?;
    if status != StatusCode::OK {
        bail!("Compaction quarantine list returned {status}: {body}");
    }
    let page: QuarantinePage =
        serde_json::from_str(&body).context("decode Compaction quarantine page")?;
    println!(
        "{}",
        serde_json::to_string_pretty(&page).expect("quarantine page serializes")
    );
    Ok(())
}

async fn redrive(id: Uuid, idempotency_key: String) -> Result<()> {
    let idempotency_key = idempotency_key.trim();
    if idempotency_key.is_empty() || idempotency_key.len() > 200 {
        bail!("--idempotency-key must contain 1..=200 bytes");
    }
    let response = client()?
        .post(format!(
            "{}/api/compaction/quarantine/{id}/redrive",
            api_url()
        ))
        .header("Idempotency-Key", idempotency_key)
        .send()
        .await
        .context("request Compaction quarantine redrive")?;
    let status = response.status();
    let body = response.text().await.context("read redrive response")?;
    if status != StatusCode::OK && status != StatusCode::ACCEPTED {
        bail!("Compaction quarantine redrive returned {status}: {body}");
    }
    let redrive: RedriveResponse =
        serde_json::from_str(&body).context("decode Compaction redrive response")?;
    println!(
        "{}",
        serde_json::to_string_pretty(&redrive).expect("redrive response serializes")
    );
    Ok(())
}

fn client() -> Result<reqwest::Client> {
    reqwest::Client::builder()
        .redirect(redirect::Policy::none())
        .timeout(std::time::Duration::from_secs(10))
        .build()
        .map_err(|error| anyhow!("build Compaction operator client: {error}"))
}

fn api_url() -> String {
    std::env::var("TICKR_API_URL")
        .unwrap_or_else(|_| DEFAULT_API_URL.to_owned())
        .trim_end_matches('/')
        .to_owned()
}
