use anyhow::{bail, Context, Result};
use clap::{Args, Subcommand};

const DEFAULT_API_URL: &str = "http://127.0.0.1:6000";

#[derive(Debug, Subcommand)]
pub enum RunsCommand {
    /// List terminal Workflow runs from the selected Data-plane archive.
    List(ListRunsArgs),
}

#[derive(Debug, Args)]
pub struct ListRunsArgs {
    /// Restrict results to one Workflow UUID.
    #[arg(long)]
    workflow_id: Option<String>,
    /// Restrict results to Completed, Failed, or Cancelled.
    #[arg(long)]
    state: Option<String>,
    /// Inclusive RFC3339 lower bound on scheduled_at.
    #[arg(long)]
    scheduled_from: Option<String>,
    /// Inclusive RFC3339 upper bound on scheduled_at.
    #[arg(long)]
    scheduled_to: Option<String>,
    /// Opaque cursor returned by the previous page.
    #[arg(long)]
    cursor: Option<String>,
    /// Page size, from 1 through 100.
    #[arg(long, default_value_t = 50)]
    limit: u32,
    /// Local Tickr API base URL.
    #[arg(long, default_value = DEFAULT_API_URL)]
    api_url: String,
}

pub async fn run(command: RunsCommand) -> Result<()> {
    match command {
        RunsCommand::List(args) => list(args).await,
    }
}

async fn list(args: ListRunsArgs) -> Result<()> {
    let mut query = vec![("limit", args.limit.to_string())];
    if let Some(value) = args.workflow_id {
        query.push(("workflow_id", value));
    }
    if let Some(value) = args.state {
        query.push(("state", value));
    }
    if let Some(value) = args.scheduled_from {
        query.push(("scheduled_from", value));
    }
    if let Some(value) = args.scheduled_to {
        query.push(("scheduled_to", value));
    }
    if let Some(value) = args.cursor {
        query.push(("cursor", value));
    }

    let response = reqwest::Client::new()
        .get(format!("{}/api/runs", args.api_url.trim_end_matches('/')))
        .query(&query)
        .send()
        .await
        .context("requesting terminal runs")?;
    let status = response.status();
    let body = response
        .text()
        .await
        .context("reading terminal runs response")?;
    if !status.is_success() {
        bail!("terminal runs request failed ({status}): {body}");
    }
    let value: serde_json::Value =
        serde_json::from_str(&body).context("decoding terminal runs response")?;
    println!("{}", serde_json::to_string_pretty(&value)?);
    Ok(())
}
