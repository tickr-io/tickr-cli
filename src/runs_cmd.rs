use std::fmt::Write;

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
fn format_terminal_runs(value: &serde_json::Value) -> Result<String> {
    let items = value
        .get("items")
        .and_then(serde_json::Value::as_array)
        .context("terminal runs response has no items array")?;
    let mut output = String::new();
    for item in items {
        let name = item
            .get("name")
            .and_then(serde_json::Value::as_str)
            .context("terminal run has no name")?;
        let code = item
            .get("workflow_instance_code")
            .and_then(serde_json::Value::as_str)
            .context("terminal run has no workflow_instance_code")?;
        let id = item
            .get("id")
            .and_then(serde_json::Value::as_str)
            .context("terminal run has no id")?;
        let state = item
            .get("state")
            .and_then(serde_json::Value::as_str)
            .context("terminal run has no state")?;
        writeln!(output, "{name}  {code}  {id}  {state}")?;
    }
    if let Some(cursor) = value.get("next_cursor").and_then(serde_json::Value::as_str) {
        writeln!(output, "next cursor: {cursor}")?;
    }
    Ok(output)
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
    print!("{}", format_terminal_runs(&value)?);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::format_terminal_runs;

    #[test]
    fn terminal_run_output_orders_name_code_then_authoritative_uuid() {
        let value = serde_json::json!({
            "items": [{
                "id": "00000000-0000-0000-0000-000000001d0c",
                "workflow_instance_code": "WI-CX8BJJ",
                "name": "daily billing",
                "state": "Completed"
            }],
            "next_cursor": "cursor-2"
        });

        assert_eq!(
            format_terminal_runs(&value).expect("format terminal runs"),
            "daily billing  WI-CX8BJJ  00000000-0000-0000-0000-000000001d0c  Completed\nnext cursor: cursor-2\n"
        );
    }
}
