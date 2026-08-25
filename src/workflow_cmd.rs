use anyhow::{anyhow, bail, Context, Result};
use clap::Subcommand;
use reqwest::{redirect, StatusCode};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

const DEFAULT_API_URL: &str = "http://127.0.0.1:6000";

#[derive(Subcommand)]
pub enum WorkflowCommand {
    /// Mint and durably apply the next Active Workflow version.
    Activate { workflow_id: Uuid },
    /// Mint and durably apply the next Inactive Workflow version.
    Deactivate { workflow_id: Uuid },
}

#[derive(Debug, Deserialize, Serialize)]
struct WorkflowStatusResponse {
    application: WorkflowStatusApplication,
    created: bool,
    effect_id: String,
    status: String,
    workflow_id: String,
    workflow_version: i64,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(tag = "kind")]
enum WorkflowStatusApplication {
    Applied,
    Superseded { current_version: i64 },
}

pub async fn run(command: WorkflowCommand) -> Result<()> {
    let (workflow_id, operation) = match command {
        WorkflowCommand::Activate { workflow_id } => (workflow_id, "activate"),
        WorkflowCommand::Deactivate { workflow_id } => (workflow_id, "deactivate"),
    };
    let response = client()?
        .post(format!(
            "{}/api/workflows/{workflow_id}/{operation}",
            api_url()
        ))
        .send()
        .await
        .with_context(|| format!("request Workflow {operation}"))?;
    let status = response.status();
    let body = response
        .text()
        .await
        .with_context(|| format!("read Workflow {operation} response"))?;
    if status != StatusCode::OK {
        bail!("Workflow {operation} returned {status}: {body}");
    }
    let result: WorkflowStatusResponse = serde_json::from_str(&body)
        .with_context(|| format!("decode Workflow {operation} response"))?;
    println!(
        "{}",
        serde_json::to_string_pretty(&result).expect("Workflow status response serializes")
    );
    Ok(())
}

fn client() -> Result<reqwest::Client> {
    reqwest::Client::builder()
        .redirect(redirect::Policy::none())
        .timeout(std::time::Duration::from_secs(45))
        .build()
        .map_err(|error| anyhow!("build Workflow operator client: {error}"))
}

fn api_url() -> String {
    std::env::var("TICKR_API_URL")
        .unwrap_or_else(|_| DEFAULT_API_URL.to_owned())
        .trim_end_matches('/')
        .to_owned()
}
