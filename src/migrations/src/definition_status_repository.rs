use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::{PgPool, Postgres, Sqlite, SqlitePool, Transaction};
use tickr_proto::workflow as wf;
use uuid::Uuid;

use crate::backend::{repository_sqlx_error, RepositoryError, RepositoryErrorKind};
use crate::definition_repository::{
    workflow_definition_effect_id, DefinitionAdmissionPolicy, DefinitionApplicationResult,
    DefinitionStatusTarget, DefinitionStatusVersion, RelayRecipientFence,
};
use crate::encoding::{decode_json, decode_timestamp, encode_json, encode_timestamp, encode_uuid};

#[derive(Debug, thiserror::Error)]
#[error("workflow status operation rejected: {0}")]
struct StatusOperationError(String);

fn rejected(message: impl Into<String>) -> RepositoryError {
    RepositoryError::new(
        RepositoryErrorKind::ConstraintConflict,
        StatusOperationError(message.into()),
    )
}

fn corrupt(message: impl Into<String>) -> RepositoryError {
    RepositoryError::new(
        RepositoryErrorKind::CorruptStoredValue,
        StatusOperationError(message.into()),
    )
}

fn decode_definition(value: Value) -> Result<wf::WorkflowDefinition, RepositoryError> {
    tickr_proto::codec::definition::definition_proto_from_json(value)
        .map_err(|error| corrupt(error.to_string()))
}

fn encode_definition(definition: &wf::WorkflowDefinition) -> Result<Value, RepositoryError> {
    tickr_proto::codec::definition::definition_proto_to_json(definition)
        .map_err(|error| corrupt(error.to_string()))
}

fn decode_application(value: Value) -> Result<DefinitionApplicationResult, RepositoryError> {
    match value.get("kind").and_then(Value::as_str) {
        Some("applied") => Ok(DefinitionApplicationResult::Applied),
        Some("superseded") => value
            .get("current_version")
            .and_then(Value::as_i64)
            .map(|current_version| DefinitionApplicationResult::Superseded { current_version })
            .ok_or_else(|| corrupt("Superseded application result has no current_version")),
        Some("tenant_expired") => Ok(DefinitionApplicationResult::TenantExpired),
        _ => Err(corrupt("invalid workflow application result")),
    }
}

fn encode_application(result: DefinitionApplicationResult) -> Result<Value, RepositoryError> {
    match result {
        DefinitionApplicationResult::Pending => {
            Err(rejected("pending cannot settle a workflow definition"))
        }
        DefinitionApplicationResult::Applied => Ok(serde_json::json!({ "kind": "applied" })),
        DefinitionApplicationResult::Superseded { current_version } => Ok(serde_json::json!({
            "kind": "superseded",
            "current_version": current_version,
        })),
        DefinitionApplicationResult::TenantExpired => {
            Ok(serde_json::json!({ "kind": "tenant_expired" }))
        }
    }
}

fn target_matches(definition: &wf::WorkflowDefinition, target: DefinitionStatusTarget) -> bool {
    definition.status == target.proto_value()
}

pub(crate) async fn enforce_active_definition_limit_postgres(
    tx: &mut Transaction<'_, Postgres>,
    definition: &wf::WorkflowDefinition,
    excluded_workflow_id: Uuid,
    policy: DefinitionAdmissionPolicy,
) -> Result<(), RepositoryError> {
    let Some(limit) = policy.active_definition_limit() else {
        return Ok(());
    };
    if definition.status != wf::WorkflowStatus::Active as i32 {
        return Ok(());
    }

    let latest_definitions: Vec<Value> = sqlx::query_scalar(
        "SELECT definition FROM (\
            SELECT DISTINCT ON (id) id, definition FROM workflows \
            WHERE id <> $1 ORDER BY id, version DESC\
         ) latest",
    )
    .bind(excluded_workflow_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(repository_sqlx_error)?;
    let active = latest_definitions
        .into_iter()
        .map(decode_definition)
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .filter(|candidate| {
            candidate.tenant_id == definition.tenant_id
                && candidate.status == wf::WorkflowStatus::Active as i32
        })
        .count() as i64;
    if active >= limit {
        return Err(rejected(format!(
            "active Workflow definition limit {limit} reached"
        )));
    }
    Ok(())
}

pub(crate) async fn enforce_active_definition_limit_sqlite(
    tx: &mut Transaction<'_, Sqlite>,
    definition: &wf::WorkflowDefinition,
    excluded_workflow_id: Uuid,
    policy: DefinitionAdmissionPolicy,
) -> Result<(), RepositoryError> {
    let Some(limit) = policy.active_definition_limit() else {
        return Ok(());
    };
    if definition.status != wf::WorkflowStatus::Active as i32 {
        return Ok(());
    }

    let latest_definitions: Vec<String> = sqlx::query_scalar(
        "SELECT definition FROM workflows current \
         WHERE id <> ?1 \
           AND version = (SELECT MAX(version) FROM workflows WHERE id = current.id)",
    )
    .bind(encode_uuid(excluded_workflow_id))
    .fetch_all(&mut **tx)
    .await
    .map_err(repository_sqlx_error)?;
    let mut active = 0_i64;
    for value in latest_definitions {
        let candidate =
            decode_definition(decode_json(&value).map_err(|error| corrupt(error.to_string()))?)?;
        active += i64::from(
            candidate.tenant_id == definition.tenant_id
                && candidate.status == wf::WorkflowStatus::Active as i32,
        );
    }
    if active >= limit {
        return Err(rejected(format!(
            "active Workflow definition limit {limit} reached"
        )));
    }
    Ok(())
}

fn version_outcome(
    workflow_id: Uuid,
    workflow_version: i64,
    effect_id: Option<String>,
    target: DefinitionStatusTarget,
    application: Option<Value>,
    created: bool,
) -> Result<DefinitionStatusVersion, RepositoryError> {
    Ok(DefinitionStatusVersion {
        workflow_id,
        workflow_version,
        effect_id: effect_id
            .unwrap_or_else(|| workflow_definition_effect_id(workflow_id, workflow_version)),
        target,
        application: application
            .map(decode_application)
            .transpose()?
            .unwrap_or(DefinitionApplicationResult::Pending),
        created,
    })
}

pub(crate) async fn create_status_version_postgres(
    pool: &PgPool,
    workflow_id: Uuid,
    target: DefinitionStatusTarget,
    policy: DefinitionAdmissionPolicy,
) -> Result<Option<DefinitionStatusVersion>, RepositoryError> {
    let mut tx = pool.begin().await.map_err(repository_sqlx_error)?;
    sqlx::query("LOCK TABLE workflows IN SHARE ROW EXCLUSIVE MODE")
        .execute(&mut *tx)
        .await
        .map_err(repository_sqlx_error)?;

    let latest: Option<(
        Value,
        String,
        String,
        String,
        String,
        String,
        String,
        i64,
        String,
        Option<String>,
        Option<Value>,
    )> = sqlx::query_as(
        "SELECT definition, name, nickel_source, namespace, slug, content_hash, cosmetic_hash, \
                version, status, application_effect_id, application_result \
         FROM workflows WHERE id = $1 ORDER BY version DESC LIMIT 1",
    )
    .bind(workflow_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(repository_sqlx_error)?;
    let Some((
        definition_json,
        name,
        nickel_source,
        namespace,
        slug,
        content_hash,
        cosmetic_hash,
        version,
        build_status,
        application_effect_id,
        application_result,
    )) = latest
    else {
        tx.commit().await.map_err(repository_sqlx_error)?;
        return Ok(None);
    };
    let mut definition = decode_definition(definition_json)?;
    if target_matches(&definition, target) {
        tx.commit().await.map_err(repository_sqlx_error)?;
        return version_outcome(
            workflow_id,
            version,
            application_effect_id,
            target,
            application_result,
            false,
        )
        .map(Some);
    }
    if !matches!(build_status.as_str(), "Ready" | "Submitted") {
        return Err(rejected(format!(
            "latest workflow version {version} is not build-ready"
        )));
    }

    let mut candidate = definition.clone();
    candidate.status = target.proto_value();
    enforce_active_definition_limit_postgres(&mut tx, &candidate, workflow_id, policy).await?;

    let next_version = version
        .checked_add(1)
        .ok_or_else(|| rejected("workflow version overflow"))?;
    definition.version = next_version;
    definition.status = target.proto_value();
    let next_definition = encode_definition(&definition)?;
    let effect_id = workflow_definition_effect_id(workflow_id, next_version);

    sqlx::query(
        "INSERT INTO workflows \
            (id, name, definition, version, status, nickel_source, namespace, slug, content_hash, cosmetic_hash) \
         VALUES ($1, $2, $3, $4, 'Ready', $5, $6, $7, $8, $9)",
    )
    .bind(workflow_id)
    .bind(name)
    .bind(next_definition)
    .bind(next_version)
    .bind(nickel_source)
    .bind(namespace)
    .bind(slug)
    .bind(content_hash)
    .bind(cosmetic_hash)
    .execute(&mut *tx)
    .await
    .map_err(repository_sqlx_error)?;

    sqlx::query(
        "INSERT INTO workflow_task_builds \
            (workflow_id, workflow_version, task_id, status, error, pending_since, built_at) \
         SELECT workflow_id, $3, task_id, status, error, pending_since, built_at \
         FROM workflow_task_builds \
         WHERE workflow_id = $1 AND workflow_version = $2 AND status = 'success'",
    )
    .bind(workflow_id)
    .bind(version)
    .bind(next_version)
    .execute(&mut *tx)
    .await
    .map_err(repository_sqlx_error)?;

    tx.commit().await.map_err(repository_sqlx_error)?;
    Ok(Some(DefinitionStatusVersion {
        workflow_id,
        workflow_version: next_version,
        effect_id,
        target,
        application: DefinitionApplicationResult::Pending,
        created: true,
    }))
}

pub(crate) async fn create_status_version_sqlite(
    pool: &SqlitePool,
    workflow_id: Uuid,
    target: DefinitionStatusTarget,
    policy: DefinitionAdmissionPolicy,
) -> Result<Option<DefinitionStatusVersion>, RepositoryError> {
    let mut tx = pool.begin().await.map_err(repository_sqlx_error)?;
    let encoded_id = encode_uuid(workflow_id);
    let latest: Option<(
        String,
        String,
        String,
        String,
        String,
        String,
        String,
        i64,
        String,
        Option<String>,
        Option<String>,
    )> = sqlx::query_as(
        "SELECT definition, name, nickel_source, namespace, slug, content_hash, cosmetic_hash, \
                version, status, application_effect_id, application_result \
         FROM workflows WHERE id = ?1 ORDER BY version DESC LIMIT 1",
    )
    .bind(&encoded_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(repository_sqlx_error)?;
    let Some((
        definition_json,
        name,
        nickel_source,
        namespace,
        slug,
        content_hash,
        cosmetic_hash,
        version,
        build_status,
        application_effect_id,
        application_result,
    )) = latest
    else {
        tx.commit().await.map_err(repository_sqlx_error)?;
        return Ok(None);
    };
    let mut definition =
        decode_definition(decode_json(&definition_json).map_err(|e| corrupt(e.to_string()))?)?;
    if target_matches(&definition, target) {
        tx.commit().await.map_err(repository_sqlx_error)?;
        return version_outcome(
            workflow_id,
            version,
            application_effect_id,
            target,
            application_result
                .map(|value| decode_json(&value).map_err(|e| corrupt(e.to_string())))
                .transpose()?,
            false,
        )
        .map(Some);
    }
    if !matches!(build_status.as_str(), "Ready" | "Submitted") {
        return Err(rejected(format!(
            "latest workflow version {version} is not build-ready"
        )));
    }

    let mut candidate = definition.clone();
    candidate.status = target.proto_value();
    enforce_active_definition_limit_sqlite(&mut tx, &candidate, workflow_id, policy).await?;

    let next_version = version
        .checked_add(1)
        .ok_or_else(|| rejected("workflow version overflow"))?;
    definition.version = next_version;
    definition.status = target.proto_value();
    let next_definition = encode_json(&encode_definition(&definition)?);
    let effect_id = workflow_definition_effect_id(workflow_id, next_version);

    sqlx::query(
        "INSERT INTO workflows \
            (id, name, definition, version, status, nickel_source, namespace, slug, content_hash, cosmetic_hash) \
         VALUES (?1, ?2, ?3, ?4, 'Ready', ?5, ?6, ?7, ?8, ?9)",
    )
    .bind(&encoded_id)
    .bind(name)
    .bind(next_definition)
    .bind(next_version)
    .bind(nickel_source)
    .bind(namespace)
    .bind(slug)
    .bind(content_hash)
    .bind(cosmetic_hash)
    .execute(&mut *tx)
    .await
    .map_err(repository_sqlx_error)?;

    sqlx::query(
        "INSERT INTO workflow_task_builds \
            (workflow_id, workflow_version, task_id, status, error, pending_since, built_at) \
         SELECT workflow_id, ?3, task_id, status, error, pending_since, built_at \
         FROM workflow_task_builds \
         WHERE workflow_id = ?1 AND workflow_version = ?2 AND status = 'success'",
    )
    .bind(&encoded_id)
    .bind(version)
    .bind(next_version)
    .execute(&mut *tx)
    .await
    .map_err(repository_sqlx_error)?;

    tx.commit().await.map_err(repository_sqlx_error)?;
    Ok(Some(DefinitionStatusVersion {
        workflow_id,
        workflow_version: next_version,
        effect_id,
        target,
        application: DefinitionApplicationResult::Pending,
        created: true,
    }))
}

pub(crate) async fn application_result_postgres(
    pool: &PgPool,
    workflow_id: Uuid,
    workflow_version: i64,
) -> Result<Option<DefinitionApplicationResult>, RepositoryError> {
    let row: Option<(String, Option<Value>)> = sqlx::query_as(
        "SELECT status, application_result FROM workflows WHERE id = $1 AND version = $2",
    )
    .bind(workflow_id)
    .bind(workflow_version)
    .fetch_optional(pool)
    .await
    .map_err(repository_sqlx_error)?;
    row.map(|(status, result)| {
        if status == "Submitted" {
            result
                .map(decode_application)
                .unwrap_or(Ok(DefinitionApplicationResult::Applied))
        } else {
            Ok(DefinitionApplicationResult::Pending)
        }
    })
    .transpose()
}

pub(crate) async fn application_result_sqlite(
    pool: &SqlitePool,
    workflow_id: Uuid,
    workflow_version: i64,
) -> Result<Option<DefinitionApplicationResult>, RepositoryError> {
    let row: Option<(String, Option<String>)> = sqlx::query_as(
        "SELECT status, application_result FROM workflows WHERE id = ?1 AND version = ?2",
    )
    .bind(encode_uuid(workflow_id))
    .bind(workflow_version)
    .fetch_optional(pool)
    .await
    .map_err(repository_sqlx_error)?;
    row.map(|(status, result)| {
        if status == "Submitted" {
            result
                .map(|value| {
                    decode_json(&value)
                        .map_err(|e| corrupt(e.to_string()))
                        .and_then(decode_application)
                })
                .unwrap_or(Ok(DefinitionApplicationResult::Applied))
        } else {
            Ok(DefinitionApplicationResult::Pending)
        }
    })
    .transpose()
}

pub(crate) async fn settle_application_postgres(
    pool: &PgPool,
    effect_id: &str,
    workflow_id: Uuid,
    workflow_version: i64,
    result: DefinitionApplicationResult,
) -> Result<DefinitionApplicationResult, RepositoryError> {
    let expected = workflow_definition_effect_id(workflow_id, workflow_version);
    if effect_id != expected {
        return Err(rejected(
            "workflow application effect identity is inconsistent",
        ));
    }
    let encoded_result = encode_application(result.clone())?;
    let mut tx = pool.begin().await.map_err(repository_sqlx_error)?;
    let row: Option<(String, Option<String>, Option<Value>)> = sqlx::query_as(
        "SELECT status, application_effect_id, application_result FROM workflows \
         WHERE id = $1 AND version = $2 FOR UPDATE",
    )
    .bind(workflow_id)
    .bind(workflow_version)
    .fetch_optional(&mut *tx)
    .await
    .map_err(repository_sqlx_error)?;
    let Some((status, stored_effect, stored_result)) = row else {
        return Err(rejected("workflow application source is absent"));
    };
    if let Some(stored_result) = stored_result {
        if stored_effect.as_deref() != Some(effect_id) {
            return Err(rejected(
                "workflow application effect identity conflicts with stored result",
            ));
        }
        let stored = decode_application(stored_result)?;
        tx.commit().await.map_err(repository_sqlx_error)?;
        return Ok(stored);
    }
    if status != "Ready" {
        return Err(rejected(format!(
            "workflow application source is not pending: {status}"
        )));
    }
    sqlx::query(
        "UPDATE workflows SET status = 'Submitted', application_effect_id = $3, \
                application_result = $4, updated_at = now(), submission_lease_owner = NULL, \
                submission_lease_token = NULL, submission_lease_expires_at = NULL \
         WHERE id = $1 AND version = $2",
    )
    .bind(workflow_id)
    .bind(workflow_version)
    .bind(effect_id)
    .bind(encoded_result)
    .execute(&mut *tx)
    .await
    .map_err(repository_sqlx_error)?;
    tx.commit().await.map_err(repository_sqlx_error)?;
    Ok(result)
}

pub(crate) async fn settle_application_sqlite(
    pool: &SqlitePool,
    effect_id: &str,
    workflow_id: Uuid,
    workflow_version: i64,
    result: DefinitionApplicationResult,
) -> Result<DefinitionApplicationResult, RepositoryError> {
    let expected = workflow_definition_effect_id(workflow_id, workflow_version);
    if effect_id != expected {
        return Err(rejected(
            "workflow application effect identity is inconsistent",
        ));
    }
    let encoded_result = encode_json(&encode_application(result.clone())?);
    let mut tx = pool.begin().await.map_err(repository_sqlx_error)?;
    let row: Option<(String, Option<String>, Option<String>)> = sqlx::query_as(
        "SELECT status, application_effect_id, application_result FROM workflows \
         WHERE id = ?1 AND version = ?2",
    )
    .bind(encode_uuid(workflow_id))
    .bind(workflow_version)
    .fetch_optional(&mut *tx)
    .await
    .map_err(repository_sqlx_error)?;
    let Some((status, stored_effect, stored_result)) = row else {
        return Err(rejected("workflow application source is absent"));
    };
    if let Some(stored_result) = stored_result {
        if stored_effect.as_deref() != Some(effect_id) {
            return Err(rejected(
                "workflow application effect identity conflicts with stored result",
            ));
        }
        let stored =
            decode_application(decode_json(&stored_result).map_err(|e| corrupt(e.to_string()))?)?;
        tx.commit().await.map_err(repository_sqlx_error)?;
        return Ok(stored);
    }
    if status != "Ready" {
        return Err(rejected(format!(
            "workflow application source is not pending: {status}"
        )));
    }
    sqlx::query(
        "UPDATE workflows SET status = 'Submitted', application_effect_id = ?3, \
                application_result = ?4, updated_at = ?5, submission_lease_owner = NULL, \
                submission_lease_token = NULL, submission_lease_expires_at = NULL \
         WHERE id = ?1 AND version = ?2",
    )
    .bind(encode_uuid(workflow_id))
    .bind(workflow_version)
    .bind(effect_id)
    .bind(encoded_result)
    .bind(encode_timestamp(Utc::now()))
    .execute(&mut *tx)
    .await
    .map_err(repository_sqlx_error)?;
    tx.commit().await.map_err(repository_sqlx_error)?;
    Ok(result)
}

pub(crate) async fn install_fence_postgres(
    pool: &PgPool,
    tenant_id: Uuid,
    tenant_slug: &str,
    formation_profile: &str,
    expiry_operation_id: Uuid,
    drain_deadline: DateTime<Utc>,
) -> Result<RelayRecipientFence, RepositoryError> {
    let generation: i64 = sqlx::query_scalar(
        "INSERT INTO relay_recipient_fences \
            (tenant_id, tenant_slug, formation_profile, expiry_operation_id, drain_deadline, generation) \
         VALUES ($1, $2, $3, $4, $5, 1) \
         ON CONFLICT (tenant_id) DO UPDATE SET \
            tenant_slug = EXCLUDED.tenant_slug, formation_profile = EXCLUDED.formation_profile, \
            expiry_operation_id = EXCLUDED.expiry_operation_id, drain_deadline = EXCLUDED.drain_deadline, \
            generation = relay_recipient_fences.generation + 1, installed_at = now() \
         RETURNING generation",
    )
    .bind(tenant_id)
    .bind(tenant_slug)
    .bind(formation_profile)
    .bind(expiry_operation_id)
    .bind(drain_deadline)
    .fetch_one(pool)
    .await
    .map_err(repository_sqlx_error)?;
    Ok(RelayRecipientFence {
        tenant_id,
        tenant_slug: tenant_slug.to_owned(),
        formation_profile: formation_profile.to_owned(),
        expiry_operation_id,
        drain_deadline,
        generation,
    })
}

pub(crate) async fn install_fence_sqlite(
    pool: &SqlitePool,
    tenant_id: Uuid,
    tenant_slug: &str,
    formation_profile: &str,
    expiry_operation_id: Uuid,
    drain_deadline: DateTime<Utc>,
) -> Result<RelayRecipientFence, RepositoryError> {
    let mut tx = pool.begin().await.map_err(repository_sqlx_error)?;
    let generation: Option<i64> =
        sqlx::query_scalar("SELECT generation FROM relay_recipient_fences WHERE tenant_id = ?1")
            .bind(encode_uuid(tenant_id))
            .fetch_optional(&mut *tx)
            .await
            .map_err(repository_sqlx_error)?;
    let generation = generation.unwrap_or(0) + 1;
    sqlx::query(
        "INSERT INTO relay_recipient_fences \
            (tenant_id, tenant_slug, formation_profile, expiry_operation_id, drain_deadline, generation, installed_at) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7) \
         ON CONFLICT (tenant_id) DO UPDATE SET \
            tenant_slug = excluded.tenant_slug, formation_profile = excluded.formation_profile, \
            expiry_operation_id = excluded.expiry_operation_id, drain_deadline = excluded.drain_deadline, \
            generation = excluded.generation, installed_at = excluded.installed_at",
    )
    .bind(encode_uuid(tenant_id))
    .bind(tenant_slug)
    .bind(formation_profile)
    .bind(encode_uuid(expiry_operation_id))
    .bind(encode_timestamp(drain_deadline))
    .bind(generation)
    .bind(encode_timestamp(Utc::now()))
    .execute(&mut *tx)
    .await
    .map_err(repository_sqlx_error)?;
    tx.commit().await.map_err(repository_sqlx_error)?;
    Ok(RelayRecipientFence {
        tenant_id,
        tenant_slug: tenant_slug.to_owned(),
        formation_profile: formation_profile.to_owned(),
        expiry_operation_id,
        drain_deadline,
        generation,
    })
}

pub(crate) async fn accept_server_delivery_postgres(
    pool: &PgPool,
    effect_id: &str,
    source_adapter: &str,
    effect_kind: i32,
    payload_fingerprint: Option<&str>,
) -> Result<Option<RelayRecipientFence>, RepositoryError> {
    let mut tx = pool.begin().await.map_err(repository_sqlx_error)?;
    let fence: Option<(Uuid, String, String, Uuid, DateTime<Utc>, i64)> = sqlx::query_as(
        "SELECT tenant_id, tenant_slug, formation_profile, expiry_operation_id, drain_deadline, generation \
         FROM relay_recipient_fences ORDER BY installed_at DESC LIMIT 1 FOR UPDATE",
    )
    .fetch_optional(&mut *tx)
    .await
    .map_err(repository_sqlx_error)?;
    let Some((
        tenant_id,
        tenant_slug,
        formation_profile,
        expiry_operation_id,
        drain_deadline,
        generation,
    )) = fence
    else {
        tx.commit().await.map_err(repository_sqlx_error)?;
        return Ok(None);
    };

    sqlx::query(
        "INSERT INTO relay_accepted_effects \
         (effect_id, source_adapter, effect_kind, payload_fingerprint, tenant_id, fence_generation) \
         VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (effect_id) DO NOTHING",
    )
    .bind(effect_id)
    .bind(source_adapter)
    .bind(effect_kind)
    .bind(payload_fingerprint)
    .bind(tenant_id)
    .bind(generation)
    .execute(&mut *tx)
    .await
    .map_err(repository_sqlx_error)?;

    let stored: (String, i32, Option<String>, Uuid, i64) = sqlx::query_as(
        "SELECT source_adapter, effect_kind, payload_fingerprint, tenant_id, fence_generation \
         FROM relay_accepted_effects WHERE effect_id = $1",
    )
    .bind(effect_id)
    .fetch_one(&mut *tx)
    .await
    .map_err(repository_sqlx_error)?;
    if stored
        != (
            source_adapter.to_owned(),
            effect_kind,
            payload_fingerprint.map(str::to_owned),
            tenant_id,
            generation,
        )
    {
        return Err(rejected(
            "Accepted receipt conflicts with stored effect identity or payload",
        ));
    }

    tx.commit().await.map_err(repository_sqlx_error)?;
    Ok(Some(RelayRecipientFence {
        tenant_id,
        tenant_slug,
        formation_profile,
        expiry_operation_id,
        drain_deadline,
        generation,
    }))
}

pub(crate) async fn accept_server_delivery_sqlite(
    pool: &SqlitePool,
    effect_id: &str,
    source_adapter: &str,
    effect_kind: i32,
    payload_fingerprint: Option<&str>,
) -> Result<Option<RelayRecipientFence>, RepositoryError> {
    let mut tx = pool.begin().await.map_err(repository_sqlx_error)?;
    let fence: Option<(String, String, String, String, i64, i64)> = sqlx::query_as(
        "SELECT tenant_id, tenant_slug, formation_profile, expiry_operation_id, drain_deadline, generation \
         FROM relay_recipient_fences ORDER BY installed_at DESC LIMIT 1",
    )
    .fetch_optional(&mut *tx)
    .await
    .map_err(repository_sqlx_error)?;
    let Some((
        tenant_id_raw,
        tenant_slug,
        formation_profile,
        expiry_operation_id_raw,
        drain_deadline_raw,
        generation,
    )) = fence
    else {
        tx.commit().await.map_err(repository_sqlx_error)?;
        return Ok(None);
    };
    let tenant_id = Uuid::parse_str(&tenant_id_raw).map_err(|error| corrupt(error.to_string()))?;
    let expiry_operation_id =
        Uuid::parse_str(&expiry_operation_id_raw).map_err(|error| corrupt(error.to_string()))?;
    let drain_deadline =
        decode_timestamp(drain_deadline_raw).map_err(|error| corrupt(error.to_string()))?;

    sqlx::query(
        "INSERT INTO relay_accepted_effects \
         (effect_id, source_adapter, effect_kind, payload_fingerprint, tenant_id, fence_generation) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6) ON CONFLICT (effect_id) DO NOTHING",
    )
    .bind(effect_id)
    .bind(source_adapter)
    .bind(effect_kind)
    .bind(payload_fingerprint)
    .bind(&tenant_id_raw)
    .bind(generation)
    .execute(&mut *tx)
    .await
    .map_err(repository_sqlx_error)?;

    let stored: (String, i32, Option<String>, String, i64) = sqlx::query_as(
        "SELECT source_adapter, effect_kind, payload_fingerprint, tenant_id, fence_generation \
         FROM relay_accepted_effects WHERE effect_id = ?1",
    )
    .bind(effect_id)
    .fetch_one(&mut *tx)
    .await
    .map_err(repository_sqlx_error)?;
    if stored
        != (
            source_adapter.to_owned(),
            effect_kind,
            payload_fingerprint.map(str::to_owned),
            tenant_id_raw,
            generation,
        )
    {
        return Err(rejected(
            "Accepted receipt conflicts with stored effect identity or payload",
        ));
    }

    tx.commit().await.map_err(repository_sqlx_error)?;
    Ok(Some(RelayRecipientFence {
        tenant_id,
        tenant_slug,
        formation_profile,
        expiry_operation_id,
        drain_deadline,
        generation,
    }))
}
