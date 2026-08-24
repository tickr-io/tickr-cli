//! Integration test for the patch authored-source read path against a real
//! ephemeral Postgres (`testcontainers`) with the conductor migrations applied.
//!
//! The read path returns a Patch's retained source exactly as submitted
//! (Nickel or JSON), alongside the `applied_version` that joins it to the
//! server-side applied-Patch effect. `None` means an unknown `patch_key`.
//!
//! Requires Docker. Skipped automatically when Docker isn't available.

#![cfg(not(madsim))]

use sqlx::postgres::PgPoolOptions;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use tickr_migrations::backend::ReadOnlyRepositoryBundle;
use tickr_migrations::patch_repository::PatchSourceFormat;
use uuid::Uuid;

#[allow(clippy::too_many_arguments)]
async fn insert_patch(
    pool: &sqlx::PgPool,
    patch_key: Uuid,
    patch_id: Uuid,
    workflow_instance_id: Uuid,
    status: &str,
    source: Option<&str>,
    source_format: Option<&str>,
    applied_version: Option<i64>,
) {
    sqlx::query(
        r#"
        INSERT INTO workflow_patches
            (patch_key, patch_id, workflow_instance_id, status, ops, source, source_format, applied_version)
        VALUES ($1, $2, $3, $4, '[]'::jsonb, $5, $6, $7)
        "#,
    )
    .bind(patch_key)
    .bind(patch_id)
    .bind(workflow_instance_id)
    .bind(status)
    .bind(source)
    .bind(source_format)
    .bind(applied_version)
    .execute(pool)
    .await
    .expect("insert patch row");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_path_returns_retained_source() -> Result<(), Box<dyn std::error::Error>> {
    let container = match Postgres::default().start().await {
        Ok(c) => c,
        Err(e) => {
            eprintln!("skipping: testcontainers Postgres unavailable: {}", e);
            return Ok(());
        }
    };
    let port = container.get_host_port_ipv4(5432).await?;
    let url = format!("postgres://postgres:postgres@127.0.0.1:{}/postgres", port);
    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&url)
        .await?;
    tickr_migrations::apply_target(tickr_migrations::MigrationTarget::Conductor, &pool).await?;
    let repository = ReadOnlyRepositoryBundle::from_postgres_pool(pool.clone());

    // An applied external patch: the authored Nickel comes back verbatim, and
    // `applied_version` is present so a reader can join to the server's effect.
    let wi = Uuid::new_v4();
    let external_id = Uuid::new_v4();
    let external_key = Uuid::new_v4();
    let nickel = "{ ops = [ mkInsert { anchor = \"aB3d\", task = enrich } ] }";
    insert_patch(
        &pool,
        external_key,
        external_id,
        wi,
        "Applied",
        Some(nickel),
        Some("nickel"),
        Some(9),
    )
    .await;

    // A self-patch retained as its evaluated JSON document.
    let self_id = Uuid::new_v4();
    let self_key = Uuid::new_v4();
    let json = r#"{"ops":[{"AddNode":{"node_id":"..."}}],"reason":"runtime fan-out"}"#;
    insert_patch(
        &pool,
        self_key,
        self_id,
        wi,
        "Applied",
        Some(json),
        Some("json"),
        Some(10),
    )
    .await;

    let external = repository
        .patch_source(external_key)
        .await?
        .expect("external Patch source by patch_key");
    assert_eq!(external.patch_key, external_key);
    let external_source = external.source.expect("retained source");
    assert_eq!(external_source.text, nickel);
    assert_eq!(external_source.format, PatchSourceFormat::Nickel);
    assert_eq!(external.applied_version, Some(9));
    assert_eq!(external.workflow_instance_id, wi);

    let self_patch = repository
        .patch_source(self_key)
        .await?
        .expect("self-Patch source by patch_key");
    assert_eq!(self_patch.patch_key, self_key);
    let self_source = self_patch.source.expect("retained source");
    assert_eq!(self_source.text, json);
    assert_eq!(self_source.format, PatchSourceFormat::Json);
    assert_eq!(self_patch.applied_version, Some(10));

    assert!(
        repository.patch_source(external_id).await?.is_none(),
        "patch_id is not an authored-source lookup alias"
    );
    assert!(
        repository.patch_source(Uuid::new_v4()).await?.is_none(),
        "unknown patch_key resolves to None"
    );
    Ok(())
}
