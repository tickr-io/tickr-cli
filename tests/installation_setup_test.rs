use std::fs;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use tickr_proto::installation::installation_bootstrap::Variant;
use tickr_proto::installation::{
    AuthenticatedBootstrap, AuthenticationMode, ControlPlaneEndpoints, DisabledBootstrap,
    FormationProfile, GuestBootstrap, GuestLease, InstallationBootstrap, InstallationCredential,
    TenantTier, TickrLiteCompatibility, INSTALLATION_BOOTSTRAP_SCHEMA_VERSION,
};
use tickr_proto::TenantId;
use uuid::Uuid;

const RAW_CREDENTIAL: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const SECOND_RAW_CREDENTIAL: &str = "BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB";
const GUEST_LEASE_ID: &str = "00000000-0000-4000-8000-000000000001";

fn authenticated_bootstrap(tenant_slug: &str) -> InstallationBootstrap {
    authenticated_bootstrap_with_credential(tenant_slug, RAW_CREDENTIAL)
}

fn authenticated_bootstrap_with_credential(
    tenant_slug: &str,
    credential: &str,
) -> InstallationBootstrap {
    InstallationBootstrap {
        schema_version: INSTALLATION_BOOTSTRAP_SCHEMA_VERSION,
        tenant_slug: tenant_slug.to_owned(),
        tenant_id: TenantId::from_slug(tenant_slug).to_string(),
        tenant_tier: TenantTier::Solo as i32,
        control_plane: Some(ControlPlaneEndpoints {
            http: "https://control.example.test".to_owned(),
            relay: "https://relay.example.test".to_owned(),
        }),
        formation_profile: FormationProfile::LiteLocal as i32,
        compatibility: Some(TickrLiteCompatibility {
            version_requirement: format!(">={},<0.2.0", env!("CARGO_PKG_VERSION")),
        }),
        authentication: AuthenticationMode::Required as i32,
        bootstrap_expires_at: Some("2999-01-01T00:00:00Z".to_owned()),
        variant: Some(Variant::Authenticated(AuthenticatedBootstrap {
            credential: Some(InstallationCredential {
                credential_id: format!("credential-{tenant_slug}"),
                credential: credential.to_owned(),
                created_at: "2026-01-01T00:00:00Z".to_owned(),
                expires_at: "2999-01-01T00:00:00Z".to_owned(),
            }),
        })),
    }
}

fn guest_bootstrap(tenant_slug: &str) -> InstallationBootstrap {
    let mut bootstrap = authenticated_bootstrap(tenant_slug);
    let Some(Variant::Authenticated(mut authenticated)) = bootstrap.variant.take() else {
        unreachable!();
    };
    let credential = authenticated
        .credential
        .as_mut()
        .expect("fixture credential");
    credential.created_at = "2999-01-01T00:00:00Z".to_owned();
    credential.expires_at = "2999-01-01T03:00:00Z".to_owned();
    bootstrap.tenant_tier = TenantTier::Guest as i32;
    bootstrap.variant = Some(Variant::Guest(GuestBootstrap {
        credential: authenticated.credential,
        lease: Some(GuestLease {
            lease_id: GUEST_LEASE_ID.to_owned(),
            created_at: "2999-01-01T00:00:00Z".to_owned(),
            expires_at: "2999-01-01T03:00:00Z".to_owned(),
            drain_deadline: "2999-01-01T03:05:00Z".to_owned(),
            expiry_operation_id: "00000000-0000-4000-8000-000000000002".to_owned(),
        }),
    }));
    bootstrap
}

fn disabled_bootstrap(tenant_slug: &str) -> InstallationBootstrap {
    disabled_bootstrap_with_profile(tenant_slug, FormationProfile::LiteLocal)
}

fn disabled_bootstrap_with_profile(
    tenant_slug: &str,
    formation_profile: FormationProfile,
) -> InstallationBootstrap {
    InstallationBootstrap {
        schema_version: INSTALLATION_BOOTSTRAP_SCHEMA_VERSION,
        tenant_slug: tenant_slug.to_owned(),
        tenant_id: TenantId::from_slug(tenant_slug).to_string(),
        tenant_tier: TenantTier::Development as i32,
        control_plane: Some(ControlPlaneEndpoints {
            http: "https://control.example.test".to_owned(),
            relay: "https://relay.example.test".to_owned(),
        }),
        formation_profile: formation_profile as i32,
        compatibility: Some(TickrLiteCompatibility {
            version_requirement: format!(">={},<0.2.0", env!("CARGO_PKG_VERSION")),
        }),
        authentication: AuthenticationMode::None as i32,
        bootstrap_expires_at: None,
        variant: Some(Variant::Disabled(DisabledBootstrap {})),
    }
}

struct CommandRoots {
    _root: tempfile::TempDir,
    fixture_dir: PathBuf,
    config_home: PathBuf,
    data_home: PathBuf,
    home: PathBuf,
    unrelated_release: PathBuf,
}

impl CommandRoots {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let fixture_dir = root.path().join("fixtures");
        let config_home = root.path().join("config");
        let data_home = root.path().join("data");
        let home = root.path().join("home");
        let unrelated_release = root.path().join("not-a-release");
        for path in [&fixture_dir, &home, &unrelated_release] {
            fs::create_dir_all(path).unwrap();
        }
        Self {
            _root: root,
            fixture_dir,
            config_home,
            data_home,
            home,
            unrelated_release,
        }
    }

    fn run(&self, bundle: &InstallationBootstrap, strict: bool) -> Output {
        let fixture = self.fixture_dir.join(format!(
            "{}.json",
            bundle
                .tenant_slug
                .replace(|character: char| !character.is_ascii_alphanumeric(), "_")
        ));
        fs::write(&fixture, serde_json::to_vec_pretty(bundle).unwrap()).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_tickr-cli"));
        command
            .arg("setup")
            .arg("--from")
            .arg(&fixture)
            .current_dir(&self.unrelated_release)
            .env("HOME", &self.home)
            .env("XDG_CONFIG_HOME", &self.config_home)
            .env("XDG_DATA_HOME", &self.data_home)
            .env("TICKR_HOME", self.unrelated_release.join("missing-release"))
            .env("NO_COLOR", "1");
        if strict {
            command.arg("--strict-compatibility");
        }
        command.output().unwrap()
    }

    fn run_cli(&self, args: &[&str]) -> Output {
        let mut command = Command::new(env!("CARGO_BIN_EXE_tickr-cli"));
        command
            .args(args)
            .current_dir(&self.unrelated_release)
            .env("HOME", &self.home)
            .env("XDG_CONFIG_HOME", &self.config_home)
            .env("XDG_DATA_HOME", &self.data_home)
            .env("TICKR_HOME", self.unrelated_release.join("missing-release"))
            .env_remove("TICKR_CONTROL_PLANE_BEARER_TOKEN")
            .env("NO_COLOR", "1");
        command.output().unwrap()
    }

    fn run_distributed(
        &self,
        args: &[&str],
        inherited_formation: Option<&str>,
        inherited_bearer: Option<&str>,
    ) -> Output {
        let mut command = Command::new(env!("CARGO_BIN_EXE_tickr-cli"));
        command
            .args(args)
            .current_dir(&self.unrelated_release)
            .env("HOME", &self.home)
            .env("XDG_CONFIG_HOME", &self.config_home)
            .env("XDG_DATA_HOME", &self.data_home)
            .env("TICKR_HOME", self.unrelated_release.join("missing-release"))
            .env_remove("TICKR_FORMATION_PROFILE")
            .env_remove("TICKR_CONTROL_PLANE_BEARER_TOKEN")
            .env("TICKR_SQL_BACKEND", "postgres")
            .env("TICKR_SQL_TOPOLOGY", "shared")
            .env(
                "TICKR_CONDUCTOR_POSTGRES_URL",
                "postgres://tickr:tickr@127.0.0.1:1/tickr",
            )
            .env("TICKR_NATS_URL", "nats://127.0.0.1:1")
            .env("NO_COLOR", "1");
        if let Some(formation) = inherited_formation {
            command.env("TICKR_FORMATION_PROFILE", formation);
        }
        if let Some(bearer) = inherited_bearer {
            command.env("TICKR_CONTROL_PLANE_BEARER_TOKEN", bearer);
        }
        command.output().unwrap()
    }

    fn run_lite(&self, args: &[&str], inherited_bearer: Option<&str>) -> Output {
        let mut command = Command::new(env!("CARGO_BIN_EXE_tickr-lite"));
        command
            .args(args)
            .current_dir(&self.unrelated_release)
            .env("HOME", &self.home)
            .env("XDG_CONFIG_HOME", &self.config_home)
            .env("XDG_DATA_HOME", &self.data_home)
            .env("TICKR_HOME", self.unrelated_release.join("missing-release"))
            .env_remove("TICKR_CONTROL_PLANE_BEARER_TOKEN")
            .env_remove("TICKR_ALLOW_INSECURE_CONTROL_PLANE_LOOPBACK")
            .env("TICKR_RELAY_KEEPALIVE_INTERVAL_SECONDS", "30")
            .env("TICKR_RELAY_KEEPALIVE_TIMEOUT_SECONDS", "10")
            .env("TICKR_RELAY_MAX_HALF_OPEN_SECONDS", "40")
            .env("NO_COLOR", "1");
        if let Some(bearer) = inherited_bearer {
            command.env("TICKR_CONTROL_PLANE_BEARER_TOKEN", bearer);
        }
        command.output().unwrap()
    }

    fn config_path(&self, tenant_slug: &str) -> PathBuf {
        self.config_home
            .join("tickr/installations")
            .join(tenant_slug)
            .join("config.json")
    }

    fn data_dir(&self, tenant_slug: &str) -> PathBuf {
        self.data_home.join("tickr/installations").join(tenant_slug)
    }

    fn default_path(&self) -> PathBuf {
        self.config_home.join("tickr/default-installation")
    }

    fn assert_no_installation_side_effect(&self) {
        assert!(!self.config_home.join("tickr").exists());
        assert!(!self.data_home.join("tickr").exists());
    }
}

fn rendered(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

fn assert_private(path: &Path, expected: u32) {
    assert_eq!(fs::metadata(path).unwrap().mode() & 0o777, expected);
}

#[test]
fn real_setup_command_persists_exact_slug_installations_outside_releases() {
    let roots = CommandRoots::new();
    let generated = authenticated_bootstrap("steady-orbit");

    let output = roots.run(&generated, false);
    assert!(output.status.success(), "{}", rendered(&output));
    assert!(!rendered(&output).contains(RAW_CREDENTIAL));

    let generated_config = roots.config_path("steady-orbit");
    let generated_data = roots.data_dir("steady-orbit");
    assert!(generated_config.is_file());
    assert!(generated_data.is_dir());
    assert_eq!(
        fs::read_to_string(roots.default_path()).unwrap(),
        "steady-orbit\n"
    );
    assert_private(&generated_config, 0o600);
    assert_private(generated_config.parent().unwrap(), 0o700);
    assert_private(&generated_data, 0o700);
    assert_private(&roots.default_path(), 0o600);

    let configuration: serde_json::Value =
        serde_json::from_slice(&fs::read(&generated_config).unwrap()).unwrap();
    assert_eq!(configuration["tenant_slug"], "steady-orbit");
    assert_eq!(configuration["tenant_id"], generated.tenant_id);
    assert_eq!(configuration["formation_profile"], "lite-local");
    assert_eq!(configuration["credential"]["credential"], RAW_CREDENTIAL);
    assert!(configuration.get("release_home").is_none());

    let legacy = authenticated_bootstrap("Legacy_1.2");
    let output = roots.run(&legacy, false);
    assert!(output.status.success(), "{}", rendered(&output));
    assert!(roots.config_path("Legacy_1.2").is_file());
    assert!(roots.data_dir("Legacy_1.2").is_dir());
    assert_eq!(
        fs::read_to_string(roots.default_path()).unwrap(),
        "steady-orbit\n"
    );

    let before = fs::read(roots.config_path("Legacy_1.2")).unwrap();
    let collision = roots.run(&legacy, false);
    assert!(!collision.status.success());
    assert_eq!(fs::read(roots.config_path("Legacy_1.2")).unwrap(), before);
    assert!(!rendered(&collision).contains(RAW_CREDENTIAL));
}

#[test]
fn guest_bootstrap_reaches_shared_store_selector_and_startup_path() {
    let roots = CommandRoots::new();
    let development = disabled_bootstrap("steady-development");
    assert!(roots.run(&development, false).status.success());

    let mut guest = guest_bootstrap("gentle-comet");
    let endpoints = guest.control_plane.as_mut().unwrap();
    endpoints.http = "http://127.0.0.1:8000".to_owned();
    endpoints.relay = "http://127.0.0.1:9095".to_owned();
    let created = roots.run(&guest, false);
    assert!(created.status.success(), "{}", rendered(&created));
    assert!(!rendered(&created).contains(RAW_CREDENTIAL));
    let output = rendered(&created);
    assert!(output.contains("Guest lease expires: 2999-01-01T03:00:00Z"));
    assert!(output.contains("Guest drain deadline: 2999-01-01T03:05:00Z"));
    assert!(output.contains("Expiry operation: 00000000-0000-4000-8000-000000000002"));

    assert_eq!(
        fs::read_to_string(roots.default_path()).unwrap(),
        "gentle-comet\n"
    );

    let configuration: serde_json::Value =
        serde_json::from_slice(&fs::read(roots.config_path("gentle-comet")).unwrap()).unwrap();
    assert_eq!(configuration["tenant_slug"], "gentle-comet");
    assert_eq!(
        configuration["tenant_id"],
        TenantId::from_slug("gentle-comet").to_string()
    );
    assert_eq!(configuration["tenant_tier"], "guest");
    assert_eq!(configuration["formation_profile"], "lite-local");
    assert_eq!(configuration["guest_lease"]["lease_id"], GUEST_LEASE_ID);
    assert_eq!(
        configuration["guest_lease"]["created_at"],
        "2999-01-01T00:00:00Z"
    );
    assert_eq!(
        configuration["guest_lease"]["expires_at"],
        configuration["credential"]["expires_at"]
    );
    assert_eq!(
        configuration["guest_lease"]["drain_deadline"],
        "2999-01-01T03:05:00Z"
    );
    assert_eq!(
        configuration["guest_lease"]["expiry_operation_id"],
        "00000000-0000-4000-8000-000000000002"
    );

    let startup = roots.run_lite(&[], None);
    assert!(!startup.status.success());
    let error = rendered(&startup);
    assert!(error.contains("verified HTTPS"), "{error}");
    assert!(!error.contains(RAW_CREDENTIAL));
    assert_eq!(
        fs::read_dir(roots.data_dir("gentle-comet"))
            .unwrap()
            .count(),
        0
    );
}

#[test]
fn guest_validation_failure_preserves_selection_without_partial_installation() {
    let roots = CommandRoots::new();
    let development = disabled_bootstrap("steady-development");
    assert!(roots.run(&development, false).status.success());

    let mut guest = guest_bootstrap("gentle-comet");
    let Some(Variant::Guest(guest_variant)) = guest.variant.as_mut() else {
        unreachable!();
    };
    guest_variant
        .lease
        .as_mut()
        .unwrap()
        .expiry_operation_id
        .clear();
    let failed = roots.run(&guest, false);
    assert!(!failed.status.success());
    assert!(!rendered(&failed).contains(RAW_CREDENTIAL));
    assert_eq!(
        fs::read_to_string(roots.default_path()).unwrap(),
        "steady-development\n"
    );
    assert!(!roots.config_path("gentle-comet").exists());
    assert!(!roots.data_dir("gentle-comet").exists());
}

#[test]
fn disabled_bootstrap_uses_atomic_installation_store_and_preserves_collision_state() {
    let roots = CommandRoots::new();
    let bootstrap = disabled_bootstrap("steady-development");

    let created = roots.run(&bootstrap, false);
    assert!(created.status.success(), "{}", rendered(&created));
    let config_path = roots.config_path("steady-development");
    let retained_config = fs::read(&config_path).unwrap();
    let retained_default = fs::read(roots.default_path()).unwrap();
    let configuration: serde_json::Value = serde_json::from_slice(&retained_config).unwrap();
    assert_eq!(configuration["tenant_slug"], "steady-development");
    assert_eq!(configuration["authentication"], "none");
    assert!(configuration["credential"].is_null());
    assert!(roots.data_dir("steady-development").is_dir());

    let collision = roots.run(&bootstrap, false);
    assert!(!collision.status.success());
    assert_eq!(fs::read(&config_path).unwrap(), retained_config);
    assert_eq!(fs::read(roots.default_path()).unwrap(), retained_default);
}

#[test]
fn invalid_and_strict_bootstraps_fail_before_xdg_side_effects() {
    let mut invalid = Vec::new();

    let mut unsupported = authenticated_bootstrap("unsupported-schema");
    unsupported.schema_version += 1;
    invalid.push(unsupported);

    let mut unsafe_slug = authenticated_bootstrap("safe-before-mutation");
    unsafe_slug.tenant_slug = "../unsafe".to_owned();
    invalid.push(unsafe_slug);

    let mut inconsistent = authenticated_bootstrap("inconsistent-id");
    inconsistent.tenant_id = TenantId::from_slug("another-tenant").to_string();
    invalid.push(inconsistent);

    let mut invalid_formation = authenticated_bootstrap("invalid-formation");
    invalid_formation.formation_profile = FormationProfile::Unspecified as i32;
    invalid.push(invalid_formation);

    let mut missing_credential = authenticated_bootstrap("missing-credential");
    let Some(Variant::Authenticated(authenticated)) = missing_credential.variant.as_mut() else {
        unreachable!();
    };
    authenticated.credential = None;
    invalid.push(missing_credential);

    let mut disabled_with_credential = authenticated_bootstrap("disabled-with-credential");
    disabled_with_credential.authentication = AuthenticationMode::None as i32;
    invalid.push(disabled_with_credential);

    let mut expired = authenticated_bootstrap("expired-bootstrap");
    expired.bootstrap_expires_at = Some("2000-01-01T00:00:00Z".to_owned());
    invalid.push(expired);

    for bundle in invalid {
        let roots = CommandRoots::new();
        let output = roots.run(&bundle, false);
        assert!(
            !output.status.success(),
            "unexpected success for {}",
            bundle.tenant_slug
        );
        assert!(!rendered(&output).contains(RAW_CREDENTIAL));
        roots.assert_no_installation_side_effect();
    }

    let roots = CommandRoots::new();
    let mut mismatch = authenticated_bootstrap("advisory-mismatch");
    mismatch.compatibility = Some(TickrLiteCompatibility {
        version_requirement: ">=999.0.0".to_owned(),
    });
    let warning = roots.run(&mismatch, false);
    assert!(warning.status.success(), "{}", rendered(&warning));
    assert!(String::from_utf8_lossy(&warning.stderr).contains("warning:"));
    assert!(!rendered(&warning).contains(RAW_CREDENTIAL));

    let strict_roots = CommandRoots::new();
    let strict = strict_roots.run(&mismatch, true);
    assert!(!strict.status.success());
    assert!(rendered(&strict).contains("requires Tickr Lite"));
    assert!(!rendered(&strict).contains(RAW_CREDENTIAL));
    strict_roots.assert_no_installation_side_effect();
}

#[test]
fn setup_io_failure_and_preexisting_paths_leave_no_partial_installation() {
    let interrupted = CommandRoots::new();
    fs::create_dir_all(&interrupted.data_home).unwrap();
    fs::write(interrupted.data_home.join("tickr"), "blocks the data root").unwrap();
    let bundle = authenticated_bootstrap("interrupted-installation");
    let output = interrupted.run(&bundle, false);
    assert!(!output.status.success());
    assert!(!interrupted.config_path(&bundle.tenant_slug).exists());
    assert!(!interrupted.default_path().exists());
    assert!(!rendered(&output).contains(RAW_CREDENTIAL));

    let config_collision = CommandRoots::new();
    let config_dir = config_collision
        .config_path("existing-configuration")
        .parent()
        .unwrap()
        .to_owned();
    fs::create_dir_all(&config_dir).unwrap();
    let output = config_collision.run(&authenticated_bootstrap("existing-configuration"), false);
    assert!(!output.status.success());
    assert!(!config_collision.data_dir("existing-configuration").exists());

    let data_collision = CommandRoots::new();
    fs::create_dir_all(data_collision.data_dir("existing-data")).unwrap();
    let output = data_collision.run(&authenticated_bootstrap("existing-data"), false);
    assert!(!output.status.success());
    assert!(!data_collision.config_path("existing-data").exists());
}

#[test]
fn installation_use_is_exact_atomic_and_keeps_tenants_isolated() {
    let roots = CommandRoots::new();
    let first = authenticated_bootstrap("steady-orbit");
    let second = authenticated_bootstrap_with_credential("quiet-harbor", SECOND_RAW_CREDENTIAL);
    assert!(roots.run(&first, false).status.success());
    assert!(roots.run(&second, false).status.success());

    let first_before = fs::read(roots.config_path("steady-orbit")).unwrap();
    let second_before = fs::read(roots.config_path("quiet-harbor")).unwrap();
    assert_ne!(first_before, second_before);
    assert_eq!(
        fs::read_to_string(roots.default_path()).unwrap(),
        "steady-orbit\n"
    );

    let selected = roots.run_cli(&["installation", "use", "quiet-harbor"]);
    assert!(selected.status.success(), "{}", rendered(&selected));
    assert!(rendered(&selected).contains("Selected Installation: quiet-harbor"));
    assert_eq!(
        fs::read_to_string(roots.default_path()).unwrap(),
        "quiet-harbor\n"
    );

    for selector in ["unknown-tenant", "../quiet-harbor"] {
        let rejected = roots.run_cli(&["installation", "use", selector]);
        assert!(!rejected.status.success());
        assert_eq!(
            fs::read_to_string(roots.default_path()).unwrap(),
            "quiet-harbor\n"
        );
    }
    assert_eq!(
        fs::read(roots.config_path("steady-orbit")).unwrap(),
        first_before
    );
    assert_eq!(
        fs::read(roots.config_path("quiet-harbor")).unwrap(),
        second_before
    );
    assert!(roots.data_dir("steady-orbit").is_dir());
    assert!(roots.data_dir("quiet-harbor").is_dir());
}

#[test]
fn invocation_selection_precedes_default_and_rejects_every_unresolved_case() {
    let roots = CommandRoots::new();
    assert!(roots
        .run(&authenticated_bootstrap("steady-orbit"), false)
        .status
        .success());
    for (tenant_slug, profile, profile_name) in [
        ("authority-all-nats", FormationProfile::AllNats, "all-nats"),
        (
            "authority-all-redis",
            FormationProfile::AllRedis,
            "all-redis",
        ),
    ] {
        let mut conflicting = authenticated_bootstrap(tenant_slug);
        conflicting.formation_profile = profile as i32;
        assert!(roots.run(&conflicting, false).status.success());

        let rejected = roots.run_lite(
            &["--installation", tenant_slug],
            Some("not-a-canonical-credential"),
        );
        assert!(!rejected.status.success());
        let error = rendered(&rejected);
        assert!(error.contains(tenant_slug), "{error}");
        assert!(error.contains(profile_name), "{error}");
    }
    assert_eq!(
        fs::read_to_string(roots.default_path()).unwrap(),
        "steady-orbit\n"
    );

    for selector in ["unknown-tenant", "../unsafe"] {
        let rejected = roots.run_lite(&["--installation", selector], None);
        assert!(!rejected.status.success());
    }
    assert_eq!(
        fs::read_dir(roots.data_dir("steady-orbit"))
            .unwrap()
            .count(),
        0
    );
    for tenant_slug in ["authority-all-nats", "authority-all-redis"] {
        assert_eq!(
            fs::read_dir(roots.data_dir(tenant_slug)).unwrap().count(),
            0
        );
    }

    fs::write(roots.default_path(), b"steady-orbit\nauthority-all-nats\n").unwrap();
    let ambiguous = roots.run_lite(&[], None);
    assert!(!ambiguous.status.success());
    assert!(rendered(&ambiguous).contains("invalid Tenant slug"));

    let conflicting_cli = CommandRoots::new();
    let rejected =
        conflicting_cli.run_cli(&["--formation", "all-redis", "examples", "run", "hello-world"]);
    assert!(!rejected.status.success());
    assert!(rendered(&rejected)
        .contains("--formation applies only to distributed API, Conductor, and Executor roots"));
    conflicting_cli.assert_no_installation_side_effect();

    let absent = CommandRoots::new();
    let absent_result = absent.run_lite(&[], None);
    assert!(!absent_result.status.success());
    assert!(rendered(&absent_result).contains("no Installation is selected"));
    absent.assert_no_installation_side_effect();
}

#[test]
fn distributed_roots_resolve_installations_before_runtime_side_effects() {
    let roots = CommandRoots::new();
    for (slug, profile) in [
        ("development-all-nats", FormationProfile::AllNats),
        ("development-all-redis", FormationProfile::AllRedis),
        ("development-lite", FormationProfile::LiteLocal),
    ] {
        assert!(
            roots
                .run(&disabled_bootstrap_with_profile(slug, profile), false)
                .status
                .success(),
            "{slug}"
        );
    }
    let mut required_nats = authenticated_bootstrap("required-all-nats");
    required_nats.formation_profile = FormationProfile::AllNats as i32;
    assert!(roots.run(&required_nats, false).status.success());

    for (slug, expected_downstream) in [
        ("development-all-nats", "all-NATS"),
        ("development-all-redis", "Redis"),
    ] {
        for component in ["api", "conductor", "executor"] {
            let output = roots.run_distributed(
                &["--installation", slug, component],
                None,
                Some("inherited-bearer-must-not-survive"),
            );
            assert!(!output.status.success());
            let error = rendered(&output);
            assert!(error.contains(expected_downstream), "{component}: {error}");
            assert!(!error.contains("conflicts with Installation"), "{error}");
            assert!(!error.contains("reject `lite-local`"), "{error}");
            assert!(!error.contains("no Installation is selected"), "{error}");
            assert!(!error.contains("inherited-bearer-must-not-survive"));
        }
    }

    let required = roots.run_distributed(
        &["--installation", "required-all-nats", "api"],
        None,
        Some("wrong-inherited-bearer"),
    );
    assert!(!required.status.success());
    assert!(rendered(&required).contains("all-NATS"));
    assert!(!rendered(&required).contains(RAW_CREDENTIAL));
    assert!(!rendered(&required).contains("wrong-inherited-bearer"));

    let command_conflict = roots.run_distributed(
        &[
            "--formation",
            "all-redis",
            "--installation",
            "development-all-nats",
            "api",
        ],
        None,
        None,
    );
    assert!(!command_conflict.status.success());
    assert!(rendered(&command_conflict).contains("conflicts with Installation"));

    let environment_conflict = roots.run_distributed(
        &["--installation", "development-all-nats", "api"],
        Some("all-redis"),
        None,
    );
    assert!(!environment_conflict.status.success());
    assert!(rendered(&environment_conflict).contains("conflicts with Installation"));

    let lite = roots.run_distributed(
        &["--installation", "development-lite", "executor"],
        None,
        None,
    );
    assert!(!lite.status.success());
    assert!(rendered(&lite).contains("reject `lite-local`"));

    let selected = roots.run_cli(&["installation", "use", "development-all-nats"]);
    assert!(selected.status.success(), "{}", rendered(&selected));
    let default = roots.run_distributed(&["api"], None, None);
    assert!(!default.status.success());
    assert!(rendered(&default).contains("all-NATS"));

    let malformed_path = roots.config_path("development-all-redis");
    let mut malformed: serde_json::Value =
        serde_json::from_slice(&fs::read(&malformed_path).unwrap()).unwrap();
    malformed["tenant_id"] = serde_json::Value::String(Uuid::nil().to_string());
    fs::write(
        &malformed_path,
        serde_json::to_vec_pretty(&malformed).unwrap(),
    )
    .unwrap();
    let malformed = roots.run_distributed(
        &["--installation", "development-all-redis", "conductor"],
        None,
        None,
    );
    assert!(!malformed.status.success());
    assert!(rendered(&malformed).contains("inconsistent"));

    for slug in [
        "development-all-nats",
        "development-all-redis",
        "development-lite",
        "required-all-nats",
    ] {
        assert_eq!(fs::read_dir(roots.data_dir(slug)).unwrap().count(), 0);
    }
}

#[test]
fn required_and_disabled_installations_project_only_their_authentication_mode() {
    let roots = CommandRoots::new();
    let mut required = authenticated_bootstrap("required-access");
    let required_endpoints = required.control_plane.as_mut().unwrap();
    required_endpoints.http = "http://127.0.0.1:8000".to_owned();
    required_endpoints.relay = "http://127.0.0.1:9095".to_owned();
    assert!(roots.run(&required, false).status.success());

    let mut disabled = disabled_bootstrap("disabled-access");
    let disabled_endpoints = disabled.control_plane.as_mut().unwrap();
    disabled_endpoints.http = "http://127.0.0.1:8000".to_owned();
    disabled_endpoints.relay = "http://127.0.0.1:9095".to_owned();
    assert!(roots.run(&disabled, false).status.success());

    let required_config: serde_json::Value =
        serde_json::from_slice(&fs::read(roots.config_path("required-access")).unwrap()).unwrap();
    assert_eq!(required_config["authentication"], "required");
    assert_eq!(required_config["credential"]["credential"], RAW_CREDENTIAL);
    let disabled_config: serde_json::Value =
        serde_json::from_slice(&fs::read(roots.config_path("disabled-access")).unwrap()).unwrap();
    assert_eq!(disabled_config["authentication"], "none");
    assert!(disabled_config["credential"].is_null());
    assert_eq!(
        disabled_config["tenant_id"],
        TenantId::from_slug("disabled-access").to_string()
    );

    let required_result = roots.run_lite(
        &["--installation", "required-access"],
        Some("not-a-canonical-credential"),
    );
    assert!(!required_result.status.success());
    let required_error = rendered(&required_result);
    assert!(
        required_error.contains("verified HTTPS"),
        "{required_error}"
    );
    assert!(!required_error.contains("canonical 32-byte"));
    assert!(!required_error.contains("conflicts with Installation"));

    let disabled_result =
        roots.run_lite(&["--installation", "disabled-access"], Some(RAW_CREDENTIAL));
    assert!(!disabled_result.status.success());
    let disabled_error = rendered(&disabled_result);
    assert!(
        disabled_error.contains("verified HTTPS"),
        "{disabled_error}"
    );
    assert!(!disabled_error.contains(RAW_CREDENTIAL));
    assert!(!disabled_error.contains("conflicts with Installation"));
    assert_eq!(
        fs::read_dir(roots.data_dir("required-access"))
            .unwrap()
            .count(),
        0
    );
    assert_eq!(
        fs::read_dir(roots.data_dir("disabled-access"))
            .unwrap()
            .count(),
        0
    );
}
