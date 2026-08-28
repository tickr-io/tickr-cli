use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use tickr_proto::installation::{GuestLease, InstallationBootstrap};

const RAW_CREDENTIAL: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const GUEST_LEASE_ID: &str = "00000000-0000-4000-8000-000000000001";

fn authenticated_bootstrap(tenant_slug: &str) -> InstallationBootstrap {
    authenticated_bootstrap_with_credential(tenant_slug, RAW_CREDENTIAL)
}

fn authenticated_bootstrap_with_credential(
    tenant_slug: &str,
    credential: &str,
) -> InstallationBootstrap {
    InstallationBootstrap {
        tenant_slug: tenant_slug.to_owned(),
        control_plane_http_endpoint: "https://control.example.test".to_owned(),
        control_plane_relay_endpoint: "https://relay.example.test".to_owned(),
        credential: Some(credential.to_owned()),
        guest_lease: None,
    }
}

fn guest_bootstrap(tenant_slug: &str) -> InstallationBootstrap {
    let mut bootstrap = authenticated_bootstrap(tenant_slug);
    bootstrap.guest_lease = Some(GuestLease {
        lease_id: GUEST_LEASE_ID.to_owned(),
        expires_at: "2999-01-01T03:00:00Z".to_owned(),
        drain_deadline: "2999-01-01T03:05:00Z".to_owned(),
        expiry_operation_id: "00000000-0000-4000-8000-000000000002".to_owned(),
    });
    bootstrap
}

fn disabled_bootstrap(tenant_slug: &str) -> InstallationBootstrap {
    InstallationBootstrap {
        tenant_slug: tenant_slug.to_owned(),
        control_plane_http_endpoint: "https://control.example.test".to_owned(),
        control_plane_relay_endpoint: "https://relay.example.test".to_owned(),
        credential: None,
        guest_lease: None,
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
fn setup_persists_only_profile_free_tenant_access() {
    let roots = CommandRoots::new();
    let required = authenticated_bootstrap("steady-orbit");
    let output = roots.run(&required, false);
    assert!(output.status.success(), "{}", rendered(&output));
    let config: serde_json::Value =
        serde_json::from_slice(&fs::read(roots.config_path("steady-orbit")).unwrap()).unwrap();
    assert_eq!(config["tenant_slug"], "steady-orbit");
    assert_eq!(
        config["control_plane_http_url"],
        "https://control.example.test"
    );
    assert_eq!(
        config["control_plane_relay_url"],
        "https://relay.example.test"
    );
    assert_eq!(config["credential"]["credential"], RAW_CREDENTIAL);
    for forbidden in [
        "schema_version",
        "tenant_id",
        "tenant_tier",
        "formation_profile",
        "compatibility",
        "authentication",
    ] {
        assert!(config.get(forbidden).is_none(), "{forbidden}");
    }
    assert_private(&roots.config_path("steady-orbit"), 0o600);
    assert_private(&roots.data_dir("steady-orbit"), 0o700);

    let disabled = disabled_bootstrap("local-development");
    let output = roots.run(&disabled, false);
    assert!(output.status.success(), "{}", rendered(&output));
    let config: serde_json::Value =
        serde_json::from_slice(&fs::read(roots.config_path("local-development")).unwrap()).unwrap();
    assert!(config.get("credential").is_none() || config["credential"].is_null());
}

#[test]
fn guest_setup_persists_only_required_lifecycle_authority() {
    let roots = CommandRoots::new();
    let output = roots.run(&guest_bootstrap("quiet-river"), false);
    assert!(output.status.success(), "{}", rendered(&output));
    let config: serde_json::Value =
        serde_json::from_slice(&fs::read(roots.config_path("quiet-river")).unwrap()).unwrap();
    assert_eq!(config["guest_lease"]["lease_id"], GUEST_LEASE_ID);
    assert_eq!(
        config["guest_lease"]["expiry_operation_id"],
        "00000000-0000-4000-8000-000000000002"
    );
    assert!(config["guest_lease"].get("created_at").is_none());
    assert_eq!(
        fs::read_to_string(roots.default_path()).unwrap().trim(),
        "quiet-river"
    );
}

#[test]
fn invalid_operational_values_fail_before_side_effects() {
    for invalid in [
        {
            let mut value = authenticated_bootstrap("unsafe-slug");
            value.tenant_slug = "../escape".to_owned();
            value
        },
        {
            let mut value = authenticated_bootstrap("missing-endpoint");
            value.control_plane_http_endpoint.clear();
            value
        },
        {
            let mut value = authenticated_bootstrap("bad-credential");
            value.credential = Some("secret".to_owned());
            value
        },
    ] {
        let roots = CommandRoots::new();
        let output = roots.run(&invalid, false);
        assert!(!output.status.success());
        assert!(!rendered(&output).contains(RAW_CREDENTIAL));
        roots.assert_no_installation_side_effect();
    }
}

#[test]
fn local_formation_selection_is_independent_of_installation() {
    let roots = CommandRoots::new();
    assert!(roots
        .run(&disabled_bootstrap("local-access"), false)
        .status
        .success());
    let redis = roots.run_distributed(
        &[
            "--formation",
            "all-redis",
            "--installation",
            "local-access",
            "api",
        ],
        None,
        None,
    );
    assert!(!redis.status.success());
    let redis_error = rendered(&redis);
    assert!(redis_error.contains("Redis"), "{redis_error}");
    assert!(!redis_error.contains("conflicts with Installation"));

    let nats = roots.run_distributed(&["--installation", "local-access", "api"], None, None);
    assert!(!nats.status.success());
    let nats_error = rendered(&nats);
    assert!(nats_error.contains("all-NATS"), "{nats_error}");
    assert!(!nats_error.contains("conflicts with Installation"));
}
