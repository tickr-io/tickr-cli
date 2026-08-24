use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use tickr_proto::installation::installation_bootstrap::Variant;
use tickr_proto::installation::{
    AuthenticationMode, ControlPlaneEndpoints, DisabledBootstrap, FormationProfile,
    InstallationBootstrap, TenantTier, TickrLiteCompatibility,
    INSTALLATION_BOOTSTRAP_SCHEMA_VERSION,
};
use tickr_proto::TenantId;

pub struct DisabledInstallation {
    home: PathBuf,
    config_home: PathBuf,
    data_home: PathBuf,
    tenant_slug: String,
}

impl DisabledInstallation {
    pub fn create(root: &Path, tenant_slug: &str) -> Self {
        // Keep the selected data root short enough for root-local Unix sockets.
        let fixture_dir = root.join("f");
        let home = root.join("h");
        let config_home = root.join("c");
        let data_home = root.join("d");
        fs::create_dir_all(&fixture_dir).unwrap();
        fs::create_dir_all(&home).unwrap();

        let bootstrap = InstallationBootstrap {
            schema_version: INSTALLATION_BOOTSTRAP_SCHEMA_VERSION,
            tenant_slug: tenant_slug.to_owned(),
            tenant_id: TenantId::from_slug(tenant_slug).to_string(),
            tenant_tier: TenantTier::Development as i32,
            control_plane: Some(ControlPlaneEndpoints {
                http: "http://127.0.0.1:1".to_owned(),
                relay: "http://127.0.0.1:1".to_owned(),
            }),
            formation_profile: FormationProfile::LiteLocal as i32,
            compatibility: Some(TickrLiteCompatibility {
                version_requirement: format!(">={},<0.2.0", env!("CARGO_PKG_VERSION")),
            }),
            authentication: AuthenticationMode::None as i32,
            bootstrap_expires_at: None,
            variant: Some(Variant::Disabled(DisabledBootstrap {})),
        };
        let fixture = fixture_dir.join("bootstrap.json");
        fs::write(&fixture, serde_json::to_vec_pretty(&bootstrap).unwrap()).unwrap();

        let installation = Self {
            home,
            config_home,
            data_home,
            tenant_slug: tenant_slug.to_owned(),
        };
        let mut command = Command::new(env!("CARGO_BIN_EXE_tickr-cli"));
        command.args(["setup", "--from"]).arg(&fixture);
        installation.configure(&mut command);
        let output = command
            .output()
            .expect("install disabled test Installation");
        assert!(
            output.status.success(),
            "Installation setup failed: {}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr),
        );
        installation
    }

    pub fn configure<'a>(&self, command: &'a mut Command) -> &'a mut Command {
        command
            .env("HOME", &self.home)
            .env("XDG_CONFIG_HOME", &self.config_home)
            .env("XDG_DATA_HOME", &self.data_home)
            .env("TICKR_HOME", env!("CARGO_MANIFEST_DIR"))
            .env("TICKR_ALLOW_INSECURE_CONTROL_PLANE_LOOPBACK", "true")
            .env_remove("TICKR_CONTROL_PLANE_BEARER_TOKEN")
    }

    pub fn data_dir(&self) -> PathBuf {
        self.data_home
            .join("tickr/installations")
            .join(&self.tenant_slug)
    }
}
