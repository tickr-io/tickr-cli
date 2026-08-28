use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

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

        let bootstrap = tickr_proto::installation::InstallationBootstrap {
            tenant_slug: tenant_slug.to_owned(),
            control_plane_http_endpoint: "http://127.0.0.1:1".to_owned(),
            control_plane_relay_endpoint: "http://127.0.0.1:1".to_owned(),
            credential: None,
            guest_lease: None,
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
