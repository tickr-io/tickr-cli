use std::env;
use std::ffi::CString;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tickr_proto::installation::{
    is_safe_tenant_slug, BootstrapAccessMode, InstallationBootstrap, GUEST_DRAIN_DEADLINE_ENV,
    GUEST_EXPIRY_OPERATION_ID_ENV, GUEST_LEASE_DEADLINE_ENV, GUEST_LEASE_ID_ENV,
};
use tickr_proto::TenantId;
use uuid::{Uuid, Variant as UuidVariant, Version as UuidVersion};

use reqwest::Url;

const DEFAULT_INSTALLATION_FILE: &str = "default-installation";
const TOKEN_ENV: &str = "TICKR_CONTROL_PLANE_BEARER_TOKEN";
const PENDING_GUEST_BOOTSTRAP_RECEIPT_FILE: &str = "pending-guest-bootstrap-receipt";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InstallationAuthenticationMode {
    Required,
    Disabled,
}

impl InstallationAuthenticationMode {
    pub const DISABLED_WARNING: &'static str = "WARNING: installation authentication is disabled; authentication-disabled requests do not prove caller ownership.";

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Required => "required",
            Self::Disabled => "disabled",
        }
    }

    pub const fn disabled_warning(self) -> Option<&'static str> {
        match self {
            Self::Required => None,
            Self::Disabled => Some(Self::DISABLED_WARNING),
        }
    }
}

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
struct StoredCredential {
    credential: String,
}

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
struct StoredGuestLease {
    lease_id: String,
    expires_at: String,
    drain_deadline: String,
    expiry_operation_id: String,
}

/// Durable, release-independent configuration for one exact Tenant slug.
///
/// This type deliberately has no `Debug` implementation because it contains a
/// one-time credential after setup persists it for authenticated clients.
#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
pub struct Installation {
    tenant_slug: String,
    control_plane_http_url: String,
    control_plane_relay_url: String,
    credential: Option<StoredCredential>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    guest_lease: Option<StoredGuestLease>,
}

impl Installation {
    pub fn from_bootstrap(bootstrap: InstallationBootstrap, now: DateTime<Utc>) -> Result<Self> {
        bootstrap
            .validate_at(now)
            .context("validating InstallationBootstrap")?;

        let mode = bootstrap.access_mode();
        let credential = bootstrap
            .credential
            .map(|credential| StoredCredential { credential });
        let guest_lease = bootstrap.guest_lease.map(|lease| StoredGuestLease {
            lease_id: lease.lease_id,
            expires_at: lease.expires_at,
            drain_deadline: lease.drain_deadline,
            expiry_operation_id: lease.expiry_operation_id,
        });
        let installation = Self {
            tenant_slug: bootstrap.tenant_slug,
            control_plane_http_url: bootstrap.control_plane_http_endpoint,
            control_plane_relay_url: bootstrap.control_plane_relay_endpoint,
            credential,
            guest_lease,
        };
        installation.validate()?;
        if installation.authentication_mode()
            != match mode {
                BootstrapAccessMode::Required | BootstrapAccessMode::Guest => {
                    InstallationAuthenticationMode::Required
                }
                BootstrapAccessMode::Disabled => InstallationAuthenticationMode::Disabled,
            }
        {
            bail!("InstallationBootstrap access mode is inconsistent");
        }
        Ok(installation)
    }

    pub fn tenant_slug(&self) -> &str {
        &self.tenant_slug
    }

    pub fn tenant_id(&self) -> TenantId {
        TenantId::from_slug(&self.tenant_slug)
    }

    pub fn authentication_mode(&self) -> InstallationAuthenticationMode {
        if self.credential.is_some() {
            InstallationAuthenticationMode::Required
        } else {
            InstallationAuthenticationMode::Disabled
        }
    }

    pub fn credential(&self) -> Option<&str> {
        self.credential
            .as_ref()
            .map(|credential| credential.credential.as_str())
    }

    pub fn guest_lease_deadline(&self) -> Option<&str> {
        self.guest_lease
            .as_ref()
            .map(|lease| lease.expires_at.as_str())
    }

    pub fn guest_drain_deadline(&self) -> Option<&str> {
        self.guest_lease
            .as_ref()
            .map(|lease| lease.drain_deadline.as_str())
    }

    pub fn guest_expiry_operation_id(&self) -> Option<&str> {
        self.guest_lease
            .as_ref()
            .map(|lease| lease.expiry_operation_id.as_str())
    }

    pub fn replacement_from_bootstrap(
        &self,
        bootstrap: InstallationBootstrap,
        now: DateTime<Utc>,
    ) -> Result<Self> {
        let replacement = Self::from_bootstrap(bootstrap, now)
            .context("validating replacement InstallationBootstrap")?;
        if self.authentication_mode() != InstallationAuthenticationMode::Required {
            bail!("authentication-disabled Installations cannot rotate credentials");
        }
        if self.tenant_slug != replacement.tenant_slug
            || self.control_plane_http_url != replacement.control_plane_http_url
            || self.control_plane_relay_url != replacement.control_plane_relay_url
            || self.guest_lease.is_some()
            || replacement.guest_lease.is_some()
        {
            bail!("replacement InstallationBootstrap metadata does not match the selected Installation");
        }
        let current = self
            .credential()
            .context("selected required Installation has no credential")?;
        let next = replacement
            .credential()
            .context("replacement InstallationBootstrap has no credential")?;
        if next == current {
            bail!("replacement InstallationBootstrap reused the predecessor credential");
        }
        Ok(replacement)
    }

    fn validate(&self) -> Result<()> {
        if !is_safe_tenant_slug(&self.tenant_slug) {
            bail!("Installation has unsafe Tenant slug");
        }
        match (self.credential.as_ref(), self.guest_lease.as_ref()) {
            (Some(_), None) | (None, None) => {}
            (Some(_), Some(lease)) => validate_stored_guest_lease(lease)?,
            (None, Some(_)) => bail!("Guest Installation has no credential"),
        }
        validate_control_plane_endpoint(&self.control_plane_http_url, "HTTP")?;
        validate_control_plane_endpoint(&self.control_plane_relay_url, "relay")?;
        Ok(())
    }

    fn apply_identity_environment(&self) -> Result<()> {
        self.validate()?;
        for (name, value) in [
            ("TICKR_TENANT_SLUG", self.tenant_slug.clone()),
            ("TICKR_TENANT_ID", self.tenant_id().to_string()),
            ("TICKR_CTRL_HTTP_URL", self.control_plane_http_url.clone()),
            ("TICKR_CTRL_RELAY_URL", self.control_plane_relay_url.clone()),
        ] {
            env::set_var(name, value);
        }

        // Only protected HTTP and Conductor-relay clients consume this
        // secret-bearing variable. Disabled Installations remove inherited
        // caller state rather than projecting an empty bearer.
        env::remove_var(TOKEN_ENV);
        if let Some(credential) = self.credential() {
            env::set_var(TOKEN_ENV, credential);
        }
        Ok(())
    }

    pub fn apply_to_distributed_environment(&self) -> Result<()> {
        self.apply_identity_environment()?;
        for name in [
            GUEST_LEASE_ID_ENV,
            GUEST_LEASE_DEADLINE_ENV,
            GUEST_DRAIN_DEADLINE_ENV,
            GUEST_EXPIRY_OPERATION_ID_ENV,
        ] {
            env::remove_var(name);
        }
        Ok(())
    }

    pub fn apply_to_environment(&self, data_dir: &Path, release_home: Option<&Path>) -> Result<()> {
        self.validate()?;
        if !data_dir.is_absolute() {
            bail!("Installation data directory must be absolute");
        }
        self.apply_identity_environment()?;

        let sqlite_path = data_dir.join("tickr.db");
        for (name, value) in [
            ("TICKR_STATE_DIR", data_dir.as_os_str().to_owned()),
            ("TICKR_SQL_BACKEND", "sqlite".into()),
            ("TICKR_SQL_TOPOLOGY", "single-node".into()),
            (
                "TICKR_CONDUCTOR_SQLITE_URL",
                format!("sqlite://{}", sqlite_path.display()).into(),
            ),
            (
                "TICKR_API_BIND_ADDR",
                env::var_os("TICKR_API_BIND_ADDR").unwrap_or_else(|| "127.0.0.1:3000".into()),
            ),
            (
                "TICKR_API_URL",
                env::var_os("TICKR_API_URL").unwrap_or_else(|| "http://127.0.0.1:3000".into()),
            ),
        ] {
            env::set_var(name, value);
        }

        for name in [
            GUEST_LEASE_ID_ENV,
            GUEST_LEASE_DEADLINE_ENV,
            GUEST_DRAIN_DEADLINE_ENV,
            GUEST_EXPIRY_OPERATION_ID_ENV,
        ] {
            env::remove_var(name);
        }
        if let Some(lease) = self.guest_lease.as_ref() {
            env::set_var(GUEST_LEASE_ID_ENV, &lease.lease_id);
            env::set_var(GUEST_LEASE_DEADLINE_ENV, &lease.expires_at);
            env::set_var(GUEST_DRAIN_DEADLINE_ENV, &lease.drain_deadline);
            env::set_var(GUEST_EXPIRY_OPERATION_ID_ENV, &lease.expiry_operation_id);
        }

        if let Some(release_home) = release_home {
            env::set_var("TICKR_HOME", release_home);
            env::set_var("TICKR_DSL_PATHS", release_home.join("dsl"));
            let current_path = env::var_os("PATH").unwrap_or_default();
            let mut search_path = env::split_paths(&current_path)
                .filter(|path| path != release_home)
                .collect::<Vec<_>>();
            search_path.insert(0, release_home.to_owned());
            env::set_var(
                "PATH",
                env::join_paths(search_path)
                    .context("constructing Tickr executable search path")?,
            );
        }
        Ok(())
    }
}

fn validate_stored_guest_lease(lease: &StoredGuestLease) -> Result<()> {
    if Uuid::parse_str(&lease.lease_id).is_err()
        || Uuid::parse_str(&lease.expiry_operation_id).is_err()
    {
        bail!("Installation has invalid Guest lifecycle identity");
    }
    let lease_deadline = lease
        .expires_at
        .parse::<DateTime<Utc>>()
        .context("Installation has invalid Guest lease deadline")?;
    let drain_deadline = lease
        .drain_deadline
        .parse::<DateTime<Utc>>()
        .context("Installation has invalid Guest drain deadline")?;
    if drain_deadline - lease_deadline != chrono::Duration::minutes(5) {
        bail!("Installation has invalid Guest lifecycle ordering");
    }
    Ok(())
}

fn validate_control_plane_endpoint(value: &str, kind: &str) -> Result<()> {
    let endpoint = Url::parse(value)
        .with_context(|| format!("Installation has malformed Control-plane {kind} endpoint"))?;
    if !matches!(endpoint.scheme(), "http" | "https") || endpoint.host_str().is_none() {
        bail!("Installation has malformed Control-plane {kind} endpoint");
    }
    Ok(())
}

pub struct ResolvedInstallation {
    installation: Installation,
    config_path: PathBuf,
    data_dir: PathBuf,
}

impl ResolvedInstallation {
    pub fn installation(&self) -> &Installation {
        &self.installation
    }

    pub fn config_path(&self) -> &Path {
        &self.config_path
    }

    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    pub fn apply_to_environment(&self, release_home: Option<&Path>) -> Result<()> {
        self.installation
            .apply_to_environment(&self.data_dir, release_home)
    }

    pub fn apply_to_distributed_environment(&self) -> Result<()> {
        self.installation.apply_to_distributed_environment()
    }
}

pub struct InstallationStore {
    config_root: PathBuf,
    data_root: PathBuf,
}

impl InstallationStore {
    pub fn from_environment() -> Result<Self> {
        Ok(Self {
            config_root: xdg_home("XDG_CONFIG_HOME", ".config")?.join("tickr"),
            data_root: xdg_home("XDG_DATA_HOME", ".local/share")?.join("tickr"),
        })
    }

    pub(crate) fn pending_guest_bootstrap_receipt(&self) -> Result<String> {
        let path = self.config_root.join(PENDING_GUEST_BOOTSTRAP_RECEIPT_FILE);
        if let Some(receipt) = read_pending_guest_receipt(&path)? {
            return Ok(receipt);
        }

        ensure_private_directory(&self.config_root)?;
        let receipt = Uuid::new_v4().hyphenated().to_string();
        match write_new_bytes(&path, format!("{receipt}\n").as_bytes()) {
            Ok(()) => {
                sync_directory(&self.config_root)?;
                Ok(receipt)
            }
            Err(error) if path_exists(&path)? => read_pending_guest_receipt(&path)?.ok_or(error),
            Err(error) => Err(error),
        }
    }

    pub(crate) fn clear_pending_guest_bootstrap_receipt(&self, expected: &str) -> Result<()> {
        let path = self.config_root.join(PENDING_GUEST_BOOTSTRAP_RECEIPT_FILE);
        let stored = read_pending_guest_receipt(&path)?
            .context("pending Guest bootstrap receipt disappeared before local commit")?;
        if stored != expected {
            bail!("pending Guest bootstrap receipt changed before local commit");
        }
        fs::remove_file(&path).with_context(|| {
            format!(
                "removing pending Guest bootstrap receipt {}",
                path.display()
            )
        })?;
        sync_directory(&self.config_root)
    }

    pub fn create(&self, installation: &Installation) -> Result<ResolvedInstallation> {
        installation.validate()?;
        let paths = self.paths(installation.tenant_slug());
        ensure_absent(&paths.config_dir, "Installation configuration")?;
        ensure_absent(&paths.data_dir, "Installation data")?;
        self.validate_existing_default()?;

        let config_parent = self.config_root.join("installations");
        let data_parent = self.data_root.join("installations");
        ensure_private_directory(&self.config_root)?;
        ensure_private_directory(&config_parent)?;
        ensure_private_directory(&self.data_root)?;
        ensure_private_directory(&data_parent)?;

        ensure_absent(&paths.config_dir, "Installation configuration")?;
        ensure_absent(&paths.data_dir, "Installation data")?;

        let suffix = format!("{}.{}", installation.tenant_slug(), std::process::id());
        let staged_config = config_parent.join(format!(".{suffix}.tmp"));
        let staged_data = data_parent.join(format!(".{suffix}.tmp"));
        ensure_absent(&staged_config, "temporary Installation configuration")?;
        ensure_absent(&staged_data, "temporary Installation data")?;

        let result = (|| -> Result<()> {
            create_private_directory(&staged_config)?;
            create_private_directory(&staged_data)?;
            write_new_json(&staged_config.join("config.json"), installation)?;
            sync_directory(&staged_config)?;
            sync_directory(&staged_data)?;

            rename_directory_without_replacement(&staged_data, &paths.data_dir).with_context(
                || {
                    format!(
                        "installing Installation data directory {}",
                        paths.data_dir.display()
                    )
                },
            )?;
            if let Err(error) =
                rename_directory_without_replacement(&staged_config, &paths.config_dir)
            {
                let _ = fs::remove_dir(&paths.data_dir);
                return Err(error).with_context(|| {
                    format!(
                        "installing Installation configuration directory {}",
                        paths.config_dir.display()
                    )
                });
            }
            let durability =
                sync_directory(&config_parent).and_then(|()| sync_directory(&data_parent));
            if let Err(error) = durability {
                let _ = fs::remove_dir_all(&paths.config_dir);
                let _ = fs::remove_dir_all(&paths.data_dir);
                return Err(error);
            }

            if let Err(error) = self.ensure_first_default(installation.tenant_slug()) {
                let _ = fs::remove_dir_all(&paths.config_dir);
                let _ = fs::remove_dir_all(&paths.data_dir);
                return Err(error);
            }
            Ok(())
        })();

        if result.is_err() {
            let _ = fs::remove_dir_all(&staged_config);
            let _ = fs::remove_dir_all(&staged_data);
        }
        result?;

        Ok(ResolvedInstallation {
            installation: installation.clone(),
            config_path: paths.config_dir.join("config.json"),
            data_dir: paths.data_dir,
        })
    }

    pub fn create_and_select(&self, installation: &Installation) -> Result<ResolvedInstallation> {
        let previous = self.read_default_selector()?;
        let created = self.create(installation)?;
        let Some(previous) = previous else {
            return Ok(created);
        };

        match self.select_default(installation.tenant_slug()) {
            Ok(selected) => Ok(selected),
            Err(selection_error) => {
                let current = self.read_default_selector();
                let selection_is_restored = match current {
                    Ok(Some(current)) if current == previous => true,
                    Ok(_) => self.select_default(&previous).is_ok(),
                    Err(_) => false,
                };
                if !selection_is_restored {
                    return Err(selection_error).context(
                        "selecting new Installation failed and prior selection could not be restored",
                    );
                }

                let paths = self.paths(installation.tenant_slug());
                let _ = fs::remove_dir_all(&paths.config_dir);
                let _ = fs::remove_dir_all(&paths.data_dir);
                let _ = sync_directory(&self.config_root.join("installations"));
                let _ = sync_directory(&self.data_root.join("installations"));
                Err(selection_error).context("selecting new Installation")
            }
        }
    }

    pub fn resolve(&self, invocation_override: Option<&str>) -> Result<ResolvedInstallation> {
        let tenant_slug = match invocation_override {
            Some(tenant_slug) => tenant_slug.to_owned(),
            None => self
                .read_default_selector()?
                .context("no Installation is selected; run `tickr-cli setup` first")?,
        };
        self.load_named(&tenant_slug)
    }

    pub fn resolve_default_if_present(&self) -> Result<Option<ResolvedInstallation>> {
        self.read_default_selector()?
            .map(|tenant_slug| self.load_named(&tenant_slug))
            .transpose()
    }

    pub fn replace_credential(
        &self,
        selected: &ResolvedInstallation,
        replacement: &Installation,
    ) -> Result<ResolvedInstallation> {
        replacement.validate()?;
        if selected.installation.tenant_slug() != replacement.tenant_slug() {
            bail!("replacement does not target the selected Installation");
        }
        let current = self.load_named(replacement.tenant_slug())?;
        if current.installation != selected.installation {
            bail!("selected Installation changed before credential replacement");
        }

        let temporary = current
            .config_path
            .with_file_name(format!(".config.json.tmp.{}", std::process::id()));
        ensure_absent(&temporary, "temporary Installation credential replacement")?;
        let result = (|| -> Result<()> {
            write_new_json(&temporary, replacement)?;
            sync_directory(
                current
                    .config_path
                    .parent()
                    .context("Installation configuration has no parent directory")?,
            )?;
            fs::rename(&temporary, &current.config_path).with_context(|| {
                format!(
                    "atomically replacing Installation credential {}",
                    current.config_path.display()
                )
            })?;
            sync_directory(
                current
                    .config_path
                    .parent()
                    .context("Installation configuration has no parent directory")?,
            )
        })();
        if result.is_err() {
            let _ = fs::remove_file(&temporary);
        }
        result?;
        self.load_named(replacement.tenant_slug())
    }

    pub fn select_default(&self, tenant_slug: &str) -> Result<ResolvedInstallation> {
        let installation = self.load_named(tenant_slug)?;
        let path = self.default_path();
        let temporary = self.config_root.join(format!(
            ".{DEFAULT_INSTALLATION_FILE}.tmp.{}",
            std::process::id()
        ));
        ensure_absent(&temporary, "temporary default Installation")?;
        let result = (|| -> Result<()> {
            write_new_bytes(&temporary, format!("{tenant_slug}\n").as_bytes())?;
            fs::rename(&temporary, &path)
                .with_context(|| format!("atomically selecting Installation `{tenant_slug}`"))?;
            sync_directory(&self.config_root)
        })();
        if result.is_err() {
            let _ = fs::remove_file(&temporary);
        }
        result?;
        Ok(installation)
    }

    fn load_named(&self, tenant_slug: &str) -> Result<ResolvedInstallation> {
        if !is_safe_tenant_slug(tenant_slug) {
            bail!("Installation selector must be one exact safe Tenant slug");
        }
        let paths = self.paths(tenant_slug);
        if !path_exists(&paths.config_dir)? || !path_exists(&paths.data_dir)? {
            bail!("Installation `{tenant_slug}` is unknown");
        }
        require_private_directory(&paths.config_dir)?;
        require_private_directory(&paths.data_dir)?;
        let config_path = paths.config_dir.join("config.json");
        let installation: Installation = read_private_json(&config_path)?
            .with_context(|| format!("Installation `{tenant_slug}` has no configuration"))?;
        installation.validate()?;
        if installation.tenant_slug() != tenant_slug {
            bail!("Installation does not match its exact Tenant slug path");
        }
        Ok(ResolvedInstallation {
            installation,
            config_path,
            data_dir: paths.data_dir,
        })
    }

    fn paths(&self, tenant_slug: &str) -> InstallationPaths {
        InstallationPaths {
            config_dir: self.config_root.join("installations").join(tenant_slug),
            data_dir: self.data_root.join("installations").join(tenant_slug),
        }
    }

    fn default_path(&self) -> PathBuf {
        self.config_root.join(DEFAULT_INSTALLATION_FILE)
    }

    fn read_default_selector(&self) -> Result<Option<String>> {
        let path = self.default_path();
        let Some(value) = read_private_text(&path)? else {
            return Ok(None);
        };
        let Some(tenant_slug) = value.strip_suffix('\n') else {
            bail!("default Installation {} is malformed", path.display());
        };
        if tenant_slug.contains('\n') || !is_safe_tenant_slug(tenant_slug) {
            bail!(
                "default Installation {} contains an invalid Tenant slug",
                path.display()
            );
        }
        Ok(Some(tenant_slug.to_owned()))
    }

    fn validate_existing_default(&self) -> Result<()> {
        self.read_default_selector().map(|_| ())
    }

    fn ensure_first_default(&self, tenant_slug: &str) -> Result<()> {
        let path = self.default_path();
        if path_exists(&path)? {
            self.validate_existing_default()?;
            return Ok(());
        }
        let temporary = self.config_root.join(format!(
            ".{DEFAULT_INSTALLATION_FILE}.tmp.{}",
            std::process::id()
        ));
        ensure_absent(&temporary, "temporary default Installation")?;
        write_new_bytes(&temporary, format!("{tenant_slug}\n").as_bytes())?;
        match fs::hard_link(&temporary, &path) {
            Ok(()) => {
                fs::remove_file(&temporary).with_context(|| {
                    format!(
                        "removing temporary default Installation {}",
                        temporary.display()
                    )
                })?;
                if let Err(error) = sync_directory(&self.config_root) {
                    let _ = fs::remove_file(&path);
                    let _ = sync_directory(&self.config_root);
                    return Err(error);
                }
                Ok(())
            }
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                let _ = fs::remove_file(&temporary);
                self.validate_existing_default()
            }
            Err(error) => {
                let _ = fs::remove_file(&temporary);
                Err(error)
                    .with_context(|| format!("installing default Installation {}", path.display()))
            }
        }
    }
}

struct InstallationPaths {
    config_dir: PathBuf,
    data_dir: PathBuf,
}

fn xdg_home(variable: &str, fallback: &str) -> Result<PathBuf> {
    if let Some(path) = env::var_os(variable).map(PathBuf::from) {
        if path.is_absolute() {
            return Ok(path);
        }
    }
    let home = env::var_os("HOME")
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
        .context("HOME must name an absolute directory when an XDG home is unavailable")?;
    Ok(home.join(fallback))
}

fn path_exists(path: &Path) -> io::Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

fn ensure_absent(path: &Path, kind: &str) -> Result<()> {
    if path_exists(path).with_context(|| format!("inspecting {kind} {}", path.display()))? {
        bail!("{kind} already exists: {}", path.display());
    }
    Ok(())
}

fn ensure_private_directory(path: &Path) -> Result<()> {
    fs::create_dir_all(path)
        .with_context(|| format!("creating private directory {}", path.display()))?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o700))
        .with_context(|| format!("restricting private directory {}", path.display()))
}

fn create_private_directory(path: &Path) -> Result<()> {
    fs::create_dir(path)
        .with_context(|| format!("creating private directory {}", path.display()))?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o700))
        .with_context(|| format!("restricting private directory {}", path.display()))
}

fn require_private_directory(path: &Path) -> Result<()> {
    let metadata = fs::metadata(path)
        .with_context(|| format!("opening private Installation directory {}", path.display()))?;
    if !metadata.is_dir() || metadata.permissions().mode() & 0o077 != 0 {
        bail!("Installation directory must be private: {}", path.display());
    }
    Ok(())
}

fn write_new_json(path: &Path, value: &impl Serialize) -> Result<()> {
    let mut bytes =
        serde_json::to_vec_pretty(value).context("serializing Installation configuration")?;
    bytes.push(b'\n');
    write_new_bytes(path, &bytes)
}

fn write_new_bytes(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .with_context(|| format!("creating private file {}", path.display()))?;
    file.write_all(bytes)
        .with_context(|| format!("writing private file {}", path.display()))?;
    file.sync_all()
        .with_context(|| format!("syncing private file {}", path.display()))
}

fn read_pending_guest_receipt(path: &Path) -> Result<Option<String>> {
    let Some(value) = read_private_text(path)? else {
        return Ok(None);
    };
    let Some(receipt) = value.strip_suffix('\n') else {
        bail!("pending Guest bootstrap receipt is malformed");
    };
    let parsed =
        Uuid::parse_str(receipt).context("pending Guest bootstrap receipt is malformed")?;
    if receipt.contains('\n')
        || parsed.get_version() != Some(UuidVersion::Random)
        || parsed.get_variant() != UuidVariant::RFC4122
        || parsed.hyphenated().to_string() != receipt
    {
        bail!("pending Guest bootstrap receipt is malformed");
    }
    Ok(Some(receipt.to_owned()))
}

fn read_private_text(path: &Path) -> Result<Option<String>> {
    read_private(path, |file| {
        let mut value = String::new();
        file.read_to_string(&mut value)?;
        Ok(value)
    })
}

fn read_private_json<T: for<'de> Deserialize<'de>>(path: &Path) -> Result<Option<T>> {
    read_private(path, |file| {
        serde_json::from_reader(file).map_err(io::Error::other)
    })
}

fn read_private<T>(
    path: &Path,
    read: impl FnOnce(&mut File) -> io::Result<T>,
) -> Result<Option<T>> {
    let mut file = match File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => {
            return Err(error).with_context(|| format!("opening private file {}", path.display()))
        }
    };
    let metadata = file
        .metadata()
        .with_context(|| format!("inspecting private file {}", path.display()))?;
    if !metadata.is_file() || metadata.permissions().mode() & 0o077 != 0 {
        bail!("Installation file must be private: {}", path.display());
    }
    read(&mut file)
        .with_context(|| format!("reading private file {}", path.display()))
        .map(Some)
}

fn sync_directory(path: &Path) -> Result<()> {
    File::open(path)
        .and_then(|directory| directory.sync_all())
        .with_context(|| format!("syncing directory {}", path.display()))
}

#[cfg(target_os = "linux")]
fn rename_directory_without_replacement(source: &Path, destination: &Path) -> io::Result<()> {
    let source = CString::new(source.as_os_str().as_bytes())?;
    let destination = CString::new(destination.as_os_str().as_bytes())?;
    let result = unsafe {
        libc::renameat2(
            libc::AT_FDCWD,
            source.as_ptr(),
            libc::AT_FDCWD,
            destination.as_ptr(),
            libc::RENAME_NOREPLACE,
        )
    };
    if result == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(target_os = "macos")]
fn rename_directory_without_replacement(source: &Path, destination: &Path) -> io::Result<()> {
    let source = CString::new(source.as_os_str().as_bytes())?;
    let destination = CString::new(destination.as_os_str().as_bytes())?;
    let result =
        unsafe { libc::renamex_np(source.as_ptr(), destination.as_ptr(), libc::RENAME_EXCL) };
    if result == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn rename_directory_without_replacement(_source: &Path, _destination: &Path) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "atomic no-replace directory installation is unsupported on this platform",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    fn store(root: &Path) -> InstallationStore {
        InstallationStore {
            config_root: root.join("config"),
            data_root: root.join("data"),
        }
    }

    #[test]
    fn pending_guest_receipt_is_private_stable_and_removed_only_after_matching_commit() {
        let temporary = tempdir().unwrap();
        let store = store(temporary.path());
        let first = store.pending_guest_bootstrap_receipt().unwrap();
        let second = store.pending_guest_bootstrap_receipt().unwrap();
        assert_eq!(first, second);
        assert_eq!(
            Uuid::parse_str(&first).unwrap().get_version(),
            Some(UuidVersion::Random)
        );

        let path = store.config_root.join(PENDING_GUEST_BOOTSTRAP_RECEIPT_FILE);
        assert_eq!(fs::metadata(&path).unwrap().permissions().mode() & 0o077, 0);
        assert!(store
            .clear_pending_guest_bootstrap_receipt(&Uuid::new_v4().to_string())
            .is_err());
        assert!(path.exists());
        store.clear_pending_guest_bootstrap_receipt(&first).unwrap();
        assert!(!path.exists());

        let replacement = store.pending_guest_bootstrap_receipt().unwrap();
        assert_ne!(replacement, first);
    }

    #[test]
    fn malformed_pending_receipt_fails_closed() {
        let temporary = tempdir().unwrap();
        let store = store(temporary.path());
        ensure_private_directory(&store.config_root).unwrap();
        write_new_bytes(
            &store.config_root.join(PENDING_GUEST_BOOTSTRAP_RECEIPT_FILE),
            b"not-a-receipt\n",
        )
        .unwrap();
        assert!(store.pending_guest_bootstrap_receipt().is_err());
    }
}
