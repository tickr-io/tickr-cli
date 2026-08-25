use anyhow::{bail, Result};
use reqwest::header::{HeaderName, HeaderValue, AUTHORIZATION};
use reqwest::{RequestBuilder, Url};
use std::fmt;
use std::net::IpAddr;
use std::time::Duration;
use tickr_proto::installation::{is_safe_tenant_slug, FORMATION_PROFILE_ENV};
use tickr_proto::TenantId;
use tonic::metadata::{Ascii, MetadataValue};

pub const CONTROL_PLANE_BEARER_TOKEN_ENV: &str = "TICKR_CONTROL_PLANE_BEARER_TOKEN";
pub const ALLOW_INSECURE_CONTROL_PLANE_LOOPBACK_ENV: &str =
    "TICKR_ALLOW_INSECURE_CONTROL_PLANE_LOOPBACK";
const TENANT_ID_ENV: &str = "TICKR_TENANT_ID";
const TENANT_SLUG_HEADER: HeaderName = HeaderName::from_static("x-tickr-tenant-slug");
const TENANT_ID_HEADER: HeaderName = HeaderName::from_static("x-tickr-tenant-id");
pub const RELAY_KEEPALIVE_INTERVAL_SECONDS_ENV: &str = "TICKR_RELAY_KEEPALIVE_INTERVAL_SECONDS";
pub const RELAY_KEEPALIVE_TIMEOUT_SECONDS_ENV: &str = "TICKR_RELAY_KEEPALIVE_TIMEOUT_SECONDS";
pub const RELAY_MAX_HALF_OPEN_SECONDS_ENV: &str = "TICKR_RELAY_MAX_HALF_OPEN_SECONDS";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RelayKeepaliveConfig {
    interval: Duration,
    timeout: Duration,
    maximum_half_open: Duration,
}

impl RelayKeepaliveConfig {
    fn from_values(
        interval: Option<&str>,
        timeout: Option<&str>,
        maximum_half_open: Option<&str>,
    ) -> Result<Self, ControlPlaneConfigError> {
        fn positive(value: Option<&str>) -> Result<u64, ControlPlaneConfigError> {
            value
                .ok_or(ControlPlaneConfigError::InvalidRelayKeepaliveConfiguration)?
                .parse::<u64>()
                .ok()
                .filter(|value| *value > 0)
                .ok_or(ControlPlaneConfigError::InvalidRelayKeepaliveConfiguration)
        }

        let interval = positive(interval)?;
        let timeout = positive(timeout)?;
        let maximum_half_open = positive(maximum_half_open)?;
        let derived = interval
            .checked_add(timeout)
            .ok_or(ControlPlaneConfigError::InvalidRelayKeepaliveConfiguration)?;
        if timeout > interval || maximum_half_open != derived {
            return Err(ControlPlaneConfigError::InvalidRelayKeepaliveConfiguration);
        }
        Ok(Self {
            interval: Duration::from_secs(interval),
            timeout: Duration::from_secs(timeout),
            maximum_half_open: Duration::from_secs(maximum_half_open),
        })
    }

    pub(crate) const fn interval(self) -> Duration {
        self.interval
    }

    pub(crate) const fn timeout(self) -> Duration {
        self.timeout
    }

    pub(crate) const fn maximum_half_open(self) -> Duration {
        self.maximum_half_open
    }
}

#[derive(Debug, thiserror::Error, Clone, Copy, PartialEq, Eq)]
pub enum ControlPlaneConfigError {
    #[error(
        "TICKR_CONTROL_PLANE_BEARER_TOKEN is required when a Control-plane endpoint is configured"
    )]
    MissingBearerToken,
    #[error("TICKR_CONTROL_PLANE_BEARER_TOKEN must be a canonical 32-byte base64url token")]
    InvalidBearerToken,
    #[error("resolved Installation Tenant identity is missing")]
    MissingTenantIdentity,
    #[error("resolved Installation Tenant identity is invalid")]
    InvalidTenantIdentity,
    #[error("resolved Installation Tenant slug and TenantId are inconsistent")]
    InconsistentTenantIdentity,
    #[error("resolved Formation profile must be lite-local, all-nats, or all-redis")]
    InvalidFormationProfile,
    #[error("Control-plane endpoint is invalid")]
    InvalidEndpoint,
    #[error(
        "Control-plane endpoint must use verified HTTPS, except explicitly enabled loopback HTTP"
    )]
    InsecureEndpoint,
    #[error("relay keepalive requires explicit positive interval/timeout and maximum half-open equal to their sum, with timeout no greater than interval")]
    InvalidRelayKeepaliveConfiguration,
}

/// Shared protected transport policy for Conductor HTTP subqueries.
///
/// Resolved required Installations attach a sensitive bearer value only through
/// [`Self::get`] or [`Self::post`]; authentication-disabled Installations attach
/// only their exact Tenant identity.
#[derive(Clone)]
pub(crate) struct ControlPlaneHttpClient {
    client: reqwest::Client,
    endpoint: Url,
    authorization: Option<HeaderValue>,
    tenant_slug: HeaderValue,
    tenant_id: HeaderValue,
}

impl fmt::Debug for ControlPlaneHttpClient {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ControlPlaneHttpClient")
            .field("endpoint", &self.endpoint)
            .field("authorization", &"[REDACTED]")
            .finish()
    }
}

impl ControlPlaneHttpClient {
    pub(crate) fn from_env(
        control_plane_http_url: Option<String>,
    ) -> Result<Option<Self>, ControlPlaneConfigError> {
        let token = std::env::var(CONTROL_PLANE_BEARER_TOKEN_ENV).ok();
        let allow_insecure_loopback = std::env::var(ALLOW_INSECURE_CONTROL_PLANE_LOOPBACK_ENV).ok();
        let tenant_slug = std::env::var(tickr_proto::tenant::TENANT_SLUG_ENV).ok();
        let tenant_id = std::env::var(TENANT_ID_ENV).ok();
        Self::from_environment_values(
            control_plane_http_url.as_deref(),
            token.as_deref(),
            allow_insecure_loopback.as_deref(),
            tenant_slug.as_deref(),
            tenant_id.as_deref(),
        )
    }

    pub(crate) fn new(
        control_plane_http_url: &str,
        bearer_token: &str,
        allow_insecure_loopback: bool,
    ) -> Result<Self, ControlPlaneConfigError> {
        let tenant_slug = TenantId::slug_from_env();
        let tenant_id = TenantId::from_slug(&tenant_slug).to_string();
        Self::from_environment_values(
            Some(control_plane_http_url),
            Some(bearer_token),
            allow_insecure_loopback.then_some("true"),
            Some(&tenant_slug),
            Some(&tenant_id),
        )?
        .ok_or(ControlPlaneConfigError::InvalidEndpoint)
    }

    #[cfg(test)]
    pub(crate) fn from_values(
        control_plane_http_url: Option<&str>,
        bearer_token: Option<&str>,
        allow_insecure_loopback: Option<&str>,
    ) -> Result<Option<Self>, ControlPlaneConfigError> {
        let Some(_) = control_plane_http_url else {
            return Ok(None);
        };
        let tenant_slug = TenantId::slug_from_env();
        let tenant_id = TenantId::from_slug(&tenant_slug).to_string();
        Self::from_environment_values(
            control_plane_http_url,
            bearer_token,
            allow_insecure_loopback,
            Some(&tenant_slug),
            Some(&tenant_id),
        )
    }

    fn from_environment_values(
        control_plane_http_url: Option<&str>,
        bearer_token: Option<&str>,
        allow_insecure_loopback: Option<&str>,
        tenant_slug: Option<&str>,
        tenant_id: Option<&str>,
    ) -> Result<Option<Self>, ControlPlaneConfigError> {
        let Some(endpoint) = control_plane_http_url else {
            return Ok(None);
        };
        let authorization = match bearer_token {
            Some(token) => Some(authorization_header(validated_bearer_token(Some(token))?)?),
            None => None,
        };
        let endpoint = validated_control_plane_endpoint(endpoint, allow_insecure_loopback)?;
        let (tenant_slug, tenant_id) = validated_tenant_identity(tenant_slug, tenant_id)?;
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|_| ControlPlaneConfigError::InvalidEndpoint)?;
        Ok(Some(Self {
            client,
            endpoint,
            authorization,
            tenant_slug,
            tenant_id,
        }))
    }

    #[cfg(test)]
    pub(crate) fn with_client(
        client: reqwest::Client,
        control_plane_http_url: &str,
        bearer_token: &str,
    ) -> Result<Self, ControlPlaneConfigError> {
        let endpoint = Url::parse(control_plane_http_url)
            .map_err(|_| ControlPlaneConfigError::InvalidEndpoint)?;
        let token = validated_bearer_token(Some(bearer_token))?;
        let tenant_slug = TenantId::slug_from_env();
        let tenant_id = TenantId::from_slug(&tenant_slug).to_string();
        let (tenant_slug, tenant_id) =
            validated_tenant_identity(Some(&tenant_slug), Some(&tenant_id))?;
        Ok(Self {
            client,
            endpoint,
            authorization: Some(authorization_header(token)?),
            tenant_slug,
            tenant_id,
        })
    }

    pub(crate) fn get(&self, path: &str) -> RequestBuilder {
        let url = format!(
            "{}/{}",
            self.endpoint.as_str().trim_end_matches('/'),
            path.trim_start_matches('/'),
        );
        let request = self
            .client
            .get(url)
            .header(TENANT_SLUG_HEADER, self.tenant_slug.clone())
            .header(TENANT_ID_HEADER, self.tenant_id.clone());
        match &self.authorization {
            Some(authorization) => request.header(AUTHORIZATION, authorization.clone()),
            None => request,
        }
    }
    pub(crate) fn post(&self, path: &str) -> RequestBuilder {
        let url = format!(
            "{}/{}",
            self.endpoint.as_str().trim_end_matches('/'),
            path.trim_start_matches('/'),
        );
        let request = self
            .client
            .post(url)
            .header(TENANT_SLUG_HEADER, self.tenant_slug.clone())
            .header(TENANT_ID_HEADER, self.tenant_id.clone());
        match &self.authorization {
            Some(authorization) => request.header(AUTHORIZATION, authorization.clone()),
            None => request,
        }
    }

    #[cfg(test)]
    pub(crate) fn authorization_is_sensitive(&self) -> bool {
        self.authorization
            .as_ref()
            .is_some_and(HeaderValue::is_sensitive)
    }
}

/// Transport policy for the Conductor's gRPC relay.
///
/// A resolved Installation supplies the exact Tenant identity and either one
/// sensitive bearer credential or authentication-disabled credential absence.
/// HTTPS uses tonic's standard Web-PKI roots and hostname verification;
/// plaintext is possible only for an explicitly enabled loopback endpoint.
#[derive(Clone)]
pub struct ControlPlaneRelayConfig {
    endpoint: Url,
    authorization: Option<MetadataValue<Ascii>>,
    tenant_slug: String,
    tenant_id: String,
    formation_profile: String,
    keepalive: RelayKeepaliveConfig,
}

impl fmt::Debug for ControlPlaneRelayConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ControlPlaneRelayConfig")
            .field("endpoint", &self.endpoint)
            .field("authorization", &"[REDACTED]")
            .field("formation_profile", &self.formation_profile)
            .finish_non_exhaustive()
    }
}

impl ControlPlaneRelayConfig {
    pub fn from_env() -> Result<Self, ControlPlaneConfigError> {
        let endpoint = tickr_proto::config::ctrl_relay_url();
        let token = std::env::var(CONTROL_PLANE_BEARER_TOKEN_ENV).ok();
        let allow_insecure_loopback = std::env::var(ALLOW_INSECURE_CONTROL_PLANE_LOOPBACK_ENV).ok();
        let tenant_slug = std::env::var(tickr_proto::tenant::TENANT_SLUG_ENV).ok();
        let tenant_id = std::env::var(TENANT_ID_ENV).ok();
        let formation_profile = std::env::var(FORMATION_PROFILE_ENV).ok();
        let keepalive = RelayKeepaliveConfig::from_values(
            std::env::var(RELAY_KEEPALIVE_INTERVAL_SECONDS_ENV)
                .ok()
                .as_deref(),
            std::env::var(RELAY_KEEPALIVE_TIMEOUT_SECONDS_ENV)
                .ok()
                .as_deref(),
            std::env::var(RELAY_MAX_HALF_OPEN_SECONDS_ENV)
                .ok()
                .as_deref(),
        )?;
        let mut config = Self::from_values(
            &endpoint,
            token.as_deref(),
            allow_insecure_loopback.as_deref(),
            tenant_slug.as_deref(),
            tenant_id.as_deref(),
            formation_profile.as_deref(),
        )?;
        config.keepalive = keepalive;
        Ok(config)
    }

    #[cfg(test)]
    pub fn new(
        endpoint: &str,
        bearer_token: &str,
        allow_insecure_loopback: bool,
    ) -> Result<Self, ControlPlaneConfigError> {
        let tenant_slug = "relay-test";
        let tenant_id = TenantId::from_slug(tenant_slug).to_string();
        Self::from_values(
            endpoint,
            Some(bearer_token),
            allow_insecure_loopback.then_some("true"),
            Some(tenant_slug),
            Some(&tenant_id),
            Some("all-nats"),
        )
    }

    fn from_values(
        endpoint: &str,
        bearer_token: Option<&str>,
        allow_insecure_loopback: Option<&str>,
        tenant_slug: Option<&str>,
        tenant_id: Option<&str>,
        formation_profile: Option<&str>,
    ) -> Result<Self, ControlPlaneConfigError> {
        let authorization = bearer_token
            .map(|token| validated_bearer_token(Some(token)))
            .transpose()?
            .map(|token| {
                let mut authorization = format!("Bearer {token}")
                    .parse::<MetadataValue<Ascii>>()
                    .map_err(|_| ControlPlaneConfigError::InvalidBearerToken)?;
                authorization.set_sensitive(true);
                Ok(authorization)
            })
            .transpose()?;
        let endpoint = validated_control_plane_endpoint(endpoint, allow_insecure_loopback)?;
        let (tenant_slug, tenant_id) = validated_tenant_identity(tenant_slug, tenant_id)?;
        let formation_profile = validated_formation_profile(formation_profile)?;
        Ok(Self {
            endpoint,
            authorization,
            tenant_slug: tenant_slug
                .to_str()
                .map_err(|_| ControlPlaneConfigError::InvalidTenantIdentity)?
                .to_owned(),
            tenant_id: tenant_id
                .to_str()
                .map_err(|_| ControlPlaneConfigError::InvalidTenantIdentity)?
                .to_owned(),
            formation_profile: formation_profile.to_owned(),
            keepalive: RelayKeepaliveConfig::from_values(Some("1"), Some("1"), Some("2"))
                .expect("test keepalive values are valid"),
        })
    }

    pub(crate) fn endpoint(&self) -> &str {
        self.endpoint.as_str()
    }

    pub(crate) fn authorization(&self) -> Option<MetadataValue<Ascii>> {
        self.authorization.clone()
    }

    pub(crate) fn tenant_slug(&self) -> &str {
        &self.tenant_slug
    }

    pub(crate) fn tenant_id(&self) -> &str {
        &self.tenant_id
    }
    pub(crate) fn formation_profile(&self) -> &str {
        &self.formation_profile
    }
    pub(crate) const fn keepalive(&self) -> RelayKeepaliveConfig {
        self.keepalive
    }

    pub(crate) fn uses_tls(&self) -> bool {
        self.endpoint.scheme() == "https"
    }

    #[cfg(test)]
    pub(crate) fn authorization_is_sensitive(&self) -> bool {
        self.authorization
            .as_ref()
            .is_some_and(MetadataValue::is_sensitive)
    }
}

fn validated_formation_profile(
    formation_profile: Option<&str>,
) -> Result<&str, ControlPlaneConfigError> {
    let formation_profile = formation_profile.unwrap_or("all-nats");
    match formation_profile {
        "lite-local" | "all-nats" | "all-redis" => Ok(formation_profile),
        _ => Err(ControlPlaneConfigError::InvalidFormationProfile),
    }
}

fn validated_tenant_identity(
    tenant_slug: Option<&str>,
    tenant_id: Option<&str>,
) -> Result<(HeaderValue, HeaderValue), ControlPlaneConfigError> {
    let tenant_slug = tenant_slug.ok_or(ControlPlaneConfigError::MissingTenantIdentity)?;
    let tenant_id = tenant_id.ok_or(ControlPlaneConfigError::MissingTenantIdentity)?;
    if !is_safe_tenant_slug(tenant_slug) {
        return Err(ControlPlaneConfigError::InvalidTenantIdentity);
    }
    let parsed_tenant_id = tenant_id
        .parse::<TenantId>()
        .map_err(|_| ControlPlaneConfigError::InvalidTenantIdentity)?;
    if parsed_tenant_id.to_string() != tenant_id {
        return Err(ControlPlaneConfigError::InvalidTenantIdentity);
    }
    if TenantId::from_slug(tenant_slug) != parsed_tenant_id {
        return Err(ControlPlaneConfigError::InconsistentTenantIdentity);
    }
    let mut tenant_slug = HeaderValue::from_str(tenant_slug)
        .map_err(|_| ControlPlaneConfigError::InvalidTenantIdentity)?;
    let mut tenant_id = HeaderValue::from_str(tenant_id)
        .map_err(|_| ControlPlaneConfigError::InvalidTenantIdentity)?;
    tenant_slug.set_sensitive(true);
    tenant_id.set_sensitive(true);
    Ok((tenant_slug, tenant_id))
}

fn validated_bearer_token(bearer_token: Option<&str>) -> Result<&str, ControlPlaneConfigError> {
    let token = bearer_token.ok_or(ControlPlaneConfigError::MissingBearerToken)?;
    if !is_canonical_bearer_token(token.as_bytes()) {
        return Err(ControlPlaneConfigError::InvalidBearerToken);
    }
    Ok(token)
}

fn authorization_header(token: &str) -> Result<HeaderValue, ControlPlaneConfigError> {
    let mut authorization = HeaderValue::from_str(&format!("Bearer {token}"))
        .map_err(|_| ControlPlaneConfigError::InvalidBearerToken)?;
    authorization.set_sensitive(true);
    Ok(authorization)
}

fn validated_control_plane_endpoint(
    endpoint: &str,
    allow_insecure_loopback: Option<&str>,
) -> Result<Url, ControlPlaneConfigError> {
    let endpoint = Url::parse(endpoint).map_err(|_| ControlPlaneConfigError::InvalidEndpoint)?;
    if !endpoint.username().is_empty() || endpoint.password().is_some() {
        return Err(ControlPlaneConfigError::InvalidEndpoint);
    }
    let host = endpoint
        .host_str()
        .ok_or(ControlPlaneConfigError::InvalidEndpoint)?;
    match endpoint.scheme() {
        "https" => {}
        "http" if allow_insecure_loopback == Some("true") && is_loopback_host(host) => {}
        "http" => return Err(ControlPlaneConfigError::InsecureEndpoint),
        _ => return Err(ControlPlaneConfigError::InvalidEndpoint),
    }
    Ok(endpoint)
}

fn is_canonical_bearer_token(token: &[u8]) -> bool {
    token.len() == 43
        && token
            .iter()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(*byte, b'-' | b'_'))
        && matches!(
            token.last(),
            Some(
                b'A' | b'E'
                    | b'I'
                    | b'M'
                    | b'Q'
                    | b'U'
                    | b'Y'
                    | b'c'
                    | b'g'
                    | b'k'
                    | b'o'
                    | b's'
                    | b'w'
                    | b'0'
                    | b'4'
                    | b'8'
            )
        )
}

fn is_loopback_host(host: &str) -> bool {
    let host = host
        .strip_prefix('[')
        .and_then(|host| host.strip_suffix(']'))
        .unwrap_or(host);
    host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<IpAddr>()
            .is_ok_and(|address| address.is_loopback())
}

#[derive(Clone, PartialEq, Eq)]
pub struct LogStorageConfig {
    pub endpoint: String,
    pub bucket: String,
    pub access_key_id: String,
    pub secret_access_key: String,
    pub region: String,
}

impl std::fmt::Debug for LogStorageConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LogStorageConfig")
            .field("endpoint", &self.endpoint)
            .field("bucket", &self.bucket)
            .field("access_key_id", &"[REDACTED]")
            .field("secret_access_key", &"[REDACTED]")
            .field("region", &self.region)
            .finish()
    }
}

impl LogStorageConfig {
    pub fn from_env() -> Result<Self> {
        Self::from_lookup(|key| std::env::var(key).ok())
    }

    fn from_lookup(mut lookup: impl FnMut(&str) -> Option<String>) -> Result<Self> {
        fn required(value: Option<String>, name: &str) -> Result<String> {
            match value.map(|value| value.trim().to_owned()) {
                Some(value) if !value.is_empty() => Ok(value),
                _ => bail!("required environment variable {name} is missing or empty"),
            }
        }
        Ok(Self {
            endpoint: required(
                lookup("TICKR_LOG_STORAGE_ENDPOINT"),
                "TICKR_LOG_STORAGE_ENDPOINT",
            )?,
            bucket: required(
                lookup("TICKR_LOG_STORAGE_BUCKET"),
                "TICKR_LOG_STORAGE_BUCKET",
            )?,
            access_key_id: required(
                lookup("TICKR_LOG_STORAGE_ACCESS_KEY_ID"),
                "TICKR_LOG_STORAGE_ACCESS_KEY_ID",
            )?,
            secret_access_key: required(
                lookup("TICKR_LOG_STORAGE_SECRET_ACCESS_KEY"),
                "TICKR_LOG_STORAGE_SECRET_ACCESS_KEY",
            )?,
            region: required(
                lookup("TICKR_LOG_STORAGE_REGION"),
                "TICKR_LOG_STORAGE_REGION",
            )?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    #[test]
    fn storage_config_is_complete_and_secret_safe() {
        let values = HashMap::from([
            ("TICKR_LOG_STORAGE_ENDPOINT", "http://127.0.0.1:9000"),
            ("TICKR_LOG_STORAGE_BUCKET", "tickr-logs"),
            ("TICKR_LOG_STORAGE_ACCESS_KEY_ID", "dev-access"),
            (
                "TICKR_LOG_STORAGE_SECRET_ACCESS_KEY",
                "secret-not-for-errors",
            ),
            ("TICKR_LOG_STORAGE_REGION", "local"),
        ]);
        let config =
            LogStorageConfig::from_lookup(|key| values.get(key).map(ToString::to_string)).unwrap();
        let debug = format!("{config:?}");
        assert!(!debug.contains("dev-access"));
        assert!(!debug.contains("secret-not-for-errors"));
        let error = LogStorageConfig::from_lookup(|key| {
            (key != "TICKR_LOG_STORAGE_SECRET_ACCESS_KEY")
                .then(|| values.get(key).map(ToString::to_string))
                .flatten()
        })
        .unwrap_err()
        .to_string();
        assert!(error.contains("TICKR_LOG_STORAGE_SECRET_ACCESS_KEY"));
        assert!(!error.contains("secret-not-for-errors"));
    }

    #[test]
    fn protected_http_client_transports_exact_identity_with_optional_caller_proof() {
        const TOKEN: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
        let slug = "Legacy.Name_7";
        let tenant_id = TenantId::from_slug(slug).to_string();
        let other_tenant_id = TenantId::from_slug("other-tenant").to_string();
        let client = ControlPlaneHttpClient::from_environment_values(
            Some("https://control-plane.example"),
            Some(TOKEN),
            None,
            Some(slug),
            Some(&tenant_id),
        )
        .unwrap()
        .unwrap();
        let request = client.get("/api/internal/events").build().unwrap();
        assert_eq!(request.headers().get(TENANT_SLUG_HEADER).unwrap(), slug);
        assert_eq!(
            request.headers().get(TENANT_ID_HEADER).unwrap(),
            tenant_id.as_str()
        );
        let expected_authorization = format!("Bearer {TOKEN}");
        assert_eq!(
            request.headers().get(AUTHORIZATION).unwrap(),
            expected_authorization.as_str()
        );

        let disabled = ControlPlaneHttpClient::from_environment_values(
            Some("https://control-plane.example"),
            None,
            None,
            Some(slug),
            Some(&tenant_id),
        )
        .unwrap()
        .unwrap();
        let disabled_request = disabled.get("/api/internal/events").build().unwrap();
        assert!(!disabled_request.headers().contains_key(AUTHORIZATION));
        assert_eq!(
            disabled_request.headers().get(TENANT_SLUG_HEADER).unwrap(),
            slug
        );
        assert_eq!(
            disabled_request.headers().get(TENANT_ID_HEADER).unwrap(),
            tenant_id.as_str()
        );

        for (tenant_slug, asserted_id, expected) in [
            (
                None,
                Some(tenant_id.as_str()),
                ControlPlaneConfigError::MissingTenantIdentity,
            ),
            (
                Some(slug),
                None,
                ControlPlaneConfigError::MissingTenantIdentity,
            ),
            (
                Some("tenant/child"),
                Some(tenant_id.as_str()),
                ControlPlaneConfigError::InvalidTenantIdentity,
            ),
            (
                Some("../tenant"),
                Some(tenant_id.as_str()),
                ControlPlaneConfigError::InvalidTenantIdentity,
            ),
            (
                Some("ténant"),
                Some(tenant_id.as_str()),
                ControlPlaneConfigError::InvalidTenantIdentity,
            ),
            (
                Some(slug),
                Some("not-a-tenant-id"),
                ControlPlaneConfigError::InvalidTenantIdentity,
            ),
            (
                Some(slug),
                Some(other_tenant_id.as_str()),
                ControlPlaneConfigError::InconsistentTenantIdentity,
            ),
        ] {
            assert_eq!(
                ControlPlaneHttpClient::from_environment_values(
                    Some("https://control-plane.example"),
                    Some(TOKEN),
                    None,
                    tenant_slug,
                    asserted_id,
                )
                .unwrap_err(),
                expected
            );
        }

        let overlength = "a".repeat(64);
        let overlength_id = TenantId::from_slug(&overlength).to_string();
        assert_eq!(
            ControlPlaneHttpClient::from_environment_values(
                Some("https://control-plane.example"),
                Some(TOKEN),
                None,
                Some(&overlength),
                Some(&overlength_id),
            )
            .unwrap_err(),
            ControlPlaneConfigError::InvalidTenantIdentity
        );
    }
    #[test]
    fn relay_formation_profile_is_closed_and_bootstrapless_default_is_all_nats() {
        const TOKEN: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
        let slug = "steady-orbit";
        let tenant_id = TenantId::from_slug(slug).to_string();

        for (profile, expected) in [
            (None, "all-nats"),
            (Some("lite-local"), "lite-local"),
            (Some("all-nats"), "all-nats"),
            (Some("all-redis"), "all-redis"),
        ] {
            let config = ControlPlaneRelayConfig::from_values(
                "https://control-plane.example",
                Some(TOKEN),
                None,
                Some(slug),
                Some(&tenant_id),
                profile,
            )
            .unwrap();
            assert_eq!(config.formation_profile(), expected);
        }

        assert_eq!(
            ControlPlaneRelayConfig::from_values(
                "https://control-plane.example",
                Some(TOKEN),
                None,
                Some(slug),
                Some(&tenant_id),
                Some("unknown"),
            )
            .unwrap_err(),
            ControlPlaneConfigError::InvalidFormationProfile
        );
    }

    #[test]
    fn relay_keepalive_is_explicit_positive_and_exactly_bounded() {
        for (interval, timeout, maximum) in [("30", "10", "40"), ("1", "1", "2")] {
            let config =
                RelayKeepaliveConfig::from_values(Some(interval), Some(timeout), Some(maximum))
                    .unwrap();
            assert_eq!(
                config.maximum_half_open(),
                config.interval() + config.timeout()
            );
        }

        for values in [
            (None, Some("1"), Some("2")),
            (Some("0"), Some("1"), Some("1")),
            (Some("1"), Some("2"), Some("3")),
            (Some("30"), Some("10"), Some("39")),
            (Some("not-a-number"), Some("1"), Some("2")),
        ] {
            assert_eq!(
                RelayKeepaliveConfig::from_values(values.0, values.1, values.2).unwrap_err(),
                ControlPlaneConfigError::InvalidRelayKeepaliveConfiguration
            );
        }
    }
}
