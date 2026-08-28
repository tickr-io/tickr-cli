use std::fmt;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::tenant::TenantId;
pub const FORMATION_PROFILE_ENV: &str = "TICKR_FORMATION_PROFILE";

pub const GUEST_LEASE_ID_ENV: &str = "TICKR_GUEST_LEASE_ID";
pub const GUEST_LEASE_DEADLINE_ENV: &str = "TICKR_GUEST_LEASE_DEADLINE";
pub const GUEST_DRAIN_DEADLINE_ENV: &str = "TICKR_GUEST_DRAIN_DEADLINE";
pub const GUEST_EXPIRY_OPERATION_ID_ENV: &str = "TICKR_GUEST_EXPIRY_OPERATION_ID";
pub const GUEST_ACTIVE_DEFINITION_LIMIT: i64 = 10;
pub const GUEST_CONCURRENT_WORKFLOW_INSTANCE_LIMIT: u32 = 10;
pub const GUEST_CONCURRENT_TENANT_INSTANCE_LIMIT: u32 = 20;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BootstrapAccessMode {
    Required,
    Guest,
    Disabled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BootstrapValidationError {
    UnsafeTenantSlug,
    MissingControlPlaneEndpoints,
    MissingGuestCredential,
    MalformedCredential,
    InvalidGuestLifecycleIdentity,
    InvalidGuestLeaseDeadline,
    InvalidGuestDrainDeadline,
    ExpiredGuestLease,
    InvalidGuestLifecycleOrdering,
}

impl fmt::Display for BootstrapValidationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let message = match self {
            Self::UnsafeTenantSlug => "InstallationBootstrap has an unsafe Tenant slug",
            Self::MissingControlPlaneEndpoints => {
                "InstallationBootstrap is missing Control-plane endpoints"
            }
            Self::MissingGuestCredential => {
                "Guest InstallationBootstrap is missing its credential"
            }
            Self::MalformedCredential => {
                "InstallationBootstrap contains a malformed credential"
            }
            Self::InvalidGuestLifecycleIdentity => {
                "Guest InstallationBootstrap has invalid lifecycle identity"
            }
            Self::InvalidGuestLeaseDeadline => {
                "Guest InstallationBootstrap has invalid lease deadline"
            }
            Self::InvalidGuestDrainDeadline => {
                "Guest InstallationBootstrap has invalid drain deadline"
            }
            Self::ExpiredGuestLease => "Guest InstallationBootstrap has expired",
            Self::InvalidGuestLifecycleOrdering => {
                "Guest InstallationBootstrap has invalid lifecycle ordering"
            }
        };
        formatter.write_str(message)
    }
}

impl std::error::Error for BootstrapValidationError {}

impl InstallationBootstrap {
    pub fn validate_at(&self, now: DateTime<Utc>) -> Result<(), BootstrapValidationError> {
        if !is_safe_tenant_slug(&self.tenant_slug) {
            return Err(BootstrapValidationError::UnsafeTenantSlug);
        }
        if self.control_plane_http_endpoint.trim().is_empty()
            || self.control_plane_relay_endpoint.trim().is_empty()
        {
            return Err(BootstrapValidationError::MissingControlPlaneEndpoints);
        }
        if self
            .credential
            .as_deref()
            .is_some_and(|credential| !is_canonical_credential(credential))
        {
            return Err(BootstrapValidationError::MalformedCredential);
        }

        if let Some(lease) = self.guest_lease.as_ref() {
            if self.credential.is_none() {
                return Err(BootstrapValidationError::MissingGuestCredential);
            }
            validate_guest_lease(lease, now)?;
        }
        Ok(())
    }

    pub fn tenant_id(&self) -> TenantId {
        TenantId::from_slug(&self.tenant_slug)
    }

    pub fn access_mode(&self) -> BootstrapAccessMode {
        match (self.credential.is_some(), self.guest_lease.is_some()) {
            (true, true) => BootstrapAccessMode::Guest,
            (true, false) => BootstrapAccessMode::Required,
            (false, false) => BootstrapAccessMode::Disabled,
            (false, true) => BootstrapAccessMode::Guest,
        }
    }
}

fn validate_guest_lease(
    lease: &GuestLease,
    now: DateTime<Utc>,
) -> Result<(), BootstrapValidationError> {
    if Uuid::parse_str(&lease.lease_id).is_err()
        || Uuid::parse_str(&lease.expiry_operation_id).is_err()
    {
        return Err(BootstrapValidationError::InvalidGuestLifecycleIdentity);
    }
    let lease_deadline = lease
        .expires_at
        .parse::<DateTime<Utc>>()
        .map_err(|_| BootstrapValidationError::InvalidGuestLeaseDeadline)?;
    let drain_deadline = lease
        .drain_deadline
        .parse::<DateTime<Utc>>()
        .map_err(|_| BootstrapValidationError::InvalidGuestDrainDeadline)?;
    if now >= lease_deadline {
        return Err(BootstrapValidationError::ExpiredGuestLease);
    }
    if drain_deadline - lease_deadline != chrono::Duration::minutes(5) {
        return Err(BootstrapValidationError::InvalidGuestLifecycleOrdering);
    }
    Ok(())
}

pub fn is_safe_tenant_slug(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 63
        && value
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
        && !value.starts_with('-')
        && !value.ends_with('-')
        && !value.contains("--")
}

fn is_canonical_credential(value: &str) -> bool {
    value.len() == 43
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
}
