use chrono::{Duration, TimeZone, Utc};
use prost::Message;
use tickr_proto::installation::{
    BootstrapAccessMode, BootstrapValidationError, GuestLease, InstallationBootstrap,
};
use tickr_proto::TenantId;
use uuid::Uuid;

const CREDENTIAL: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

fn now() -> chrono::DateTime<Utc> {
    Utc.with_ymd_and_hms(2030, 1, 1, 0, 0, 0).unwrap()
}

fn authenticated() -> InstallationBootstrap {
    InstallationBootstrap {
        tenant_slug: "steady-orbit".to_owned(),
        control_plane_http_endpoint: "https://ctrl.example".to_owned(),
        control_plane_relay_endpoint: "https://relay.example".to_owned(),
        credential: Some(CREDENTIAL.to_owned()),
        guest_lease: None,
    }
}

fn guest() -> InstallationBootstrap {
    let now = now();
    InstallationBootstrap {
        tenant_slug: "quiet-river".to_owned(),
        control_plane_http_endpoint: "https://ctrl.example".to_owned(),
        control_plane_relay_endpoint: "https://relay.example".to_owned(),
        credential: Some(CREDENTIAL.to_owned()),
        guest_lease: Some(GuestLease {
            lease_id: Uuid::new_v4().to_string(),
            expires_at: (now + Duration::hours(3)).to_rfc3339(),
            drain_deadline: (now + Duration::hours(3) + Duration::minutes(5)).to_rfc3339(),
            expiry_operation_id: Uuid::new_v4().to_string(),
        }),
    }
}

#[test]
fn every_access_mode_round_trips_protobuf_and_json() {
    let mut disabled = authenticated();
    disabled.credential = None;
    for (bootstrap, mode) in [
        (authenticated(), BootstrapAccessMode::Required),
        (guest(), BootstrapAccessMode::Guest),
        (disabled, BootstrapAccessMode::Disabled),
    ] {
        bootstrap.validate_at(now()).unwrap();
        assert_eq!(bootstrap.access_mode(), mode);
        assert_eq!(
            bootstrap.tenant_id(),
            TenantId::from_slug(&bootstrap.tenant_slug)
        );
        let binary = bootstrap.encode_to_vec();
        assert_eq!(
            InstallationBootstrap::decode(binary.as_slice()).unwrap(),
            bootstrap
        );
        let json = serde_json::to_string(&bootstrap).unwrap();
        assert_eq!(
            serde_json::from_str::<InstallationBootstrap>(&json).unwrap(),
            bootstrap
        );
    }
}

#[test]
fn authenticated_json_is_exactly_the_four_operational_values() {
    let value = serde_json::to_value(authenticated()).unwrap();
    let object = value.as_object().unwrap();
    assert_eq!(object.len(), 4);
    assert_eq!(object["tenant_slug"], "steady-orbit");
    assert_eq!(
        object["control_plane_http_endpoint"],
        "https://ctrl.example"
    );
    assert_eq!(
        object["control_plane_relay_endpoint"],
        "https://relay.example"
    );
    assert_eq!(object["credential"], CREDENTIAL);
    for forbidden in [
        "schema_version",
        "tenant_id",
        "tenant_tier",
        "formation_profile",
        "compatibility",
        "authentication",
        "credential_id",
        "created_at",
        "expires_at",
    ] {
        assert!(!object.contains_key(forbidden));
    }
}

#[test]
fn unknown_json_fields_are_ignored() {
    let mut value = serde_json::to_value(authenticated()).unwrap();
    value["future"] = serde_json::json!({"ignored": true});
    let decoded: InstallationBootstrap = serde_json::from_value(value).unwrap();
    assert_eq!(decoded, authenticated());
}

#[test]
fn required_operational_values_fail_closed_without_exposing_secret() {
    let cases = [
        (
            "unsafe slug",
            {
                let mut value = authenticated();
                value.tenant_slug = "../escape".to_owned();
                value
            },
            BootstrapValidationError::UnsafeTenantSlug,
        ),
        (
            "missing endpoint",
            {
                let mut value = authenticated();
                value.control_plane_http_endpoint.clear();
                value
            },
            BootstrapValidationError::MissingControlPlaneEndpoints,
        ),
        (
            "malformed credential",
            {
                let mut value = authenticated();
                value.credential = Some("secret".to_owned());
                value
            },
            BootstrapValidationError::MalformedCredential,
        ),
    ];
    for (name, bootstrap, expected) in cases {
        let error = bootstrap.validate_at(now()).unwrap_err();
        assert_eq!(error, expected, "{name}");
        assert!(!error.to_string().contains(CREDENTIAL));
    }
}

#[test]
fn guest_lifecycle_is_exact_and_expiry_is_rejected() {
    let mut value = guest();
    value.validate_at(now()).unwrap();

    value.guest_lease.as_mut().unwrap().drain_deadline = (now() + Duration::hours(4)).to_rfc3339();
    assert_eq!(
        value.validate_at(now()).unwrap_err(),
        BootstrapValidationError::InvalidGuestLifecycleOrdering
    );

    let mut expired = guest();
    expired.guest_lease.as_mut().unwrap().expires_at = (now() - Duration::seconds(1)).to_rfc3339();
    expired.guest_lease.as_mut().unwrap().drain_deadline =
        (now() + Duration::minutes(5) - Duration::seconds(1)).to_rfc3339();
    assert_eq!(
        expired.validate_at(now()).unwrap_err(),
        BootstrapValidationError::ExpiredGuestLease
    );
}
