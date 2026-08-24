use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Map, Value};

use crate::scope_repository::{tickr_ctx_archive_digest, tickr_ctx_scope_snapshot_digest};

pub const CONTEXT_ARCHIVE_VERSION: u64 = 1;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ContextAvailability {
    Available,
    NotRetained,
}

impl ContextAvailability {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Available => "available",
            Self::NotRetained => "not_retained",
        }
    }

    fn parse(value: &str) -> Result<Self, ContextArchiveError> {
        match value {
            "available" => Ok(Self::Available),
            "not_retained" => Ok(Self::NotRetained),
            other => Err(ContextArchiveError::Corrupt(format!(
                "unknown context availability `{other}`"
            ))),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ContextArchiveEntry {
    pub key: String,
    pub envelope: Value,
    pub envelope_bytes: Vec<u8>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ContextArchiveGroup {
    pub identity: String,
    pub availability: ContextAvailability,
    pub complete: bool,
    pub snapshot_digest: Option<String>,
    pub entries: Vec<ContextArchiveEntry>,
}

impl ContextArchiveGroup {
    pub fn available(
        identity: impl Into<String>,
        snapshot_digest: impl Into<String>,
        entries: Vec<ContextArchiveEntry>,
    ) -> Self {
        Self {
            identity: identity.into(),
            availability: ContextAvailability::Available,
            complete: true,
            snapshot_digest: Some(snapshot_digest.into()),
            entries,
        }
    }

    pub fn not_retained(identity: impl Into<String>) -> Self {
        Self {
            identity: identity.into(),
            availability: ContextAvailability::NotRetained,
            complete: false,
            snapshot_digest: None,
            entries: Vec::new(),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ContextArchiveBundle {
    pub run: ContextArchiveGroup,
    pub trigger: Option<ContextArchiveGroup>,
    pub gates: BTreeMap<String, ContextArchiveGroup>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DecodedContextArchive {
    Bundle(ContextArchiveBundle),
    LegacyRun(Vec<ContextArchiveEntry>),
}

#[derive(Debug, thiserror::Error)]
pub enum ContextArchiveError {
    #[error("corrupt stored value: {0}")]
    Corrupt(String),
}

pub fn context_archive_bundle_digest(
    bundle: &ContextArchiveBundle,
) -> Result<String, ContextArchiveError> {
    let body = encode_body(bundle)?;
    let bytes = serde_json::to_vec(&body)
        .map_err(|error| ContextArchiveError::Corrupt(error.to_string()))?;
    Ok(tickr_ctx_archive_digest(&bytes))
}

pub fn encode_context_archive_bundle(
    bundle: &ContextArchiveBundle,
) -> Result<Value, ContextArchiveError> {
    let body = encode_body(bundle)?;
    let digest = tickr_ctx_archive_digest(
        &serde_json::to_vec(&body)
            .map_err(|error| ContextArchiveError::Corrupt(error.to_string()))?,
    );
    let mut encoded = body
        .as_object()
        .cloned()
        .ok_or_else(|| ContextArchiveError::Corrupt("context body is not an object".to_owned()))?;
    encoded.insert("digest".to_owned(), Value::String(digest));
    Ok(Value::Object(encoded))
}

pub fn decode_context_archive(value: &Value) -> Result<DecodedContextArchive, ContextArchiveError> {
    if let Some(entries) = value.as_array() {
        return decode_entries(entries, false).map(DecodedContextArchive::LegacyRun);
    }

    let object = require_object(value, "context archive")?;
    require_exact_keys(
        object,
        &["digest", "gates", "run", "trigger", "version"],
        "context archive",
    )?;
    let version = object
        .get("version")
        .and_then(Value::as_u64)
        .ok_or_else(|| {
            ContextArchiveError::Corrupt("context archive has no numeric version".to_owned())
        })?;
    if version != CONTEXT_ARCHIVE_VERSION {
        return Err(ContextArchiveError::Corrupt(format!(
            "unknown context archive version {version}"
        )));
    }
    let expected_digest = object
        .get("digest")
        .and_then(Value::as_str)
        .ok_or_else(|| ContextArchiveError::Corrupt("context archive has no digest".to_owned()))?;
    let mut body = object.clone();
    body.remove("digest");
    let actual_digest = tickr_ctx_archive_digest(
        &serde_json::to_vec(&Value::Object(body))
            .map_err(|error| ContextArchiveError::Corrupt(error.to_string()))?,
    );
    if expected_digest != actual_digest {
        return Err(ContextArchiveError::Corrupt(
            "context archive digest mismatch".to_owned(),
        ));
    }

    let run = decode_group(object.get("run").ok_or_else(|| {
        ContextArchiveError::Corrupt("context archive has no run group".to_owned())
    })?)?;
    if run.availability != ContextAvailability::Available || !run.complete {
        return Err(ContextArchiveError::Corrupt(
            "new context archive run group is not complete and available".to_owned(),
        ));
    }
    let trigger = match object.get("trigger") {
        Some(Value::Null) => None,
        Some(value) => Some(decode_group(value)?),
        None => {
            return Err(ContextArchiveError::Corrupt(
                "context archive has no trigger member".to_owned(),
            ))
        }
    };
    let gate_object = object
        .get("gates")
        .and_then(Value::as_object)
        .ok_or_else(|| {
            ContextArchiveError::Corrupt("context archive gates are not an object".to_owned())
        })?;
    let mut gates = BTreeMap::new();
    for (identity, value) in gate_object {
        let group = decode_group(value)?;
        if group.identity != *identity {
            return Err(ContextArchiveError::Corrupt(format!(
                "gate group key `{identity}` disagrees with identity `{}`",
                group.identity
            )));
        }
        gates.insert(identity.clone(), group);
    }
    Ok(DecodedContextArchive::Bundle(ContextArchiveBundle {
        run,
        trigger,
        gates,
    }))
}

fn encode_body(bundle: &ContextArchiveBundle) -> Result<Value, ContextArchiveError> {
    validate_group(&bundle.run)?;
    if bundle.run.availability != ContextAvailability::Available || !bundle.run.complete {
        return Err(ContextArchiveError::Corrupt(
            "new context archive run group must be complete and available".to_owned(),
        ));
    }
    if let Some(trigger) = &bundle.trigger {
        validate_group(trigger)?;
    }
    let mut gates = Map::new();
    for (identity, group) in &bundle.gates {
        if identity != &group.identity {
            return Err(ContextArchiveError::Corrupt(format!(
                "gate group key `{identity}` disagrees with identity `{}`",
                group.identity
            )));
        }
        gates.insert(identity.clone(), encode_group(group)?);
    }
    let mut body = Map::new();
    body.insert("version".to_owned(), Value::from(CONTEXT_ARCHIVE_VERSION));
    body.insert("run".to_owned(), encode_group(&bundle.run)?);
    body.insert(
        "trigger".to_owned(),
        bundle
            .trigger
            .as_ref()
            .map(encode_group)
            .transpose()?
            .unwrap_or(Value::Null),
    );
    body.insert("gates".to_owned(), Value::Object(gates));
    Ok(Value::Object(body))
}

fn encode_group(group: &ContextArchiveGroup) -> Result<Value, ContextArchiveError> {
    validate_group(group)?;
    let entries = group
        .entries
        .iter()
        .map(|entry| {
            let mut encoded = Map::new();
            encoded.insert("key".to_owned(), Value::String(entry.key.clone()));
            encoded.insert("envelope".to_owned(), entry.envelope.clone());
            encoded.insert(
                "envelope_bytes".to_owned(),
                Value::String(hex_encode(&entry.envelope_bytes)),
            );
            Value::Object(encoded)
        })
        .collect();
    let mut encoded = Map::new();
    encoded.insert("identity".to_owned(), Value::String(group.identity.clone()));
    encoded.insert(
        "availability".to_owned(),
        Value::String(group.availability.as_str().to_owned()),
    );
    encoded.insert("complete".to_owned(), Value::Bool(group.complete));
    encoded.insert(
        "snapshot_digest".to_owned(),
        group
            .snapshot_digest
            .as_ref()
            .map(|digest| Value::String(digest.clone()))
            .unwrap_or(Value::Null),
    );
    encoded.insert("entries".to_owned(), Value::Array(entries));
    Ok(Value::Object(encoded))
}

fn decode_group(value: &Value) -> Result<ContextArchiveGroup, ContextArchiveError> {
    let object = require_object(value, "context group")?;
    require_exact_keys(
        object,
        &[
            "availability",
            "complete",
            "entries",
            "identity",
            "snapshot_digest",
        ],
        "context group",
    )?;
    let identity = object
        .get("identity")
        .and_then(Value::as_str)
        .filter(|identity| !identity.is_empty())
        .ok_or_else(|| ContextArchiveError::Corrupt("context group has no identity".to_owned()))?
        .to_owned();
    let availability = ContextAvailability::parse(
        object
            .get("availability")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                ContextArchiveError::Corrupt("context group has no availability".to_owned())
            })?,
    )?;
    let complete = object
        .get("complete")
        .and_then(Value::as_bool)
        .ok_or_else(|| {
            ContextArchiveError::Corrupt("context group has no completeness".to_owned())
        })?;
    let snapshot_digest = match object.get("snapshot_digest") {
        Some(Value::Null) => None,
        Some(Value::String(value)) => Some(value.clone()),
        _ => {
            return Err(ContextArchiveError::Corrupt(
                "context group has invalid snapshot digest".to_owned(),
            ))
        }
    };
    let entries = decode_entries(
        object
            .get("entries")
            .and_then(Value::as_array)
            .ok_or_else(|| {
                ContextArchiveError::Corrupt("context group entries are not an array".to_owned())
            })?,
        true,
    )?;
    let group = ContextArchiveGroup {
        identity,
        availability,
        complete,
        snapshot_digest,
        entries,
    };
    validate_group(&group)?;
    Ok(group)
}

fn decode_entries(
    entries: &[Value],
    require_original_bytes: bool,
) -> Result<Vec<ContextArchiveEntry>, ContextArchiveError> {
    let mut decoded = Vec::with_capacity(entries.len());
    for value in entries {
        let object = require_object(value, "context entry")?;
        let allowed = if require_original_bytes {
            &["envelope", "envelope_bytes", "key"][..]
        } else {
            &["envelope", "key"][..]
        };
        let actual = object.keys().map(String::as_str).collect::<BTreeSet<_>>();
        let valid_legacy = !require_original_bytes
            && (actual == allowed.iter().copied().collect()
                || actual == ["envelope", "envelope_bytes", "key"].into_iter().collect());
        if require_original_bytes {
            require_exact_keys(object, allowed, "context entry")?;
        } else if !valid_legacy {
            return Err(ContextArchiveError::Corrupt(
                "legacy context entry has malformed members".to_owned(),
            ));
        }
        let key = object
            .get("key")
            .and_then(Value::as_str)
            .filter(|key| !key.is_empty())
            .ok_or_else(|| ContextArchiveError::Corrupt("context entry has no key".to_owned()))?
            .to_owned();
        let envelope = object.get("envelope").cloned().ok_or_else(|| {
            ContextArchiveError::Corrupt("context entry has no envelope".to_owned())
        })?;
        let envelope_bytes = match object.get("envelope_bytes") {
            Some(Value::String(encoded)) => hex_decode(encoded)?,
            None if !require_original_bytes => serde_json::to_vec(&envelope)
                .map_err(|error| ContextArchiveError::Corrupt(error.to_string()))?,
            _ => {
                return Err(ContextArchiveError::Corrupt(
                    "context entry has invalid opaque bytes".to_owned(),
                ))
            }
        };
        let decoded_envelope: Value = serde_json::from_slice(&envelope_bytes).map_err(|_| {
            ContextArchiveError::Corrupt(format!(
                "context entry `{key}` contains invalid envelope bytes"
            ))
        })?;
        if decoded_envelope != envelope {
            return Err(ContextArchiveError::Corrupt(format!(
                "context entry `{key}` envelope disagrees with its original bytes"
            )));
        }
        decoded.push(ContextArchiveEntry {
            key,
            envelope,
            envelope_bytes,
        });
    }
    if decoded.windows(2).any(|pair| pair[0].key >= pair[1].key) {
        return Err(ContextArchiveError::Corrupt(
            "context entries are not strictly ordered by key".to_owned(),
        ));
    }
    Ok(decoded)
}

fn validate_group(group: &ContextArchiveGroup) -> Result<(), ContextArchiveError> {
    if group.identity.is_empty() {
        return Err(ContextArchiveError::Corrupt(
            "context group identity is empty".to_owned(),
        ));
    }
    match group.availability {
        ContextAvailability::Available => {
            if !group.complete {
                return Err(ContextArchiveError::Corrupt(format!(
                    "available context group `{}` is incomplete",
                    group.identity
                )));
            }
            let digest = group.snapshot_digest.as_deref().ok_or_else(|| {
                ContextArchiveError::Corrupt(format!(
                    "available context group `{}` has no snapshot digest",
                    group.identity
                ))
            })?;
            if digest.len() != 64 {
                return Err(ContextArchiveError::Corrupt(format!(
                    "context group `{}` has an invalid snapshot digest",
                    group.identity
                )));
            }
            if group
                .entries
                .windows(2)
                .any(|pair| pair[0].key >= pair[1].key)
            {
                return Err(ContextArchiveError::Corrupt(format!(
                    "context group `{}` entries are not strictly ordered",
                    group.identity
                )));
            }
            for entry in &group.entries {
                let decoded: Value =
                    serde_json::from_slice(&entry.envelope_bytes).map_err(|_| {
                        ContextArchiveError::Corrupt(format!(
                            "context entry `{}` contains invalid envelope bytes",
                            entry.key
                        ))
                    })?;
                if decoded != entry.envelope {
                    return Err(ContextArchiveError::Corrupt(format!(
                        "context entry `{}` envelope disagrees with its original bytes",
                        entry.key
                    )));
                }
            }
            let actual = tickr_ctx_scope_snapshot_digest(
                group
                    .entries
                    .iter()
                    .map(|entry| (entry.key.as_str(), entry.envelope_bytes.as_slice())),
            );
            if actual != digest {
                return Err(ContextArchiveError::Corrupt(format!(
                    "context group `{}` snapshot digest mismatch",
                    group.identity
                )));
            }
        }
        ContextAvailability::NotRetained => {
            if group.complete || group.snapshot_digest.is_some() || !group.entries.is_empty() {
                return Err(ContextArchiveError::Corrupt(format!(
                    "not-retained context group `{}` carries retained evidence",
                    group.identity
                )));
            }
        }
    }
    Ok(())
}

fn require_object<'a>(
    value: &'a Value,
    label: &str,
) -> Result<&'a Map<String, Value>, ContextArchiveError> {
    value
        .as_object()
        .ok_or_else(|| ContextArchiveError::Corrupt(format!("{label} is not an object")))
}

fn require_exact_keys(
    object: &Map<String, Value>,
    expected: &[&str],
    label: &str,
) -> Result<(), ContextArchiveError> {
    let actual = object.keys().map(String::as_str).collect::<BTreeSet<_>>();
    let expected = expected.iter().copied().collect::<BTreeSet<_>>();
    if actual != expected {
        return Err(ContextArchiveError::Corrupt(format!(
            "{label} has malformed members"
        )));
    }
    Ok(())
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut encoded = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        encoded.push(char::from(HEX[usize::from(byte >> 4)]));
        encoded.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    encoded
}

fn hex_decode(value: &str) -> Result<Vec<u8>, ContextArchiveError> {
    if value.len() % 2 != 0 {
        return Err(ContextArchiveError::Corrupt(
            "context envelope bytes are not valid hex".to_owned(),
        ));
    }
    value
        .as_bytes()
        .chunks_exact(2)
        .map(|pair| {
            let high = hex_nibble(pair[0])?;
            let low = hex_nibble(pair[1])?;
            Ok((high << 4) | low)
        })
        .collect()
}

fn hex_nibble(value: u8) -> Result<u8, ContextArchiveError> {
    match value {
        b'0'..=b'9' => Ok(value - b'0'),
        b'a'..=b'f' => Ok(value - b'a' + 10),
        b'A'..=b'F' => Ok(value - b'A' + 10),
        _ => Err(ContextArchiveError::Corrupt(
            "context envelope bytes are not valid hex".to_owned(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(key: &str, value: Value) -> ContextArchiveEntry {
        ContextArchiveEntry {
            key: key.to_owned(),
            envelope_bytes: serde_json::to_vec(&value).unwrap(),
            envelope: value,
        }
    }

    fn available(identity: &str, entries: Vec<ContextArchiveEntry>) -> ContextArchiveGroup {
        let digest = tickr_ctx_scope_snapshot_digest(
            entries
                .iter()
                .map(|entry| (entry.key.as_str(), entry.envelope_bytes.as_slice())),
        );
        ContextArchiveGroup::available(identity, digest, entries)
    }

    fn bundle() -> ContextArchiveBundle {
        let mut gates = BTreeMap::new();
        gates.insert(
            "gate".to_owned(),
            available(
                "gate",
                vec![entry("gate/value", serde_json::json!({"v": 2}))],
            ),
        );
        ContextArchiveBundle {
            run: available(
                "run",
                vec![entry("run/value", serde_json::json!({"v": 2, "value": 1}))],
            ),
            trigger: Some(ContextArchiveGroup::not_retained("trigger")),
            gates,
        }
    }

    #[test]
    fn versioned_bundle_is_deterministic_and_exactly_decoded() {
        let bundle = bundle();
        let first = encode_context_archive_bundle(&bundle).unwrap();
        let second = encode_context_archive_bundle(&bundle).unwrap();
        assert_eq!(first, second);
        assert_eq!(
            decode_context_archive(&first).unwrap(),
            DecodedContextArchive::Bundle(bundle)
        );
    }

    #[test]
    fn legacy_array_decodes_as_run_entries() {
        let legacy = serde_json::json!([
            {"key": "run/value", "envelope": {"v": 2, "value": 1}}
        ]);
        let DecodedContextArchive::LegacyRun(entries) = decode_context_archive(&legacy).unwrap()
        else {
            panic!("legacy array must stay legacy");
        };
        assert_eq!(entries.len(), 1);
    }

    #[test]
    fn unknown_version_digest_mismatch_and_partial_group_fail_closed() {
        let encoded = encode_context_archive_bundle(&bundle()).unwrap();

        let mut unknown = encoded.clone();
        unknown["version"] = Value::from(2_u64);
        assert!(decode_context_archive(&unknown).is_err());

        let mut mismatched = encoded.clone();
        mismatched["run"]["identity"] = Value::String("other".to_owned());
        assert!(decode_context_archive(&mismatched).is_err());

        let mut partial = encoded;
        partial["run"]["complete"] = Value::Bool(false);
        let mut body = partial.as_object().unwrap().clone();
        body.remove("digest");
        partial["digest"] = Value::String(tickr_ctx_archive_digest(
            &serde_json::to_vec(&Value::Object(body)).unwrap(),
        ));
        assert!(decode_context_archive(&partial).is_err());
    }

    #[test]
    fn malformed_member_and_envelope_byte_mismatch_fail_closed() {
        let mut malformed = encode_context_archive_bundle(&bundle()).unwrap();
        malformed["run"]["entries"][0]["extra"] = Value::Bool(true);
        assert!(decode_context_archive(&malformed).is_err());

        let mut mismatched = encode_context_archive_bundle(&bundle()).unwrap();
        mismatched["run"]["entries"][0]["envelope_bytes"] =
            Value::String(hex_encode(br#"{\"v\":2,\"value\":9}"#));
        assert!(decode_context_archive(&mismatched).is_err());
    }
}
