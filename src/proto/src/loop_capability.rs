pub const LOOP_REGIONS_V1: &str = "loop-regions-v1";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LoopCapabilityError {
    Absent,
    MissingComponent(&'static str),
    MixedVersion {
        component: &'static str,
        found: String,
    },
    ContextLoss(&'static str),
}

impl std::fmt::Display for LoopCapabilityError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Absent => write!(f, "{LOOP_REGIONS_V1} capability descriptor is absent"),
            Self::MissingComponent(component) => write!(
                f,
                "{LOOP_REGIONS_V1} capability descriptor is missing {component} support"
            ),
            Self::MixedVersion { component, found } => write!(
                f,
                "{LOOP_REGIONS_V1} capability descriptor has mixed {component} version `{found}`"
            ),
            Self::ContextLoss(component) => write!(
                f,
                "{LOOP_REGIONS_V1} capability descriptor cannot prove {component} execution-context preservation"
            ),
        }
    }
}

impl std::error::Error for LoopCapabilityError {}

pub fn canonical_loop_capability() -> LoopCapabilityDescriptor {
    LoopCapabilityDescriptor {
        protocol: LOOP_REGIONS_V1.to_owned(),
        server_protocol: LOOP_REGIONS_V1.to_owned(),
        conductor_protocol: LOOP_REGIONS_V1.to_owned(),
        executor_protocol: LOOP_REGIONS_V1.to_owned(),
        api_protocol: LOOP_REGIONS_V1.to_owned(),
        generated_models_protocol: LOOP_REGIONS_V1.to_owned(),
        relay_preserves_execution_context: true,
        coordination_preserves_execution_context: true,
    }
}

pub fn validate_loop_capability(
    descriptor: Option<&LoopCapabilityDescriptor>,
) -> Result<(), LoopCapabilityError> {
    let descriptor = descriptor.ok_or(LoopCapabilityError::Absent)?;
    require_version("protocol", &descriptor.protocol)?;
    require_version("Server", &descriptor.server_protocol)?;
    require_version("Conductor", &descriptor.conductor_protocol)?;
    require_version("Executor", &descriptor.executor_protocol)?;
    require_version("API", &descriptor.api_protocol)?;
    require_version("generated models", &descriptor.generated_models_protocol)?;

    if !descriptor.relay_preserves_execution_context {
        return Err(LoopCapabilityError::ContextLoss("relay"));
    }
    if !descriptor.coordination_preserves_execution_context {
        return Err(LoopCapabilityError::ContextLoss("coordination"));
    }

    Ok(())
}

fn require_version(component: &'static str, version: &str) -> Result<(), LoopCapabilityError> {
    if version.is_empty() {
        return Err(LoopCapabilityError::MissingComponent(component));
    }
    if version != LOOP_REGIONS_V1 {
        return Err(LoopCapabilityError::MixedVersion {
            component,
            found: version.to_owned(),
        });
    }
    Ok(())
}
