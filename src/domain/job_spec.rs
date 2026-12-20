use serde::{
    Deserialize, Deserializer, Serialize,
    de::{self, MapAccess, Visitor},
};
use std::{collections::BTreeMap, error::Error, fmt};

pub const MAX_COMMAND_BYTES: usize = 4 * 1024;
pub const MAX_ARGUMENTS_BYTES: usize = 64 * 1024;
pub const MAX_ENVIRONMENT_BYTES: usize = 64 * 1024;
pub const MAX_WORKING_DIR_BYTES: usize = 4 * 1024;

const MAX_IMAGE_BYTES: usize = 255;

/// Restricted image reference accepted by Maestro. Pull a single tag or digest.
pub(crate) struct ContainerImage<'a> {
    pub(crate) reference: &'a str,
    pub(crate) repository: &'a str,
    pub(crate) selector: &'a str,
}

impl<'a> ContainerImage<'a> {
    fn parse(reference: &'a str) -> Option<Self> {
        let (named, digest) = match reference.split_once('@') {
            Some((name, digest)) => {
                let hex = digest.strip_prefix("sha256:")?;
                if hex.len() != 64
                    || !hex
                        .bytes()
                        .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
                {
                    return None;
                }
                (name, Some(digest))
            }
            None => (reference, None),
        };
        let (repository, tag) = match named.rsplit_once(':') {
            Some((name, tag)) if !tag.contains('/') => {
                if tag.is_empty()
                    || tag.len() > 128
                    || tag.starts_with(['.', '-'])
                    || !tag
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
                {
                    return None;
                }
                (name, Some(tag))
            }
            _ => (named, None),
        };
        let path = match repository.split_once('/') {
            Some((registry, path)) if registry.contains(['.', ':']) || registry == "localhost" => {
                let host = if let Some((host, port)) = registry.split_once(':') {
                    if !port.bytes().all(|b| b.is_ascii_digit()) || port.parse::<u16>().ok()? == 0 {
                        return None;
                    }
                    host
                } else {
                    registry
                };
                if !host.split('.').all(|part| {
                    !part.is_empty()
                        && part.len() <= 63
                        && !part.starts_with('-')
                        && !part.ends_with('-')
                        && part.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
                }) {
                    return None;
                }
                path
            }
            _ => repository,
        };
        if !path.split('/').all(valid_repository_component) {
            return None;
        }
        Some(Self {
            reference,
            repository,
            selector: digest.or(tag).unwrap_or("latest"),
        })
    }
}

fn valid_repository_component(mut part: &str) -> bool {
    loop {
        let rest = part.trim_start_matches(|c: char| c.is_ascii_lowercase() || c.is_ascii_digit());
        if rest == part {
            return false;
        }
        if rest.is_empty() {
            return true;
        }
        part = if rest.starts_with('-') {
            rest.trim_start_matches('-')
        } else if let Some(next) = rest.strip_prefix("__") {
            next
        } else if let Some(next) = rest.strip_prefix(['.', '_']) {
            next
        } else {
            return false;
        };
    }
}

/// Raw input. A validated JobSpec is required before a job enters the queue.
#[derive(Clone, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ProcessInput {
    pub(crate) command: String,
    #[serde(default)]
    pub(crate) args: Vec<String>,
    #[serde(default, deserialize_with = "deserialize_environment")]
    pub(crate) env: Option<BTreeMap<String, String>>,
    pub(crate) working_dir: Option<String>,
}

#[derive(Clone, Eq, PartialEq, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum ExecutionSpec {
    Process(ProcessInput),
    Container {
        image: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        command: Option<String>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "provided_args"
        )]
        args: Option<Vec<String>>,
        #[serde(default, deserialize_with = "deserialize_environment")]
        env: Option<BTreeMap<String, String>>,
        working_dir: Option<String>,
    },
}

#[derive(Clone, Eq, PartialEq, Deserialize, Serialize)]
#[serde(untagged, deny_unknown_fields)]
pub(crate) enum JobSpecInput {
    Legacy(ProcessInput),
    Tagged { execution: ExecutionSpec },
}

fn provided_args<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Vec<String>>, D::Error> {
    Vec::deserialize(deserializer).map(Some)
}

impl fmt::Debug for JobSpecInput {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JobSpecInput").finish_non_exhaustive()
    }
}

impl fmt::Debug for ExecutionSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ExecutionSpec").finish_non_exhaustive()
    }
}

impl JobSpecInput {
    pub(crate) fn into_job_spec(self) -> Result<JobSpec, JobSpecError> {
        let spec = self.into_stored_spec()?;
        if spec.image().is_some() && spec.container_image().is_none() {
            return Err(JobSpecError::InvalidExecution);
        }
        Ok(spec)
    }

    // SQLite v2 predates strict image parsing. Keep these rows readable for
    // status and stop, while requiring the current parser before execution.
    pub(crate) fn into_stored_spec(self) -> Result<JobSpec, JobSpecError> {
        let execution = match self {
            Self::Legacy(process) => ExecutionSpec::Process(process),
            Self::Tagged { execution } => execution,
        };
        let spec = JobSpec(execution);
        spec.validate_strings()?;
        spec.validate()?;
        Ok(spec)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct JobSpec(ExecutionSpec);

impl Serialize for JobSpec {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        // Keep the exact legacy process shape for old snapshots and API clients.
        match &self.0 {
            ExecutionSpec::Process(process) => process.serialize(serializer),
            execution @ ExecutionSpec::Container { .. } => {
                use serde::ser::SerializeStruct;
                let mut state = serializer.serialize_struct("JobSpec", 1)?;
                state.serialize_field("execution", execution)?;
                state.end()
            }
        }
    }
}

impl JobSpec {
    pub fn new(
        command: impl Into<String>,
        args: Vec<String>,
        env: Option<BTreeMap<String, String>>,
        working_dir: Option<String>,
    ) -> Result<Self, JobSpecError> {
        JobSpecInput::Legacy(ProcessInput {
            command: command.into(),
            args,
            env,
            working_dir,
        })
        .into_job_spec()
    }

    // Version 1 permitted process strings that only the executor checked.
    // Keep historical rows readable without accepting them on new submissions.
    pub(crate) fn from_legacy_process(process: ProcessInput) -> Result<Self, JobSpecError> {
        let spec = Self(ExecutionSpec::Process(process));
        spec.validate()?;
        Ok(spec)
    }

    pub(crate) fn into_input(self) -> JobSpecInput {
        match self.0 {
            ExecutionSpec::Process(p) => JobSpecInput::Legacy(p),
            execution => JobSpecInput::Tagged { execution },
        }
    }

    pub(crate) fn execution(&self) -> &ExecutionSpec {
        &self.0
    }

    pub(crate) fn process_command(&self) -> Option<&str> {
        match &self.0 {
            ExecutionSpec::Process(process) => Some(&process.command),
            ExecutionSpec::Container { .. } => None,
        }
    }

    pub(crate) fn container_image(&self) -> Option<ContainerImage<'_>> {
        ContainerImage::parse(self.image()?)
    }

    pub fn image(&self) -> Option<&str> {
        match &self.0 {
            ExecutionSpec::Container { image, .. } => Some(image),
            ExecutionSpec::Process(_) => None,
        }
    }

    pub fn command(&self) -> Option<&str> {
        match &self.0 {
            ExecutionSpec::Container { command, .. } => command.as_deref(),
            ExecutionSpec::Process(p) => Some(&p.command),
        }
    }

    pub fn args(&self) -> &[String] {
        match &self.0 {
            ExecutionSpec::Container { args, .. } => args.as_deref().unwrap_or_default(),
            ExecutionSpec::Process(p) => &p.args,
        }
    }

    pub fn env(&self) -> Option<&BTreeMap<String, String>> {
        match &self.0 {
            ExecutionSpec::Container { env, .. } => env.as_ref(),
            ExecutionSpec::Process(p) => p.env.as_ref(),
        }
    }

    pub fn working_dir(&self) -> Option<&str> {
        match &self.0 {
            ExecutionSpec::Container { working_dir, .. } => working_dir.as_deref(),
            ExecutionSpec::Process(p) => p.working_dir.as_deref(),
        }
    }

    fn validate_strings(&self) -> Result<(), JobSpecError> {
        if self.command().is_some_and(|c| c.contains('\0'))
            || self.args().iter().any(|a| a.contains('\0'))
            || self.working_dir().is_some_and(|d| d.contains('\0'))
            || self.env().is_some_and(|env| {
                env.iter().any(|(key, value)| {
                    key.is_empty() || key.contains(['=', '\0']) || value.contains('\0')
                })
            })
        {
            return Err(JobSpecError::InvalidExecution);
        }
        Ok(())
    }

    fn validate(&self) -> Result<(), JobSpecError> {
        if let ExecutionSpec::Container {
            image,
            command,
            args,
            ..
        } = &self.0
        {
            let valid_image = image.len() <= MAX_IMAGE_BYTES
                && image
                    .as_bytes()
                    .first()
                    .is_some_and(u8::is_ascii_alphanumeric)
                && image
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"._-/:@".contains(&c))
                && !image.contains("//")
                && !image.ends_with(['/', ':', '@']);
            if !valid_image
                || (command.is_none() && args.is_some())
                || self.working_dir().is_some_and(|dir| !dir.starts_with('/'))
            {
                return Err(JobSpecError::InvalidExecution);
            }
        }
        if self
            .command()
            .is_some_and(|command| command.trim().is_empty())
        {
            return Err(JobSpecError::EmptyCommand);
        }
        if self
            .working_dir()
            .is_some_and(|working_dir| working_dir.trim().is_empty())
        {
            return Err(JobSpecError::EmptyWorkingDirectory);
        }
        ensure_within_limit(
            self.command().map_or(0, str::len),
            MAX_COMMAND_BYTES,
            |actual_bytes, max_bytes| JobSpecError::CommandTooLong {
                actual_bytes,
                max_bytes,
            },
        )?;

        // Count one separator byte per argument so empty arguments also consume budget.
        let arguments_bytes = self
            .args()
            .iter()
            .map(|argument| argument.len().saturating_add(1))
            .fold(0usize, usize::saturating_add);
        ensure_within_limit(
            arguments_bytes,
            MAX_ARGUMENTS_BYTES,
            |actual_bytes, max_bytes| JobSpecError::ArgumentsTooLong {
                actual_bytes,
                max_bytes,
            },
        )?;

        if let Some(env) = self.env() {
            // Count two separator bytes per pair in addition to key and value bytes.
            let environment_bytes = env
                .iter()
                .map(|(key, value)| key.len().saturating_add(value.len()).saturating_add(2))
                .fold(0usize, usize::saturating_add);
            ensure_within_limit(
                environment_bytes,
                MAX_ENVIRONMENT_BYTES,
                |actual_bytes, max_bytes| JobSpecError::EnvironmentTooLong {
                    actual_bytes,
                    max_bytes,
                },
            )?;
        }

        if let Some(working_dir) = self.working_dir() {
            ensure_within_limit(
                working_dir.len(),
                MAX_WORKING_DIR_BYTES,
                |actual_bytes, max_bytes| JobSpecError::WorkingDirectoryTooLong {
                    actual_bytes,
                    max_bytes,
                },
            )?;
        }

        Ok(())
    }
}

impl<'de> Deserialize<'de> for JobSpec {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        JobSpecInput::deserialize(deserializer)?
            .into_job_spec()
            .map_err(de::Error::custom)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum JobSpecError {
    InvalidExecution,
    EmptyCommand,
    EmptyWorkingDirectory,
    CommandTooLong {
        actual_bytes: usize,
        max_bytes: usize,
    },
    ArgumentsTooLong {
        actual_bytes: usize,
        max_bytes: usize,
    },
    EnvironmentTooLong {
        actual_bytes: usize,
        max_bytes: usize,
    },
    WorkingDirectoryTooLong {
        actual_bytes: usize,
        max_bytes: usize,
    },
}

impl JobSpecError {
    pub const fn code(&self) -> &'static str {
        match self {
            Self::InvalidExecution => "invalid_execution",
            Self::EmptyCommand => "empty_command",
            Self::EmptyWorkingDirectory => "empty_working_directory",
            Self::CommandTooLong { .. } => "command_too_long",
            Self::ArgumentsTooLong { .. } => "arguments_too_long",
            Self::EnvironmentTooLong { .. } => "environment_too_long",
            Self::WorkingDirectoryTooLong { .. } => "working_directory_too_long",
        }
    }
}

impl fmt::Display for JobSpecError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidExecution => formatter.write_str("invalid execution specification"),
            Self::EmptyCommand => formatter.write_str("command must not be empty"),
            Self::EmptyWorkingDirectory => {
                formatter.write_str("working directory must not be empty")
            }
            Self::CommandTooLong {
                actual_bytes,
                max_bytes,
            } => write!(
                formatter,
                "command uses {actual_bytes} bytes; limit is {max_bytes} bytes"
            ),
            Self::ArgumentsTooLong {
                actual_bytes,
                max_bytes,
            } => write!(
                formatter,
                "arguments use {actual_bytes} bytes; limit is {max_bytes} bytes"
            ),
            Self::EnvironmentTooLong {
                actual_bytes,
                max_bytes,
            } => write!(
                formatter,
                "environment uses {actual_bytes} bytes; limit is {max_bytes} bytes"
            ),
            Self::WorkingDirectoryTooLong {
                actual_bytes,
                max_bytes,
            } => write!(
                formatter,
                "working directory uses {actual_bytes} bytes; limit is {max_bytes} bytes"
            ),
        }
    }
}

impl Error for JobSpecError {}

fn ensure_within_limit(
    actual_bytes: usize,
    max_bytes: usize,
    make_error: fn(usize, usize) -> JobSpecError,
) -> Result<(), JobSpecError> {
    if actual_bytes <= max_bytes {
        Ok(())
    } else {
        Err(make_error(actual_bytes, max_bytes))
    }
}

struct UniqueEnvironment(BTreeMap<String, String>);

impl<'de> Deserialize<'de> for UniqueEnvironment {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct EnvironmentVisitor;

        impl<'de> Visitor<'de> for EnvironmentVisitor {
            type Value = UniqueEnvironment;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("an object with unique environment keys")
            }

            fn visit_map<A>(self, mut access: A) -> Result<Self::Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                let mut environment = BTreeMap::new();
                while let Some((key, value)) = access.next_entry::<String, String>()? {
                    if environment.insert(key, value).is_some() {
                        return Err(de::Error::custom("duplicate environment key"));
                    }
                }
                Ok(UniqueEnvironment(environment))
            }
        }

        deserializer.deserialize_map(EnvironmentVisitor)
    }
}

fn deserialize_environment<'de, D>(
    deserializer: D,
) -> Result<Option<BTreeMap<String, String>>, D::Error>
where
    D: Deserializer<'de>,
{
    Option::<UniqueEnvironment>::deserialize(deserializer)
        .map(|environment| environment.map(|unique| unique.0))
}

#[cfg(test)]
mod tests {
    use super::{
        JobSpec, JobSpecError, MAX_ARGUMENTS_BYTES, MAX_COMMAND_BYTES, MAX_ENVIRONMENT_BYTES,
        MAX_WORKING_DIR_BYTES,
    };
    use std::collections::BTreeMap;

    #[test]
    fn preserves_argument_order_and_round_trips_user_fields() {
        let spec = JobSpec::new(
            "program",
            vec!["first".into(), "second".into()],
            Some(BTreeMap::from([("MODE".into(), "fast".into())])),
            Some("/work".into()),
        )
        .unwrap();

        assert_eq!(spec.command(), Some("program"));
        assert_eq!(spec.args(), ["first", "second"]);
        assert_eq!(spec.env().unwrap().get("MODE").unwrap(), "fast");
        assert_eq!(spec.working_dir(), Some("/work"));

        let json = serde_json::to_string(&spec).unwrap();
        assert_eq!(
            json,
            r#"{"command":"program","args":["first","second"],"env":{"MODE":"fast"},"working_dir":"/work"}"#
        );
        let decoded: JobSpec = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded, spec);
    }

    #[test]
    fn command_is_required_and_args_default_to_an_empty_list() {
        let missing_command = serde_json::from_str::<JobSpec>(r#"{"args":[]}"#);
        assert!(missing_command.is_err());

        let spec: JobSpec = serde_json::from_str(r#"{"command":"program"}"#).unwrap();
        assert!(spec.args().is_empty());
        assert!(spec.env().is_none());
        assert!(spec.working_dir().is_none());
    }

    #[test]
    fn rejects_empty_commands_in_constructor_and_deserialization() {
        let error = JobSpec::new(" \t\n", vec![], None, None).unwrap_err();
        assert_eq!(error, JobSpecError::EmptyCommand);
        assert_eq!(error.code(), "empty_command");

        let error = serde_json::from_str::<JobSpec>(r#"{"command":"  "}"#).unwrap_err();
        assert_eq!(error.to_string(), JobSpecError::EmptyCommand.to_string());
    }

    #[test]
    fn rejects_blank_working_directory_with_a_stable_code() {
        let error = JobSpec::new("program", vec![], None, Some(" \t".into())).unwrap_err();
        assert_eq!(error, JobSpecError::EmptyWorkingDirectory);
        assert_eq!(error.code(), "empty_working_directory");
    }

    #[test]
    fn job_spec_errors_have_stable_codes() {
        let errors = [
            (JobSpecError::EmptyCommand, "empty_command"),
            (
                JobSpecError::EmptyWorkingDirectory,
                "empty_working_directory",
            ),
            (
                JobSpecError::CommandTooLong {
                    actual_bytes: 2,
                    max_bytes: 1,
                },
                "command_too_long",
            ),
            (
                JobSpecError::ArgumentsTooLong {
                    actual_bytes: 2,
                    max_bytes: 1,
                },
                "arguments_too_long",
            ),
            (
                JobSpecError::EnvironmentTooLong {
                    actual_bytes: 2,
                    max_bytes: 1,
                },
                "environment_too_long",
            ),
            (
                JobSpecError::WorkingDirectoryTooLong {
                    actual_bytes: 2,
                    max_bytes: 1,
                },
                "working_directory_too_long",
            ),
        ];

        for (error, expected_code) in errors {
            assert_eq!(error.code(), expected_code);
        }
    }

    #[test]
    fn preserves_shell_metacharacters_as_literal_input() {
        let spec = JobSpec::new(
            "program; $HOME",
            vec!["$(touch marker)".into(), "two words".into()],
            None,
            None,
        )
        .unwrap();

        assert_eq!(spec.command(), Some("program; $HOME"));
        assert_eq!(spec.args(), ["$(touch marker)", "two words"]);
    }

    #[test]
    fn rejects_duplicate_environment_keys() {
        let result = serde_json::from_str::<JobSpec>(
            r#"{"command":"program","env":{"MODE":"fast","MODE":"safe"}}"#,
        );

        assert!(result.is_err());
    }

    #[test]
    fn rejects_unknown_runtime_fields_and_oversized_deserialized_values() {
        let runtime_field =
            serde_json::from_str::<JobSpec>(r#"{"command":"program","status":"pending"}"#);
        assert!(runtime_field.is_err());

        let oversized_command =
            format!("{{\"command\":\"{}\"}}", "x".repeat(MAX_COMMAND_BYTES + 1));
        assert!(serde_json::from_str::<JobSpec>(&oversized_command).is_err());
    }

    #[test]
    fn empty_arguments_still_consume_the_aggregate_budget() {
        assert!(
            JobSpec::new(
                "program",
                vec![String::new(); MAX_ARGUMENTS_BYTES],
                None,
                None
            )
            .is_ok()
        );
        assert_eq!(
            JobSpec::new(
                "program",
                vec![String::new(); MAX_ARGUMENTS_BYTES + 1],
                None,
                None
            )
            .unwrap_err(),
            JobSpecError::ArgumentsTooLong {
                actual_bytes: MAX_ARGUMENTS_BYTES + 1,
                max_bytes: MAX_ARGUMENTS_BYTES,
            }
        );
    }

    #[test]
    fn enforces_utf8_byte_limits_including_exact_boundaries() {
        let at_limit = JobSpec::new(
            "é".repeat(MAX_COMMAND_BYTES / 2),
            vec!["é".repeat((MAX_ARGUMENTS_BYTES - 2) / 2) + "x"],
            Some(BTreeMap::from([(
                "К".into(),
                "é".repeat((MAX_ENVIRONMENT_BYTES - 4) / 2),
            )])),
            Some("é".repeat(MAX_WORKING_DIR_BYTES / 2)),
        );
        assert!(at_limit.is_ok());

        let one_byte_over_limit = [
            (
                JobSpec::new("é".repeat(MAX_COMMAND_BYTES / 2) + "x", vec![], None, None),
                JobSpecError::CommandTooLong {
                    actual_bytes: MAX_COMMAND_BYTES + 1,
                    max_bytes: MAX_COMMAND_BYTES,
                },
            ),
            (
                JobSpec::new(
                    "program",
                    vec!["é".repeat(MAX_ARGUMENTS_BYTES / 2)],
                    None,
                    None,
                ),
                JobSpecError::ArgumentsTooLong {
                    actual_bytes: MAX_ARGUMENTS_BYTES + 1,
                    max_bytes: MAX_ARGUMENTS_BYTES,
                },
            ),
            (
                JobSpec::new(
                    "program",
                    vec![],
                    Some(BTreeMap::from([(
                        "К".into(),
                        "é".repeat((MAX_ENVIRONMENT_BYTES - 4) / 2) + "x",
                    )])),
                    None,
                ),
                JobSpecError::EnvironmentTooLong {
                    actual_bytes: MAX_ENVIRONMENT_BYTES + 1,
                    max_bytes: MAX_ENVIRONMENT_BYTES,
                },
            ),
            (
                JobSpec::new(
                    "program",
                    vec![],
                    None,
                    Some("é".repeat(MAX_WORKING_DIR_BYTES / 2) + "x"),
                ),
                JobSpecError::WorkingDirectoryTooLong {
                    actual_bytes: MAX_WORKING_DIR_BYTES + 1,
                    max_bytes: MAX_WORKING_DIR_BYTES,
                },
            ),
        ];
        for (result, expected) in one_byte_over_limit {
            assert_eq!(result.unwrap_err(), expected);
        }
    }

    #[test]
    fn image_reference_checks_path_registry_tag_and_digest() {
        let valid = |image: &str| {
            serde_json::from_value::<JobSpec>(serde_json::json!({
                "execution":{"type":"container","image":image}
            }))
        };
        for invalid in [
            "repo/../app",
            "a/./b",
            "a/_x",
            "a/b.",
            "a/b___c",
            "BadName",
            "repo:tag:tag",
            "repo:-tag",
            "a:65536/app",
            "a:0/app",
            "host:notaport/app",
            "host..org/path",
            "user:token@host/app",
            "app@sha256:123",
            "repo@x@y",
            &format!("app:{}", "t".repeat(129)),
            &format!("repo@sha256:{}", "Z".repeat(64)),
        ] {
            assert!(valid(invalid).is_err(), "{invalid}");
        }
        for ok in [
            "example.org:443/team/a__b---c.d:V1",
            "local/app",
            "host:1/a",
            "demo:_",
            &"a".repeat(255),
            &format!("demo:{}", "T".repeat(128)),
        ] {
            assert!(valid(ok).is_ok(), "{ok}");
        }
        let digest = format!("sha256:{}", "f".repeat(64));
        let spec = valid(&format!("localhost:5000/team/demo:v1@{digest}")).unwrap();
        let parsed = spec.container_image().unwrap();
        assert_eq!(parsed.repository, "localhost:5000/team/demo");
        assert_eq!(parsed.selector, digest);
    }

    #[test]
    fn container_accepts_exact_byte_limits_and_rejects_overflow() {
        use serde_json::json;
        let payload = |extra| {
            json!({"execution":{"type":"container","image":"demo",
            "command":"x".repeat(MAX_COMMAND_BYTES),
            "working_dir":format!("/{}","x".repeat(MAX_WORKING_DIR_BYTES-1)),
            "args":["x".repeat(MAX_ARGUMENTS_BYTES-1)],
            "env":{"A":"x".repeat(MAX_ENVIRONMENT_BYTES-3+extra)}}})
        };
        assert!(serde_json::from_value::<JobSpec>(payload(0usize)).is_ok());
        assert!(serde_json::from_value::<JobSpec>(payload(1usize)).is_err());
    }

    #[test]
    fn tagged_process_normalizes_to_legacy_and_image_defaults_survive_roundtrip() {
        let process: JobSpec =
            serde_json::from_str(r#"{"execution":{"type":"process","command":"echo"}}"#).unwrap();
        assert_eq!(process, JobSpec::new("echo", vec![], None, None).unwrap());
        assert_eq!(
            serde_json::to_value(process).unwrap(),
            serde_json::json!({"command":"echo","args":[],"env":null,"working_dir":null})
        );
        let container: JobSpec = serde_json::from_str(
            r#"{"execution":{"type":"container","image":"localhost:5000/demo:v1"}}"#,
        )
        .unwrap();
        assert_eq!(container.command(), None);
        assert_eq!(container.process_command(), None);
        assert!(container.env().is_none());
        let wire = serde_json::to_value(&container).unwrap();
        assert_eq!(
            wire,
            serde_json::json!({"execution":{"type":"container","image":"localhost:5000/demo:v1","env":null,"working_dir":null}})
        );
        assert_eq!(serde_json::from_value::<JobSpec>(wire).unwrap(), container);
    }

    #[test]
    fn invalid_or_ambiguous_execution_cannot_enter_the_queue() {
        use serde_json::json;
        let base = json!({"type":"container","image":"test:v1"});
        for extra in [
            json!({"image":" "}),
            json!({"image":"x".repeat(super::MAX_IMAGE_BYTES+1)}),
            json!({"image":"x;echo"}),
            json!({"image":"https://host/x"}),
            json!({"command":" "}),
            json!({"args":[]}),
            json!({"args":["x"]}),
            json!({"command":"echo","args":["a\0b"]}),
            json!({"command":"echo","args":["x".repeat(MAX_ARGUMENTS_BYTES)]}),
            json!({"working_dir":"relative"}),
            json!({"working_dir":"/a\0b"}),
            json!({"env":{"":"bad"}}),
            json!({"env":{"A=B":"bad"}}),
            json!({"env":{"X":"a\0b"}}),
            json!({"env":{"X":"a".repeat(MAX_ENVIRONMENT_BYTES)}}),
            json!({"privileged":true}),
            json!({"binds":["/:/host"]}),
            json!({"mounts":[{"source":"/var/run/docker.sock"}]}),
            json!({"network_mode":"host"}),
            json!({"devices":["/dev/test"]}),
            json!({"cap_add":["ALL"]}),
            json!({"HostConfig":{"Privileged":true}}),
            json!({"registry_auth":"private"}),
            json!({"pull_timeout":0}),
            json!({"output_limit":999999}),
            json!({"memory":1}),
            json!({"cpu":1}),
            json!({"type":"unknown"}),
        ] {
            let mut execution = base.clone();
            execution
                .as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            assert!(serde_json::from_value::<JobSpec>(json!({"execution":execution})).is_err());
        }
        for flat in ["command", "args", "env", "working_dir"] {
            assert!(
                serde_json::from_value::<JobSpec>(json!({"execution":base, (flat):null})).is_err()
            );
        }
        for bad in [
            r#"{"execution":{"type":"container","image":"test","env":{"A":"one","\u0041":"two"}}}"#,
            r#"{"execution":{"type":"process","command":"x","image":"test"}}"#,
            r#"{"command":"echo","execution":{"type":"container","image":"test"}}"#,
            r#"{"command":"echo","execution":{"type":"process","command":"x"}}"#,
        ] {
            assert!(serde_json::from_str::<JobSpec>(bad).is_err(), "{bad}");
        }
    }
}
