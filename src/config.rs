//! Configuration resolution and validation for CLI modes.

use crate::worker::working_directory::{WorkingDirectoryError, resolve_job_working_directory};
use std::{
    env,
    error::Error,
    ffi::{OsStr, OsString},
    fmt, fs, io,
    net::{Ipv4Addr, SocketAddr, SocketAddrV4},
    path::{Path, PathBuf},
    str::FromStr,
    time::Duration,
};

pub(crate) const ENV_SERVER_ADDR: &str = "MAESTRO_SERVER_ADDR";
pub(crate) const ENV_AGENT_ADDRESS: &str = "MAESTRO_AGENT_ADDRESS";
pub(crate) const ENV_BIND_ADDR: &str = "MAESTRO_BIND_ADDR";
pub(crate) const ENV_HEARTBEAT_INTERVAL_SECS: &str = "MAESTRO_HEARTBEAT_INTERVAL_SECS";
pub(crate) const ENV_POLL_INTERVAL_SECS: &str = "MAESTRO_POLL_INTERVAL_SECS";
pub(crate) const ENV_LIVENESS_TIMEOUT_SECS: &str = "MAESTRO_LIVENESS_TIMEOUT_SECS";
pub(crate) const ENV_ASSIGNMENT_TIMEOUT_SECS: &str = "MAESTRO_ASSIGNMENT_TIMEOUT_SECS";
pub(crate) const ENV_SCHEDULER_INTERVAL_SECS: &str = "MAESTRO_SCHEDULER_INTERVAL_SECS";
pub(crate) const ENV_WORKING_DIR: &str = "MAESTRO_WORKING_DIR";

pub(crate) const DEFAULT_WORKING_DIR_TEXT: &str = ".";
pub(crate) const DEFAULT_HEARTBEAT_INTERVAL_SECS: u64 = 5;
pub(crate) const DEFAULT_POLL_INTERVAL_SECS: u64 = 1;
pub(crate) const DEFAULT_LIVENESS_TIMEOUT_SECS: u64 = 30;
pub(crate) const DEFAULT_ASSIGNMENT_TIMEOUT_SECS: u64 = 30;
pub(crate) const DEFAULT_SCHEDULER_INTERVAL_SECS: u64 = 1;

pub(crate) const HELP_SERVER_ADDR: &str =
    "Control-plane address (default: 127.0.0.1:8080; env: MAESTRO_SERVER_ADDR)";
pub(crate) const HELP_AGENT_ADDRESS: &str =
    "Opaque agent label (env: MAESTRO_AGENT_ADDRESS; default: agent-process-<pid>)";
pub(crate) const HELP_BIND_ADDR: &str =
    "Bind address (default: 127.0.0.1:8080; env: MAESTRO_BIND_ADDR)";
pub(crate) const HELP_HEARTBEAT_INTERVAL: &str =
    "Heartbeat interval in seconds (default: 5; env: MAESTRO_HEARTBEAT_INTERVAL_SECS)";
pub(crate) const HELP_POLL_INTERVAL: &str =
    "Assignment polling interval in seconds (default: 1; env: MAESTRO_POLL_INTERVAL_SECS)";
pub(crate) const HELP_LIVENESS_TIMEOUT: &str =
    "Agent liveness timeout in seconds (default: 30; env: MAESTRO_LIVENESS_TIMEOUT_SECS)";
pub(crate) const HELP_ASSIGNMENT_TIMEOUT: &str =
    "Assignment delivery timeout in seconds (default: 30; env: MAESTRO_ASSIGNMENT_TIMEOUT_SECS)";
pub(crate) const HELP_SCHEDULER_INTERVAL: &str =
    "Scheduler tick interval in seconds (default: 1; env: MAESTRO_SCHEDULER_INTERVAL_SECS)";
pub(crate) const HELP_WORKING_DIR: &str =
    "Agent working directory (default: .; env: MAESTRO_WORKING_DIR)";

const DEFAULT_SERVER_ADDR: SocketAddr =
    SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 8080));
const DEFAULT_BIND_ADDR: SocketAddr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 8080));

#[derive(Debug, Default)]
pub(crate) struct Environment {
    server_addr: Option<OsString>,
    agent_address: Option<OsString>,
    bind_addr: Option<OsString>,
    heartbeat_interval_secs: Option<OsString>,
    poll_interval_secs: Option<OsString>,
    liveness_timeout_secs: Option<OsString>,
    assignment_timeout_secs: Option<OsString>,
    state_db: Option<OsString>,
    scheduler_interval_secs: Option<OsString>,
    working_dir: Option<OsString>,
}

impl Environment {
    pub(crate) fn from_process() -> Self {
        Self {
            server_addr: env::var_os(ENV_SERVER_ADDR),
            agent_address: env::var_os(ENV_AGENT_ADDRESS),
            bind_addr: env::var_os(ENV_BIND_ADDR),
            heartbeat_interval_secs: env::var_os(ENV_HEARTBEAT_INTERVAL_SECS),
            poll_interval_secs: env::var_os(ENV_POLL_INTERVAL_SECS),
            liveness_timeout_secs: env::var_os(ENV_LIVENESS_TIMEOUT_SECS),
            assignment_timeout_secs: env::var_os(ENV_ASSIGNMENT_TIMEOUT_SECS),
            state_db: env::var_os("MAESTRO_STATE_DB"),
            scheduler_interval_secs: env::var_os(ENV_SCHEDULER_INTERVAL_SECS),
            working_dir: env::var_os(ENV_WORKING_DIR),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct ServerConfig {
    pub(crate) state_db: PathBuf,
    pub(crate) bind_addr: SocketAddr,
    pub(crate) liveness_timeout: Duration,
    pub(crate) assignment_timeout: Duration,
    pub(crate) scheduler_interval: Duration,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct AgentConfig {
    pub(crate) server_addr: SocketAddr,
    pub(crate) agent_address: String,
    pub(crate) heartbeat_interval: Duration,
    pub(crate) poll_interval: Duration,
    pub(crate) working_dir: PathBuf,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct ClientConfig {
    pub(crate) server_addr: SocketAddr,
}

#[derive(Debug)]
pub(crate) enum ConfigError {
    InvalidValue { setting: &'static str },
    ZeroDuration { setting: &'static str },
    WorkingDirectoryNotDirectory,
    WorkingDirectoryIo { source: io::Error },
    WorkingDirectoryResolution { source: WorkingDirectoryError },
}

impl fmt::Display for ConfigError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidValue { setting } => write!(formatter, "invalid value for {setting}"),
            Self::ZeroDuration { setting } => {
                write!(formatter, "{setting} must be greater than zero")
            }
            Self::WorkingDirectoryNotDirectory => {
                formatter.write_str("agent working directory must be a directory")
            }
            Self::WorkingDirectoryIo { .. } => {
                formatter.write_str("agent working directory could not be created or accessed")
            }
            Self::WorkingDirectoryResolution { source } => write!(
                formatter,
                "agent working directory could not be accessed ({})",
                source.code()
            ),
        }
    }
}

impl Error for ConfigError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::WorkingDirectoryIo { source } => Some(source),
            Self::WorkingDirectoryResolution { source } => Some(source),
            Self::InvalidValue { .. }
            | Self::ZeroDuration { .. }
            | Self::WorkingDirectoryNotDirectory => None,
        }
    }
}

pub(crate) fn server(
    cli_bind_addr: Option<SocketAddr>,
    cli_liveness_timeout_secs: Option<u64>,
    cli_assignment_timeout_secs: Option<u64>,
    cli_scheduler_interval_secs: Option<u64>,
    cli_db: Option<PathBuf>,
    environment: &Environment,
) -> Result<ServerConfig, ConfigError> {
    let bind_addr = resolve_value(
        cli_bind_addr,
        environment.bind_addr.as_deref(),
        DEFAULT_BIND_ADDR,
        ENV_BIND_ADDR,
    )?;
    let liveness_timeout_secs = resolve_value(
        cli_liveness_timeout_secs,
        environment.liveness_timeout_secs.as_deref(),
        DEFAULT_LIVENESS_TIMEOUT_SECS,
        ENV_LIVENESS_TIMEOUT_SECS,
    )?;
    let assignment_timeout_secs = resolve_value(
        cli_assignment_timeout_secs,
        environment.assignment_timeout_secs.as_deref(),
        DEFAULT_ASSIGNMENT_TIMEOUT_SECS,
        ENV_ASSIGNMENT_TIMEOUT_SECS,
    )?;
    let scheduler_interval_secs = resolve_value(
        cli_scheduler_interval_secs,
        environment.scheduler_interval_secs.as_deref(),
        DEFAULT_SCHEDULER_INTERVAL_SECS,
        ENV_SCHEDULER_INTERVAL_SECS,
    )?;

    let state_db = cli_db
        .or_else(|| environment.state_db.as_ref().map(PathBuf::from))
        .unwrap_or_else(|| "maestro.db".into());
    if state_db.as_os_str().is_empty() || state_db == Path::new(":memory:") {
        return Err(ConfigError::InvalidValue {
            setting: "MAESTRO_STATE_DB",
        });
    }
    Ok(ServerConfig {
        state_db,
        bind_addr,
        liveness_timeout: positive_duration(liveness_timeout_secs, ENV_LIVENESS_TIMEOUT_SECS)?,
        assignment_timeout: positive_duration(
            assignment_timeout_secs,
            ENV_ASSIGNMENT_TIMEOUT_SECS,
        )?,
        scheduler_interval: positive_duration(
            scheduler_interval_secs,
            ENV_SCHEDULER_INTERVAL_SECS,
        )?,
    })
}

pub(crate) fn agent(
    cli_server_addr: Option<SocketAddr>,
    cli_agent_address: Option<String>,
    cli_heartbeat_interval_secs: Option<u64>,
    cli_poll_interval_secs: Option<u64>,
    cli_working_dir: Option<PathBuf>,
    environment: &Environment,
) -> Result<AgentConfig, ConfigError> {
    let server_addr = resolve_value(
        cli_server_addr,
        environment.server_addr.as_deref(),
        DEFAULT_SERVER_ADDR,
        ENV_SERVER_ADDR,
    )?;
    let agent_address = match cli_agent_address {
        Some(address) => address,
        None => match environment.agent_address.as_deref() {
            Some(value) => value
                .to_str()
                .ok_or(ConfigError::InvalidValue {
                    setting: "agent address",
                })?
                .to_owned(),
            None => format!("agent-process-{}", std::process::id()),
        },
    };
    if agent_address.trim().is_empty() {
        return Err(ConfigError::InvalidValue {
            setting: "agent address",
        });
    }
    let heartbeat_interval_secs = resolve_value(
        cli_heartbeat_interval_secs,
        environment.heartbeat_interval_secs.as_deref(),
        DEFAULT_HEARTBEAT_INTERVAL_SECS,
        ENV_HEARTBEAT_INTERVAL_SECS,
    )?;
    let poll_interval_secs = resolve_value(
        cli_poll_interval_secs,
        environment.poll_interval_secs.as_deref(),
        DEFAULT_POLL_INTERVAL_SECS,
        ENV_POLL_INTERVAL_SECS,
    )?;
    let working_dir = cli_working_dir
        .or_else(|| environment.working_dir.as_deref().map(PathBuf::from))
        .unwrap_or_else(|| PathBuf::from(DEFAULT_WORKING_DIR_TEXT));

    Ok(AgentConfig {
        server_addr,
        agent_address,
        heartbeat_interval: positive_duration(
            heartbeat_interval_secs,
            ENV_HEARTBEAT_INTERVAL_SECS,
        )?,
        poll_interval: positive_duration(poll_interval_secs, ENV_POLL_INTERVAL_SECS)?,
        working_dir: ensure_working_directory(&working_dir)?,
    })
}

pub(crate) fn client(
    cli_server_addr: Option<SocketAddr>,
    environment: &Environment,
) -> Result<ClientConfig, ConfigError> {
    Ok(ClientConfig {
        server_addr: resolve_value(
            cli_server_addr,
            environment.server_addr.as_deref(),
            DEFAULT_SERVER_ADDR,
            ENV_SERVER_ADDR,
        )?,
    })
}

fn resolve_value<T>(
    cli_value: Option<T>,
    env_value: Option<&OsStr>,
    default: T,
    setting: &'static str,
) -> Result<T, ConfigError>
where
    T: FromStr,
{
    if let Some(value) = cli_value {
        return Ok(value);
    }

    let Some(value) = env_value else {
        return Ok(default);
    };
    let value = value
        .to_str()
        .ok_or(ConfigError::InvalidValue { setting })?;
    value
        .parse()
        .map_err(|_| ConfigError::InvalidValue { setting })
}

fn positive_duration(seconds: u64, setting: &'static str) -> Result<Duration, ConfigError> {
    if seconds == 0 {
        return Err(ConfigError::ZeroDuration { setting });
    }
    Ok(Duration::from_secs(seconds))
}

fn ensure_working_directory(path: &Path) -> Result<PathBuf, ConfigError> {
    match fs::metadata(path) {
        Ok(metadata) if !metadata.is_dir() => {
            return Err(ConfigError::WorkingDirectoryNotDirectory);
        }
        Ok(_) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            fs::create_dir_all(path)
                .map_err(|source| ConfigError::WorkingDirectoryIo { source })?;
        }
        Err(source) => return Err(ConfigError::WorkingDirectoryIo { source }),
    }

    let metadata =
        fs::metadata(path).map_err(|source| ConfigError::WorkingDirectoryIo { source })?;
    if !metadata.is_dir() {
        return Err(ConfigError::WorkingDirectoryNotDirectory);
    }
    resolve_job_working_directory(Path::new("."), Some(path))
        .map_err(|source| ConfigError::WorkingDirectoryResolution { source })
}

#[cfg(test)]
mod tests {
    use super::{
        AgentConfig, ConfigError, DEFAULT_ASSIGNMENT_TIMEOUT_SECS, DEFAULT_BIND_ADDR,
        DEFAULT_HEARTBEAT_INTERVAL_SECS, DEFAULT_LIVENESS_TIMEOUT_SECS, DEFAULT_POLL_INTERVAL_SECS,
        DEFAULT_SCHEDULER_INTERVAL_SECS, DEFAULT_SERVER_ADDR, DEFAULT_WORKING_DIR_TEXT,
        ENV_SERVER_ADDR, Environment, agent, client, server,
    };
    use std::{
        ffi::OsString,
        net::{Ipv4Addr, SocketAddr, SocketAddrV4},
        path::PathBuf,
        time::Duration,
    };

    fn address(port: u16) -> SocketAddr {
        SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, port))
    }

    #[test]
    fn resolves_defaults_for_all_modes() {
        let environment = Environment::default();
        let server_config =
            server(None, None, None, None, None, &environment).expect("defaults are valid");
        let client_config = client(None, &environment).expect("defaults are valid");
        let agent_config =
            agent(None, None, None, None, None, &environment).expect("defaults are valid");

        assert_eq!(server_config.bind_addr, DEFAULT_BIND_ADDR);
        assert_eq!(
            server_config.assignment_timeout,
            Duration::from_secs(DEFAULT_ASSIGNMENT_TIMEOUT_SECS)
        );
        assert_eq!(
            server_config.scheduler_interval,
            Duration::from_secs(DEFAULT_SCHEDULER_INTERVAL_SECS)
        );
        let server_config_debug = format!("{server_config:?}");
        assert!(server_config_debug.contains("assignment_timeout:"));
        assert!(server_config_debug.contains("scheduler_interval:"));
        assert_eq!(
            server_config.liveness_timeout,
            Duration::from_secs(DEFAULT_LIVENESS_TIMEOUT_SECS)
        );
        assert_eq!(client_config.server_addr, DEFAULT_SERVER_ADDR);
        assert_eq!(agent_config.server_addr, DEFAULT_SERVER_ADDR);
        assert_eq!(
            agent_config.heartbeat_interval,
            Duration::from_secs(DEFAULT_HEARTBEAT_INTERVAL_SECS)
        );
        assert_eq!(
            agent_config.poll_interval,
            Duration::from_secs(DEFAULT_POLL_INTERVAL_SECS)
        );
        assert_eq!(
            agent_config.working_dir,
            PathBuf::from(DEFAULT_WORKING_DIR_TEXT)
                .canonicalize()
                .expect("default directory should exist")
        );
    }

    #[test]
    fn agent_config_uses_process_scoped_default_address() {
        let environment = Environment::default();
        let agent_config = agent(None, None, None, None, None, &environment)
            .expect("default agent configuration is valid");

        assert_eq!(
            agent_config.agent_address,
            format!("agent-process-{}", std::process::id())
        );
    }

    #[test]
    fn agent_address_environment_value_is_used_and_cli_overrides_it() {
        let environment = Environment {
            agent_address: Some(OsString::from("environment-agent")),
            ..Environment::default()
        };

        let environment_config = agent(None, None, None, None, None, &environment)
            .expect("environment agent address is valid");
        let cli_config = agent(
            None,
            Some("cli-agent".to_owned()),
            None,
            None,
            None,
            &environment,
        )
        .expect("CLI agent address overrides the environment");

        assert_eq!(environment_config.agent_address, "environment-agent");
        assert_eq!(cli_config.agent_address, "cli-agent");

        let invalid_environment = Environment {
            agent_address: Some(OsString::from(" \t\n")),
            ..Environment::default()
        };
        let cli_config = agent(
            None,
            Some("cli-agent".to_owned()),
            None,
            None,
            None,
            &invalid_environment,
        )
        .expect("CLI agent address overrides an invalid environment value");
        assert_eq!(cli_config.agent_address, "cli-agent");
    }

    #[test]
    fn blank_agent_address_is_rejected_without_echoing_value() {
        let environment = Environment::default();
        for address in ["", " \t\n"] {
            let error = agent(
                None,
                Some(address.to_owned()),
                None,
                None,
                None,
                &environment,
            )
            .expect_err("blank or whitespace-only address is invalid");

            assert!(error.to_string().contains("agent address"));
            assert!(!error.to_string().contains('\n'));
        }

        let environment = Environment {
            agent_address: Some(OsString::from(" \t\n")),
            ..Environment::default()
        };
        let error = agent(None, None, None, None, None, &environment)
            .expect_err("whitespace-only environment address is invalid");

        assert!(error.to_string().contains("agent address"));
        assert!(!error.to_string().contains('\n'));
    }

    #[cfg(unix)]
    #[test]
    fn non_utf8_agent_address_environment_value_is_rejected_safely() {
        use std::os::unix::ffi::OsStringExt;

        let environment = Environment {
            agent_address: Some(OsString::from_vec(vec![0xff, 0xfe])),
            ..Environment::default()
        };
        let error = agent(None, None, None, None, None, &environment)
            .expect_err("non-UTF-8 agent address is invalid");

        assert!(error.to_string().contains("agent address"));
        assert!(!error.to_string().contains('\u{fffd}'));
    }

    #[test]
    fn environment_overrides_defaults_and_cli_overrides_environment() {
        let environment = Environment {
            server_addr: Some(OsString::from("127.0.0.1:9000")),
            bind_addr: Some(OsString::from("127.0.0.1:9001")),
            heartbeat_interval_secs: Some(OsString::from("7")),
            poll_interval_secs: Some(OsString::from("3")),
            liveness_timeout_secs: Some(OsString::from("21")),
            assignment_timeout_secs: Some(OsString::from("42")),
            scheduler_interval_secs: Some(OsString::from("2")),
            ..Environment::default()
        };

        let env_client = client(None, &environment).expect("environment value is valid");
        let cli_client = client(Some(address(9002)), &environment)
            .expect("CLI value should override environment");
        let server_config = server(None, None, None, None, None, &environment)
            .expect("environment values are valid");
        let cli_server_config = server(None, None, Some(11), Some(3), None, &environment)
            .expect("CLI values should override the environment");
        let agent_config = agent(None, None, None, None, None, &environment)
            .expect("environment values are valid");

        assert_eq!(env_client.server_addr, address(9000));
        assert_eq!(cli_client.server_addr, address(9002));
        assert_eq!(server_config.bind_addr, address(9001));
        assert_eq!(server_config.liveness_timeout, Duration::from_secs(21));
        assert_eq!(server_config.assignment_timeout, Duration::from_secs(42));
        assert_eq!(server_config.scheduler_interval, Duration::from_secs(2));
        assert_eq!(
            cli_server_config.assignment_timeout,
            Duration::from_secs(11)
        );
        assert_eq!(cli_server_config.scheduler_interval, Duration::from_secs(3));
        assert_eq!(agent_config.server_addr, address(9000));
        assert_eq!(agent_config.heartbeat_interval, Duration::from_secs(7));
        assert_eq!(agent_config.poll_interval, Duration::from_secs(3));
    }

    #[test]
    fn invalid_environment_values_are_rejected_without_echoing_them() {
        let environment = Environment {
            server_addr: Some(OsString::from("secret-invalid-address")),
            ..Environment::default()
        };

        let error = client(None, &environment).expect_err("invalid address must be rejected");

        assert_eq!(
            error.to_string(),
            format!("invalid value for {ENV_SERVER_ADDR}")
        );
        assert!(!error.to_string().contains("secret-invalid-address"));
    }

    #[test]
    fn cli_values_ignore_invalid_environment_values() {
        let environment = Environment {
            server_addr: Some(OsString::from("not-an-address")),
            ..Environment::default()
        };

        let config = client(Some(address(9003)), &environment)
            .expect("valid CLI address should override invalid environment");

        assert_eq!(config.server_addr, address(9003));
    }

    #[test]
    fn all_intervals_must_be_positive() {
        let environment = Environment::default();

        assert!(matches!(
            server(None, Some(0), None, None, None, &environment),
            Err(ConfigError::ZeroDuration { .. })
        ));
        assert!(matches!(
            server(None, None, Some(0), None, None, &environment),
            Err(ConfigError::ZeroDuration { .. })
        ));
        assert!(matches!(
            server(None, None, None, Some(0), None, &environment),
            Err(ConfigError::ZeroDuration { .. })
        ));
        assert!(matches!(
            agent(None, None, Some(0), None, None, &environment),
            Err(ConfigError::ZeroDuration { .. })
        ));
        assert!(matches!(
            agent(None, None, None, Some(0), None, &environment),
            Err(ConfigError::ZeroDuration { .. })
        ));

        let environment = Environment {
            poll_interval_secs: Some(OsString::from("0")),
            ..Environment::default()
        };
        assert!(matches!(
            agent(None, None, None, None, None, &environment),
            Err(ConfigError::ZeroDuration { .. })
        ));

        for environment in [
            Environment {
                assignment_timeout_secs: Some(OsString::from("0")),
                ..Environment::default()
            },
            Environment {
                scheduler_interval_secs: Some(OsString::from("0")),
                ..Environment::default()
            },
        ] {
            assert!(matches!(
                server(None, None, None, None, None, &environment),
                Err(ConfigError::ZeroDuration { .. })
            ));
        }
    }

    #[test]
    fn agent_config_contains_the_resolved_working_directory() {
        let environment = Environment::default();
        let path = std::env::temp_dir();
        let config: AgentConfig = agent(None, None, None, None, Some(path.clone()), &environment)
            .expect("system temporary directory should be valid");

        assert_eq!(
            config.working_dir,
            path.canonicalize().expect("path exists")
        );
    }

    #[test]
    fn environment_working_directory_is_used_when_cli_is_absent() {
        let expected = std::env::temp_dir();
        let environment = Environment {
            working_dir: Some(expected.as_os_str().to_owned()),
            ..Environment::default()
        };

        let config = agent(None, None, None, None, None, &environment)
            .expect("environment working directory should be valid");

        assert_eq!(
            config.working_dir,
            expected.canonicalize().expect("path exists")
        );
    }

    #[test]
    fn cli_working_directory_overrides_environment() {
        let expected = std::env::temp_dir();
        let environment = Environment {
            working_dir: Some(OsString::from("missing/environment/path")),
            ..Environment::default()
        };

        let config = agent(None, None, None, None, Some(expected.clone()), &environment)
            .expect("CLI working directory should override the environment");

        assert_eq!(
            config.working_dir,
            expected.canonicalize().expect("path exists")
        );
    }

    #[test]
    fn server_database_precedence_and_validation() {
        let resolve = |path, env: &Environment| {
            server(None, None, None, None, path, env).map(|config| config.state_db)
        };
        assert_eq!(
            resolve(None, &Environment::default()).unwrap(),
            PathBuf::from("maestro.db")
        );
        let env = Environment {
            state_db: Some("env.db".into()),
            ..Environment::default()
        };
        assert_eq!(resolve(None, &env).unwrap(), PathBuf::from("env.db"));
        assert_eq!(
            resolve(Some("cli.db".into()), &env).unwrap(),
            PathBuf::from("cli.db")
        );
        for path in ["", ":memory:"] {
            assert!(resolve(Some(path.into()), &env).is_err());
        }
    }
}
