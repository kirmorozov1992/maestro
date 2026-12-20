//! Worker-side API client, agent runtime, and local process executor.
//!
//! Registration, heartbeat and single-assignment polling run in the agent.
//! Assignments execute with bounded output and explicit lifecycle reporting.
pub(crate) mod agent;
pub(crate) mod client;
#[cfg(unix)]
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "M11.4 connects the M11.3 Docker adapter to the agent lifecycle"
    )
)]
pub(crate) mod docker;
pub(crate) mod executor;
pub(crate) mod launch_registry;
pub(crate) mod working_directory;

mod lifecycle;

mod shutdown;
