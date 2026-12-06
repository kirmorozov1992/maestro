//! Control-plane state. The in-memory store remains the active runtime backend
//! until the later M10 application and scheduler wiring steps are complete.

pub(crate) mod error;
#[allow(dead_code)] // M10.3 introduces this adapter before M10.7 runtime wiring.
pub(crate) mod sqlite;
#[allow(dead_code)] // Shared by the adapter before it is wired into application paths.
pub(crate) mod storage_error;
pub(crate) mod store;
