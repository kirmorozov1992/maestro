pub(crate) mod error;
pub(crate) mod sqlite;
pub(crate) mod storage_error;
#[cfg(test)]
mod store;
use crate::domain::{AgentId, AllocationId, JobId};
pub(crate) use sqlite::SqliteStateStore as StateStore;
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct QueuedAssignment {
    job_id: JobId,
    agent_id: AgentId,
    allocation_id: AllocationId,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct StopCommand {
    pub(crate) job_id: JobId,
    pub(crate) allocation_id: AllocationId,
    pub(crate) agent_id: AgentId,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum AssignmentStartOutcome {
    Started,
    Duplicate,
    Expired,
}

impl QueuedAssignment {
    pub(crate) const fn new(job_id: JobId, agent_id: AgentId, allocation_id: AllocationId) -> Self {
        Self {
            job_id,
            agent_id,
            allocation_id,
        }
    }

    pub(crate) const fn job_id(self) -> JobId {
        self.job_id
    }

    pub(crate) const fn agent_id(self) -> AgentId {
        self.agent_id
    }

    pub(crate) const fn allocation_id(self) -> AllocationId {
        self.allocation_id
    }
}
