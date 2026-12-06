use crate::domain::{AgentId, AllocationId, JobId, JobSpec, Timestamp};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Job {
    id: JobId,
    spec: JobSpec,
    status: JobStatus,
    submitted_at: Timestamp,
    updated_at: Timestamp,
    started_at: Option<Timestamp>,
    finished_at: Option<Timestamp>,
    terminal_result: Option<TerminalResult>,
    terminal_allocation: Option<(AllocationId, AgentId)>,
}

pub(crate) struct JobLifecycleState {
    pub(crate) status: JobStatus,
    pub(crate) submitted_at: Timestamp,
    pub(crate) updated_at: Timestamp,
    pub(crate) started_at: Option<Timestamp>,
    pub(crate) finished_at: Option<Timestamp>,
    pub(crate) terminal_result: Option<TerminalResult>,
    pub(crate) terminal_allocation: Option<(AllocationId, AgentId)>,
}

impl Job {
    pub fn new(id: JobId, spec: JobSpec, submitted_at: Timestamp) -> Self {
        Self {
            id,
            spec,
            status: JobStatus::Pending,
            submitted_at,
            updated_at: submitted_at,
            started_at: None,
            finished_at: None,
            terminal_result: None,
            terminal_allocation: None,
        }
    }

    pub(crate) fn from_persisted(id: JobId, spec: JobSpec, lifecycle: JobLifecycleState) -> Self {
        Self {
            id,
            spec,
            status: lifecycle.status,
            submitted_at: lifecycle.submitted_at,
            updated_at: lifecycle.updated_at,
            started_at: lifecycle.started_at,
            finished_at: lifecycle.finished_at,
            terminal_result: lifecycle.terminal_result,
            terminal_allocation: lifecycle.terminal_allocation,
        }
    }

    pub fn id(&self) -> JobId {
        self.id
    }

    pub fn spec(&self) -> &JobSpec {
        &self.spec
    }

    pub fn status(&self) -> JobStatus {
        self.status
    }

    pub fn submitted_at(&self) -> Timestamp {
        self.submitted_at
    }

    pub fn updated_at(&self) -> Timestamp {
        self.updated_at
    }

    pub fn started_at(&self) -> Option<Timestamp> {
        self.started_at
    }

    pub fn finished_at(&self) -> Option<Timestamp> {
        self.finished_at
    }

    pub fn terminal_result(&self) -> Option<TerminalResult> {
        self.terminal_result
    }

    pub(crate) fn terminal_allocation(&self) -> Option<(AllocationId, AgentId)> {
        self.terminal_allocation
    }

    pub(super) fn apply_lifecycle_update(
        &mut self,
        status: JobStatus,
        updated_at: Timestamp,
        started_at: Option<Timestamp>,
        finished_at: Option<Timestamp>,
        terminal_result: Option<TerminalResult>,
        terminal_allocation: Option<(AllocationId, AgentId)>,
    ) {
        self.status = status;
        self.updated_at = updated_at;
        self.started_at = started_at;
        self.finished_at = finished_at;
        self.terminal_result = terminal_result;
        self.terminal_allocation = terminal_allocation;
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum JobStatus {
    Pending,
    Assigned,
    Running,
    Succeeded,
    Failed,
    Stopped,
    Lost,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TerminalResult {
    Exited { exit_code: i32 },
    SpawnFailed,
    ExecutionFailed,
    Stopped,
    Lost,
}

#[cfg(test)]
mod tests {
    use super::{Job, JobStatus, TerminalResult};
    use crate::domain::{JobId, JobSpec, Timestamp};

    #[test]
    fn job_starts_pending_with_explicit_submission_times() {
        let submitted_at = Timestamp::from_unix_millis(1_742_000_000_123);
        let spec = JobSpec::new("echo", vec!["hello".into()], None, None)
            .expect("valid job spec should be accepted");
        let job = Job::new(JobId::new(), spec, submitted_at);

        assert_eq!(job.status(), JobStatus::Pending);
        assert_eq!(job.submitted_at(), submitted_at);
        assert_eq!(job.updated_at(), submitted_at);
        assert_eq!(job.started_at(), None);
        assert_eq!(job.finished_at(), None);
        assert_eq!(job.terminal_result(), None);
    }

    #[test]
    fn job_status_and_terminal_results_use_snake_case_serde_names() {
        assert_eq!(
            serde_json::to_string(&JobStatus::Pending).unwrap(),
            "\"pending\""
        );
        assert_eq!(
            serde_json::to_string(&JobStatus::Assigned).unwrap(),
            "\"assigned\""
        );
        assert_eq!(
            serde_json::to_string(&JobStatus::Running).unwrap(),
            "\"running\""
        );
        assert_eq!(
            serde_json::to_string(&JobStatus::Succeeded).unwrap(),
            "\"succeeded\""
        );
        assert_eq!(
            serde_json::to_string(&JobStatus::Failed).unwrap(),
            "\"failed\""
        );
        assert_eq!(
            serde_json::to_string(&JobStatus::Stopped).unwrap(),
            "\"stopped\""
        );
        assert_eq!(serde_json::to_string(&JobStatus::Lost).unwrap(), "\"lost\"");

        assert_eq!(
            serde_json::to_string(&TerminalResult::Exited { exit_code: 2 }).unwrap(),
            "{\"exited\":{\"exit_code\":2}}"
        );
        assert_eq!(
            serde_json::to_string(&TerminalResult::SpawnFailed).unwrap(),
            "\"spawn_failed\""
        );
        assert_eq!(
            serde_json::to_string(&TerminalResult::Stopped).unwrap(),
            "\"stopped\""
        );
        assert_eq!(
            serde_json::to_string(&TerminalResult::Lost).unwrap(),
            "\"lost\""
        );
    }
}
