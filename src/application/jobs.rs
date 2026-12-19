use super::{error::map_store_error, map_storage_error};
use crate::{
    domain::{
        AgentId, Allocation, AllocationId, AllocationSnapshot, ApplyOutcome, Job, JobEvent, JobId,
        JobSnapshot, JobSpec, JobSpecError, JobStatus, StopReason, Timestamp,
    },
    error::AppError,
    state::{StateStore, error::StateStoreError},
};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct JobSubmission {
    pub(crate) command: String,
    pub(crate) args: Vec<String>,
    pub(crate) env: Option<BTreeMap<String, String>>,
    pub(crate) working_dir: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct JobDetails {
    pub(crate) job: JobSnapshot,
    pub(crate) allocation: Option<AllocationSnapshot>,
}

#[derive(Clone)]
pub(crate) struct JobsService {
    store: StateStore,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct StopRequest {
    pub(crate) job_id: JobId,
    pub(crate) allocation_id: AllocationId,
    pub(crate) agent_id: AgentId,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum StopOutcome {
    Completed(JobSnapshot),
    Requested(StopRequest),
}

impl JobsService {
    pub(crate) fn new(store: StateStore) -> Self {
        Self { store }
    }

    pub(crate) async fn submit_job(
        &self,
        submission: JobSubmission,
        submitted_at: Timestamp,
    ) -> Result<JobSnapshot, AppError> {
        let spec = JobSpec::new(
            submission.command,
            submission.args,
            submission.env,
            submission.working_dir,
        )
        .map_err(map_job_spec_error)?;
        let job = Job::new(JobId::new(), spec, submitted_at);
        let snapshot = JobSnapshot::from(&job);
        self.store
            .insert_pending_job(&job)
            .await
            .map_err(map_storage_error)?;
        Ok(snapshot)
    }

    #[cfg(test)]
    pub(crate) async fn get_job_status(&self, id: JobId) -> Result<JobSnapshot, AppError> {
        let job = self.store.get_job(id).await.map_err(map_storage_error)?;
        Ok(JobSnapshot::from(&job))
    }

    pub(crate) async fn get_job_details(&self, id: JobId) -> Result<JobDetails, AppError> {
        let (job, allocation) = self
            .store
            .get_job_with_allocation(id)
            .await
            .map_err(map_storage_error)?;
        Ok(job_details(&job, allocation.as_ref()))
    }

    #[cfg(test)]
    pub(crate) async fn list_jobs(&self) -> Result<Vec<JobSnapshot>, AppError> {
        self.store
            .list_jobs()
            .await
            .map(|jobs| jobs.iter().map(JobSnapshot::from).collect())
            .map_err(map_storage_error)
    }

    pub(crate) async fn list_job_details(&self) -> Result<Vec<JobDetails>, AppError> {
        self.store
            .list_jobs_with_allocations()
            .await
            .map(|jobs| {
                jobs.iter()
                    .map(|(job, allocation)| job_details(job, allocation.as_ref()))
                    .collect()
            })
            .map_err(map_storage_error)
    }

    #[cfg(test)]
    pub(crate) async fn report_event(&self, event: JobEvent) -> Result<ApplyOutcome, AppError> {
        self.store
            .append_event(&event)
            .await
            .map_err(map_storage_error)
    }

    pub(crate) async fn stop_job(
        &self,
        id: JobId,
        stopped_at: Timestamp,
    ) -> Result<StopOutcome, AppError> {
        let job = self.store.get_job(id).await.map_err(map_storage_error)?;
        match job.status() {
            JobStatus::Pending => {
                let outcome = self
                    .store
                    .append_event(&JobEvent::Stopped {
                        job_id: id,
                        allocation_id: None,
                        agent_id: None,
                        occurred_at: stopped_at,
                        reason: StopReason::UserRequested,
                    })
                    .await
                    .map_err(map_storage_error)?;
                if outcome == ApplyOutcome::Applied {
                    tracing::info!(event = "job_terminal", job_id = %id, result = "stopped",
                        reason = "user_requested", occurred_at_ms = stopped_at.as_unix_millis());
                }
                let stopped_job = self.store.get_job(id).await.map_err(map_storage_error)?;
                Ok(StopOutcome::Completed(JobSnapshot::from(&stopped_job)))
            }
            JobStatus::Assigned | JobStatus::Running => {
                let allocation = self
                    .store
                    .get_allocation_for_job(id)
                    .await
                    .map_err(map_storage_error)?;
                let request = stop_request_from_allocation(id, allocation)?;
                self.store
                    .request_stop(request.job_id, request.allocation_id, request.agent_id)
                    .await
                    .map_err(map_storage_error)?;
                Ok(StopOutcome::Requested(request))
            }
            JobStatus::Succeeded | JobStatus::Failed | JobStatus::Stopped | JobStatus::Lost => Err(
                AppError::conflict(format!("job `{id}` is already terminal")),
            ),
        }
    }
}

fn job_details(job: &Job, allocation: Option<&Allocation>) -> JobDetails {
    JobDetails {
        job: JobSnapshot::from(job),
        allocation: allocation.map(AllocationSnapshot::from),
    }
}

fn map_job_spec_error(error: JobSpecError) -> AppError {
    AppError::invalid_input(format!("{}: {error}", error.code()))
}

fn stop_request_from_allocation(
    job_id: JobId,
    allocation: Option<Allocation>,
) -> Result<StopRequest, AppError> {
    let allocation = allocation.ok_or_else(|| {
        map_store_error(StateStoreError::InvariantViolation {
            context: "active job has no linked allocation",
        })
    })?;
    Ok(StopRequest {
        job_id,
        allocation_id: allocation.id(),
        agent_id: allocation.agent_id(),
    })
}

#[cfg(test)]
mod tests {
    use super::{JobSubmission, JobsService, StopOutcome};
    use crate::{
        domain::{
            Agent, AgentAvailability, AgentId, Allocation, AllocationId, AllocationStatus,
            ApplyOutcome, Job, JobEvent, JobId, JobSpec, JobStatus, MAX_ENVIRONMENT_BYTES,
            ProcessResult, StopReason, Timestamp,
        },
        error::ErrorKind,
        state::{StateStore, error::StateStoreError},
    };
    use std::{collections::BTreeMap, num::NonZeroU32, sync::Arc};

    fn id(value: u32) -> JobId {
        format!("00000000-0000-4000-8000-{value:012x}")
            .parse()
            .expect("fixed UUID is valid")
    }

    fn agent_id(value: u32) -> AgentId {
        format!("00000000-0000-4000-8001-{value:012x}")
            .parse()
            .expect("fixed UUID is valid")
    }

    fn allocation_id(value: u32) -> AllocationId {
        format!("00000000-0000-4000-8002-{value:012x}")
            .parse()
            .expect("fixed UUID is valid")
    }

    async fn service() -> JobsService {
        JobsService::new(StateStore::fixture().await)
    }

    fn submission(command: &str) -> JobSubmission {
        JobSubmission {
            command: command.into(),
            args: vec!["hello".into()],
            env: None,
            working_dir: None,
        }
    }

    #[tokio::test]
    async fn rejects_oversized_environment_without_mutating_store() {
        let service = service().await;
        let request = JobSubmission {
            command: "echo".into(),
            args: Vec::new(),
            env: Some(BTreeMap::from([(
                "KEY".into(),
                "x".repeat(MAX_ENVIRONMENT_BYTES),
            )])),
            working_dir: None,
        };

        let error = service
            .submit_job(request, Timestamp::from_unix_millis(100))
            .await
            .unwrap_err();

        assert_eq!(error.kind(), ErrorKind::InvalidInput);
        assert!(service.list_jobs().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn rejects_invalid_job_submission_without_mutating_store() {
        let service = service().await;

        let error = service
            .submit_job(submission("  "), Timestamp::from_unix_millis(100))
            .await
            .unwrap_err();

        assert_eq!(error.kind(), ErrorKind::InvalidInput);
        assert!(service.list_jobs().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn valid_submission_creates_pending_snapshot_at_supplied_timestamp() {
        let service = service().await;
        let submitted_at = Timestamp::from_unix_millis(1234);

        let snapshot = service
            .submit_job(submission("echo"), submitted_at)
            .await
            .unwrap();

        assert_eq!(snapshot.status, JobStatus::Pending);
        assert_eq!(snapshot.submitted_at, submitted_at);
        assert_eq!(snapshot.updated_at, submitted_at);
        assert_eq!(snapshot.spec.command(), "echo");
        assert_eq!(snapshot.spec.args(), &["hello"]);
        assert_eq!(service.get_job_status(snapshot.id).await.unwrap(), snapshot);
    }

    #[tokio::test]
    async fn unknown_job_status_maps_to_not_found() {
        let error = service().await.get_job_status(id(99)).await.unwrap_err();

        assert_eq!(error.kind(), ErrorKind::NotFound);
    }

    #[tokio::test]
    async fn list_snapshots_preserve_deterministic_store_order() {
        let service = service().await;
        for timestamp in [300, 100, 200] {
            service
                .submit_job(submission("echo"), Timestamp::from_unix_millis(timestamp))
                .await
                .unwrap();
        }

        let timestamps = service
            .list_jobs()
            .await
            .unwrap()
            .into_iter()
            .map(|snapshot| snapshot.submitted_at.as_unix_millis())
            .collect::<Vec<_>>();

        assert_eq!(timestamps, vec![100, 200, 300]);
    }

    #[tokio::test]
    async fn report_event_returns_applied_duplicate_and_noop() {
        let service = service().await;
        let submitted_at = Timestamp::from_unix_millis(100);
        let snapshot = service
            .submit_job(submission("echo"), submitted_at)
            .await
            .unwrap();
        let stop = JobEvent::Stopped {
            job_id: snapshot.id,
            allocation_id: None,
            agent_id: None,
            occurred_at: Timestamp::from_unix_millis(200),
            reason: StopReason::UserRequested,
        };

        assert_eq!(
            service
                .report_event(JobEvent::Submitted {
                    job_id: snapshot.id,
                    occurred_at: submitted_at,
                })
                .await
                .unwrap(),
            ApplyOutcome::Noop
        );
        assert_eq!(
            service.report_event(stop.clone()).await.unwrap(),
            ApplyOutcome::Applied
        );
        assert_eq!(
            service.report_event(stop).await.unwrap(),
            ApplyOutcome::Duplicate
        );
    }

    #[tokio::test]
    async fn report_event_maps_transition_rejection_to_conflict() {
        let service = service().await;
        let job_id = id(1);
        let allocation_id = allocation_id(1);
        let assigned_agent_id = agent_id(1);
        let wrong_agent_id = agent_id(2);
        let assigned_at = Timestamp::from_unix_millis(200);
        service
            .store
            .insert_pending_job(&Job::new(
                job_id,
                JobSpec::new("echo", Vec::new(), None, None).unwrap(),
                Timestamp::from_unix_millis(100),
            ))
            .await
            .unwrap();
        service
            .store
            .register_agent(&Agent::new(
                assigned_agent_id,
                "worker.example:9000".into(),
                Timestamp::from_unix_millis(100),
            ))
            .await
            .unwrap();

        service
            .store
            .assign_allocation(Allocation::new(
                allocation_id,
                job_id,
                assigned_agent_id,
                NonZeroU32::new(1).unwrap(),
                assigned_at,
            ))
            .await
            .unwrap();

        let before_job = service.store.get_job(job_id).await.unwrap();
        let before_allocation = service.store.get_allocation(allocation_id).await.unwrap();

        let error = service
            .report_event(JobEvent::Started {
                job_id,
                allocation_id,
                agent_id: wrong_agent_id,
                occurred_at: Timestamp::from_unix_millis(300),
            })
            .await
            .unwrap_err();

        assert_eq!(error.kind(), ErrorKind::Conflict);
        assert!(error.to_string().contains("agent id mismatch"));
        assert_eq!(service.store.get_job(job_id).await.unwrap(), before_job);
        assert_eq!(
            service.store.get_allocation(allocation_id).await.unwrap(),
            before_allocation
        );
    }

    async fn service_with_allocation(running: bool) -> (JobsService, JobId, AllocationId, AgentId) {
        let service = service().await;
        let job_id = id(10);
        let allocation_id = allocation_id(10);
        let assigned_agent_id = agent_id(10);
        let assigned_at = Timestamp::from_unix_millis(200);
        service
            .store
            .insert_pending_job(&Job::new(
                job_id,
                JobSpec::new("echo", Vec::new(), None, None).unwrap(),
                Timestamp::from_unix_millis(100),
            ))
            .await
            .unwrap();
        service
            .store
            .register_agent(&Agent::new(
                assigned_agent_id,
                "worker.example:9000".into(),
                Timestamp::from_unix_millis(100),
            ))
            .await
            .unwrap();

        service
            .store
            .assign_allocation(Allocation::new(
                allocation_id,
                job_id,
                assigned_agent_id,
                NonZeroU32::new(1).unwrap(),
                assigned_at,
            ))
            .await
            .unwrap();

        if running {
            service
                .report_event(JobEvent::Started {
                    job_id,
                    allocation_id,
                    agent_id: assigned_agent_id,
                    occurred_at: Timestamp::from_unix_millis(300),
                })
                .await
                .unwrap();
        }
        (service, job_id, allocation_id, assigned_agent_id)
    }

    #[tokio::test]
    async fn stop_pending_job_applies_stopped_event() {
        let service = service().await;
        let submitted = service
            .submit_job(submission("echo"), Timestamp::from_unix_millis(100))
            .await
            .unwrap();

        let outcome = service
            .stop_job(submitted.id, Timestamp::from_unix_millis(200))
            .await
            .unwrap();

        let StopOutcome::Completed(snapshot) = outcome else {
            panic!("pending job stop should complete synchronously");
        };
        assert_eq!(snapshot.status, JobStatus::Stopped);
        assert_eq!(snapshot.finished_at, Some(Timestamp::from_unix_millis(200)));
        assert_eq!(
            service.get_job_status(submitted.id).await.unwrap(),
            snapshot
        );
    }

    #[tokio::test]
    async fn stale_pending_stop_after_assignment_returns_conflict_without_mutation() {
        let service = service().await;
        let job_id = id(11);
        let allocation_id = allocation_id(11);
        let assigned_agent_id = agent_id(11);
        let assigned_at = Timestamp::from_unix_millis(200);
        service
            .store
            .insert_pending_job(&Job::new(
                job_id,
                JobSpec::new("echo", Vec::new(), None, None).unwrap(),
                Timestamp::from_unix_millis(100),
            ))
            .await
            .unwrap();
        service
            .store
            .register_agent(&Agent::new(
                assigned_agent_id,
                "worker.example:9000".into(),
                Timestamp::from_unix_millis(100),
            ))
            .await
            .unwrap();

        service
            .store
            .assign_allocation(Allocation::new(
                allocation_id,
                job_id,
                assigned_agent_id,
                NonZeroU32::new(1).unwrap(),
                assigned_at,
            ))
            .await
            .unwrap();

        let error = service
            .store
            .append_event(&JobEvent::Stopped {
                job_id,
                allocation_id: None,
                agent_id: None,
                occurred_at: Timestamp::from_unix_millis(300),
                reason: crate::domain::StopReason::UserRequested,
            })
            .await
            .unwrap_err();
        assert_eq!(
            error.code(),
            crate::state::storage_error::StorageErrorCode::Conflict
        );
        assert_eq!(
            service.store.get_job(job_id).await.unwrap().status(),
            JobStatus::Assigned
        );
        assert_eq!(
            service
                .store
                .get_allocation(allocation_id)
                .await
                .unwrap()
                .status(),
            AllocationStatus::Assigned
        );
        assert_eq!(
            service
                .store
                .get_agent(assigned_agent_id)
                .await
                .unwrap()
                .availability(),
            AgentAvailability::Busy
        );
    }

    #[tokio::test]
    async fn stop_assigned_job_returns_request_without_terminal_mutation() {
        let (service, job_id, allocation_id, assigned_agent_id) =
            service_with_allocation(false).await;
        let before_job = service.store.get_job(job_id).await.unwrap();
        let before_allocation = service.store.get_allocation(allocation_id).await.unwrap();

        let outcome = service
            .stop_job(job_id, Timestamp::from_unix_millis(400))
            .await
            .unwrap();

        let StopOutcome::Requested(request) = outcome else {
            panic!("assigned job stop should return a request");
        };
        assert_eq!(request.job_id, job_id);
        assert_eq!(request.allocation_id, allocation_id);
        assert_eq!(request.agent_id, assigned_agent_id);
        let command = service
            .store
            .poll_stop(assigned_agent_id, allocation_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(command.job_id, job_id);
        assert_eq!(service.store.get_job(job_id).await.unwrap(), before_job);
        assert_eq!(
            service.store.get_allocation(allocation_id).await.unwrap(),
            before_allocation
        );
    }

    #[tokio::test]
    async fn stop_running_job_returns_request_without_terminal_mutation() {
        let (service, job_id, allocation_id, assigned_agent_id) =
            service_with_allocation(true).await;
        let before_job = service.store.get_job(job_id).await.unwrap();
        let before_allocation = service.store.get_allocation(allocation_id).await.unwrap();

        let outcome = service
            .stop_job(job_id, Timestamp::from_unix_millis(400))
            .await
            .unwrap();

        let StopOutcome::Requested(request) = outcome else {
            panic!("running job stop should return a request");
        };
        assert_eq!(request.job_id, job_id);
        assert_eq!(request.allocation_id, allocation_id);
        assert_eq!(request.agent_id, assigned_agent_id);
        let command = service
            .store
            .poll_stop(assigned_agent_id, allocation_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(command.job_id, job_id);
        assert_eq!(service.store.get_job(job_id).await.unwrap(), before_job);
        assert_eq!(
            service.store.get_allocation(allocation_id).await.unwrap(),
            before_allocation
        );
    }

    #[tokio::test]
    async fn concurrent_stop_and_finish_preserve_terminal_state() {
        let (service, job_id, allocation_id, assigned_agent_id) =
            service_with_allocation(true).await;
        let barrier = Arc::new(tokio::sync::Barrier::new(3));
        let stop_service = service.clone();
        let stop_barrier = Arc::clone(&barrier);
        let stop = tokio::spawn(async move {
            stop_barrier.wait().await;
            stop_service
                .stop_job(job_id, Timestamp::from_unix_millis(400))
                .await
        });
        let report_service = service.clone();
        let report_barrier = Arc::clone(&barrier);
        let report = tokio::spawn(async move {
            report_barrier.wait().await;
            report_service
                .report_event(JobEvent::Finished {
                    job_id,
                    allocation_id,
                    agent_id: assigned_agent_id,
                    occurred_at: Timestamp::from_unix_millis(400),
                    result: ProcessResult::Exited { exit_code: 0 },
                })
                .await
        });

        barrier.wait().await;
        let stop_outcome = stop.await.unwrap();
        let report_outcome = report.await.unwrap().unwrap();

        assert_eq!(report_outcome, ApplyOutcome::Applied);
        match stop_outcome {
            Ok(StopOutcome::Requested(request)) => {
                assert_eq!(request.job_id, job_id);
                assert_eq!(request.allocation_id, allocation_id);
                assert_eq!(request.agent_id, assigned_agent_id);
            }
            Err(error) => assert_eq!(error.kind(), ErrorKind::Conflict),
            Ok(StopOutcome::Completed(_)) => {
                panic!("running job stop cannot complete without a terminal report")
            }
        }
        assert_eq!(
            service.store.get_job(job_id).await.unwrap().status(),
            JobStatus::Succeeded
        );
        assert_eq!(
            service
                .store
                .get_allocation(allocation_id)
                .await
                .unwrap()
                .status(),
            AllocationStatus::Succeeded
        );
        let agent = service.store.get_agent(assigned_agent_id).await.unwrap();
        assert_eq!(agent.health(), crate::domain::AgentHealth::Healthy);
        assert_eq!(agent.availability(), AgentAvailability::Idle);
        assert!(
            service
                .store
                .poll_stop(assigned_agent_id, allocation_id)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn stop_terminal_job_returns_conflict() {
        let service = service().await;
        let submitted = service
            .submit_job(submission("echo"), Timestamp::from_unix_millis(100))
            .await
            .unwrap();
        service
            .report_event(JobEvent::Stopped {
                job_id: submitted.id,
                allocation_id: None,
                agent_id: None,
                occurred_at: Timestamp::from_unix_millis(200),
                reason: StopReason::UserRequested,
            })
            .await
            .unwrap();

        let error = service
            .stop_job(submitted.id, Timestamp::from_unix_millis(300))
            .await
            .unwrap_err();

        assert_eq!(error.kind(), ErrorKind::Conflict);
    }

    #[tokio::test]
    async fn active_stop_without_allocation_returns_internal_error() {
        let error = super::stop_request_from_allocation(id(20), None).unwrap_err();

        assert_eq!(error.kind(), ErrorKind::Internal);
        assert!(
            std::error::Error::source(&error)
                .and_then(|source| source.downcast_ref::<StateStoreError>())
                .is_some()
        );
    }
}
