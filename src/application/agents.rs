use super::map_storage_error;
use crate::{
    domain::{
        Agent, AgentId, AgentSnapshot, AllocationId, AllocationSnapshot, ApplyOutcome, JobEvent,
        JobId, JobSnapshot, Timestamp,
    },
    error::AppError,
    state::{AssignmentStartOutcome, StateStore},
};
use std::time::Duration;

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct AgentAssignment {
    pub(crate) job: JobSnapshot,
    pub(crate) allocation: AllocationSnapshot,
}

#[derive(Clone)]
pub(crate) struct AgentsService {
    store: StateStore,
}

impl AgentsService {
    pub(crate) fn new(store: StateStore) -> Self {
        Self { store }
    }

    pub(crate) async fn register_agent(
        &self,
        id: AgentId,
        address: String,
        registered_at: Timestamp,
    ) -> Result<AgentSnapshot, AppError> {
        if address.trim().is_empty() {
            return Err(AppError::invalid_input("agent address cannot be empty"));
        }

        let agent = Agent::new(id, address, registered_at);
        let snapshot = AgentSnapshot::from(&agent);
        self.store
            .register_agent(&agent)
            .await
            .map_err(map_storage_error)?;
        Ok(snapshot)
    }

    pub(crate) async fn heartbeat(
        &self,
        id: AgentId,
        timestamp: Timestamp,
    ) -> Result<AgentSnapshot, AppError> {
        self.store
            .update_heartbeat(id, timestamp)
            .await
            .map_err(map_storage_error)?;
        let agent = self.store.get_agent(id).await.map_err(map_storage_error)?;
        Ok(AgentSnapshot::from(&agent))
    }

    pub(crate) async fn poll_stop(
        &self,
        agent_id: AgentId,
        allocation_id: AllocationId,
    ) -> Result<Option<crate::state::StopCommand>, AppError> {
        self.store
            .poll_stop(agent_id, allocation_id)
            .await
            .map_err(map_storage_error)
    }

    pub(crate) async fn poll_assignment(
        &self,
        agent_id: AgentId,
        now: Timestamp,
        timeout: Duration,
    ) -> Result<Option<AgentAssignment>, AppError> {
        if timeout.is_zero() {
            return Err(AppError::invalid_input(
                "assignment timeout must be greater than zero",
            ));
        }

        self.store
            .poll_assignment(agent_id, now, timeout)
            .await
            .map(|assignment| {
                assignment.map(|(job, allocation)| AgentAssignment {
                    job: JobSnapshot::from(&job),
                    allocation: AllocationSnapshot::from(&allocation),
                })
            })
            .map_err(map_storage_error)
    }

    pub(crate) async fn acknowledge_start(
        &self,
        job_id: JobId,
        agent_id: AgentId,
        allocation_id: AllocationId,
        now: Timestamp,
        occurred_at: Timestamp,
        timeout: Duration,
    ) -> Result<AssignmentStartOutcome, AppError> {
        if timeout.is_zero() {
            return Err(AppError::invalid_input(
                "assignment timeout must be greater than zero",
            ));
        }

        self.store
            .acknowledge_start(job_id, agent_id, allocation_id, now, occurred_at, timeout)
            .await
            .map_err(map_storage_error)
    }

    pub(crate) async fn report_allocation_event(
        &self,
        event: &JobEvent,
        now: Timestamp,
        timeout: Duration,
    ) -> Result<ApplyOutcome, AppError> {
        if timeout.is_zero() {
            return Err(AppError::invalid_input(
                "assignment timeout must be greater than zero",
            ));
        }

        self.store
            .append_agent_event(event, now, timeout)
            .await
            .map_err(map_storage_error)
    }

    pub(crate) async fn sweep_liveness(
        &self,
        now: Timestamp,
        timeout: Duration,
    ) -> Result<Vec<AgentId>, AppError> {
        if timeout.is_zero() {
            return Err(AppError::invalid_input(
                "liveness timeout must be greater than zero",
            ));
        }

        self.store
            .sweep_liveness(now, timeout)
            .await
            .map_err(map_storage_error)
    }
}

#[cfg(test)]
mod tests {
    use super::AgentsService;
    use crate::{
        domain::{
            Agent, AgentAvailability, AgentHealth, AgentId, Allocation, AllocationId,
            AllocationStatus, Job, JobEvent, JobId, JobSpec, JobStatus, ProcessResult, Timestamp,
        },
        error::ErrorKind,
        state::StateStore,
    };
    use std::{num::NonZeroU32, sync::Arc, time::Duration};

    fn agent_id(value: u32) -> AgentId {
        format!("00000000-0000-4000-8001-{value:012x}")
            .parse()
            .expect("fixed UUID is valid")
    }

    async fn service() -> AgentsService {
        AgentsService::new(StateStore::fixture().await)
    }

    fn job_id(value: u32) -> JobId {
        format!("00000000-0000-4000-8000-{value:012x}")
            .parse()
            .expect("fixed UUID is valid")
    }

    fn allocation_id(value: u32) -> AllocationId {
        format!("00000000-0000-4000-8002-{value:012x}")
            .parse()
            .expect("fixed UUID is valid")
    }

    async fn scheduled_assignment(value: u32) -> (AgentsService, AgentId, JobId, AllocationId) {
        let service = service().await;
        let agent_id = agent_id(value);
        let job_id = job_id(value);
        let allocation_id = allocation_id(value);
        let assigned_at = Timestamp::from_unix_millis(200);
        service
            .register_agent(
                agent_id,
                "worker.example:9000".into(),
                Timestamp::from_unix_millis(100),
            )
            .await
            .unwrap();
        let job = Job::new(
            job_id,
            JobSpec::new("echo", vec!["hello".into()], None, None).unwrap(),
            Timestamp::from_unix_millis(100),
        );
        service.store.insert_pending_job(&job).await.unwrap();
        service
            .store
            .assign_allocation(Allocation::new(
                allocation_id,
                job_id,
                agent_id,
                NonZeroU32::new(1).unwrap(),
                assigned_at,
            ))
            .await
            .unwrap();
        (service, agent_id, job_id, allocation_id)
    }

    #[tokio::test]
    async fn register_agent_returns_healthy_idle_snapshot() {
        let service = service().await;
        let id = agent_id(1);
        let registered_at = Timestamp::from_unix_millis(100);

        let snapshot = service
            .register_agent(id, "worker.example:9000".into(), registered_at)
            .await
            .unwrap();

        assert_eq!(snapshot.id, id);
        assert_eq!(snapshot.address, "worker.example:9000");
        assert_eq!(snapshot.last_heartbeat_at, registered_at);
        assert_eq!(snapshot.health, AgentHealth::Healthy);
        assert_eq!(snapshot.availability, AgentAvailability::Idle);
    }

    #[tokio::test]
    async fn register_agent_duplicate_id_returns_conflict_without_replacement() {
        let service = service().await;
        let id = agent_id(1);
        service
            .register_agent(
                id,
                "first.example:9000".into(),
                Timestamp::from_unix_millis(100),
            )
            .await
            .unwrap();
        let original = Agent::new(
            id,
            "first.example:9000".into(),
            Timestamp::from_unix_millis(100),
        );

        let error = service
            .register_agent(
                id,
                "replacement.example:9000".into(),
                Timestamp::from_unix_millis(200),
            )
            .await
            .unwrap_err();

        assert_eq!(error.kind(), ErrorKind::Conflict);
        assert_eq!(service.store.get_agent(id).await.unwrap(), original);
    }

    #[tokio::test]
    async fn register_agent_rejects_blank_address_without_mutating_store() {
        for (suffix, address) in [(2, ""), (3, " \t\n")] {
            let service = service().await;
            let id = agent_id(suffix);

            let error = service
                .register_agent(id, address.into(), Timestamp::from_unix_millis(100))
                .await
                .unwrap_err();

            assert_eq!(error.kind(), ErrorKind::InvalidInput);
            assert!(matches!(
                service.store.get_agent(id).await,
                Err(e) if e.code()==crate::state::storage_error::StorageErrorCode::NotFound
            ));
        }
    }

    #[tokio::test]
    async fn heartbeat_updates_known_agent_snapshot() {
        let service = service().await;
        let id = agent_id(1);
        service
            .register_agent(
                id,
                "worker.example:9000".into(),
                Timestamp::from_unix_millis(100),
            )
            .await
            .unwrap();

        let snapshot = service
            .heartbeat(id, Timestamp::from_unix_millis(200))
            .await
            .unwrap();

        assert_eq!(snapshot.id, id);
        assert_eq!(snapshot.last_heartbeat_at, Timestamp::from_unix_millis(200));
    }

    #[tokio::test]
    async fn heartbeat_unknown_agent_returns_not_found() {
        let error = service()
            .await
            .heartbeat(agent_id(99), Timestamp::from_unix_millis(200))
            .await
            .unwrap_err();

        assert_eq!(error.kind(), ErrorKind::NotFound);
    }

    #[tokio::test]
    async fn heartbeat_stale_timestamp_returns_conflict_without_rewinding() {
        let service = service().await;
        let id = agent_id(1);
        service
            .register_agent(
                id,
                "worker.example:9000".into(),
                Timestamp::from_unix_millis(100),
            )
            .await
            .unwrap();
        service
            .heartbeat(id, Timestamp::from_unix_millis(200))
            .await
            .unwrap();

        let error = service
            .heartbeat(id, Timestamp::from_unix_millis(199))
            .await
            .unwrap_err();

        assert_eq!(error.kind(), ErrorKind::Conflict);
        assert_eq!(
            service
                .store
                .get_agent(id)
                .await
                .unwrap()
                .last_heartbeat_at(),
            Timestamp::from_unix_millis(200)
        );
    }

    #[tokio::test]
    async fn heartbeat_equal_timestamp_is_accepted() {
        let service = service().await;
        let id = agent_id(1);
        service
            .register_agent(
                id,
                "worker.example:9000".into(),
                Timestamp::from_unix_millis(100),
            )
            .await
            .unwrap();

        let snapshot = service
            .heartbeat(id, Timestamp::from_unix_millis(100))
            .await
            .unwrap();

        assert_eq!(snapshot.last_heartbeat_at, Timestamp::from_unix_millis(100));
    }

    #[tokio::test]
    async fn concurrent_equal_heartbeats_are_both_accepted() {
        let service = service().await;
        let id = agent_id(1);
        service
            .register_agent(
                id,
                "worker.example:9000".into(),
                Timestamp::from_unix_millis(100),
            )
            .await
            .unwrap();
        let timestamp = Timestamp::from_unix_millis(200);
        let barrier = Arc::new(tokio::sync::Barrier::new(3));
        let handles = [service.clone(), service.clone()].map(|service| {
            let barrier = Arc::clone(&barrier);
            tokio::spawn(async move {
                barrier.wait().await;
                service.heartbeat(id, timestamp).await
            })
        });

        barrier.wait().await;
        let [a, b] = handles;
        let results = [a.await.unwrap(), b.await.unwrap()];

        assert!(results.iter().all(Result::is_ok));
        assert!(
            results
                .iter()
                .all(|result| result.as_ref().unwrap().last_heartbeat_at == timestamp)
        );
        assert_eq!(
            service
                .store
                .get_agent(id)
                .await
                .unwrap()
                .last_heartbeat_at(),
            timestamp
        );
    }

    #[tokio::test]
    async fn liveness_sweep_returns_newly_unhealthy_agent_ids() {
        let service = service().await;
        let id = agent_id(1);
        service
            .register_agent(
                id,
                "worker.example:9000".into(),
                Timestamp::from_unix_millis(100),
            )
            .await
            .unwrap();

        let unhealthy = service
            .sweep_liveness(Timestamp::from_unix_millis(200), Duration::from_millis(100))
            .await
            .unwrap();

        assert_eq!(unhealthy, vec![id]);
        assert_eq!(
            service.store.get_agent(id).await.unwrap().health(),
            AgentHealth::Unhealthy
        );
        let late_heartbeat = service
            .heartbeat(id, Timestamp::from_unix_millis(250))
            .await
            .unwrap();
        assert_eq!(late_heartbeat.health, AgentHealth::Unhealthy);
        assert!(
            service
                .sweep_liveness(Timestamp::from_unix_millis(300), Duration::from_millis(100),)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn liveness_sweep_rejects_zero_timeout_without_mutating_store() {
        let service = service().await;
        let id = agent_id(1);
        service
            .register_agent(
                id,
                "worker.example:9000".into(),
                Timestamp::from_unix_millis(100),
            )
            .await
            .unwrap();

        let error = service
            .sweep_liveness(Timestamp::from_unix_millis(200), Duration::ZERO)
            .await
            .unwrap_err();

        assert_eq!(error.kind(), ErrorKind::InvalidInput);
        assert_eq!(
            service.store.get_agent(id).await.unwrap().health(),
            AgentHealth::Healthy
        );
    }

    #[tokio::test]
    async fn repeated_assignment_polls_return_the_same_owned_assignment_until_started() {
        let (service, agent_id, _, allocation_id) = scheduled_assignment(21).await;
        let now = Timestamp::from_unix_millis(250);
        let timeout = Duration::from_millis(1_000);

        let first = service
            .poll_assignment(agent_id, now, timeout)
            .await
            .unwrap()
            .unwrap();
        let second = service
            .poll_assignment(agent_id, now, timeout)
            .await
            .unwrap()
            .unwrap();

        assert_eq!(first, second);
        assert_eq!(first.allocation.id, allocation_id);
        assert_eq!(first.allocation.status, AllocationStatus::Assigned);
        assert_eq!(
            service
                .store
                .list_queued_assignments(agent_id)
                .await
                .unwrap()
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn poll_at_assignment_deadline_marks_lost_and_releases_reservation() {
        let (service, agent_id, job_id, allocation_id) = scheduled_assignment(22).await;
        let deadline = Timestamp::from_unix_millis(1_200);

        let assignment = service
            .poll_assignment(agent_id, deadline, Duration::from_millis(1_000))
            .await
            .unwrap();

        assert!(assignment.is_none());
        assert_eq!(
            service.store.get_job(job_id).await.unwrap().status(),
            JobStatus::Lost
        );
        let allocation = service.store.get_allocation(allocation_id).await.unwrap();
        assert_eq!(allocation.status(), AllocationStatus::Lost);
        assert_eq!(
            service
                .store
                .get_agent(agent_id)
                .await
                .unwrap()
                .availability(),
            AgentAvailability::Idle
        );
        assert!(
            service
                .store
                .list_queued_assignments(agent_id)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn zero_assignment_timeout_is_rejected_without_mutating_store() {
        let (service, agent_id, job_id, allocation_id) = scheduled_assignment(23).await;

        let now = Timestamp::from_unix_millis(250);
        let error = service
            .poll_assignment(agent_id, now, Duration::ZERO)
            .await
            .unwrap_err();
        let start_error = service
            .acknowledge_start(job_id, agent_id, allocation_id, now, now, Duration::ZERO)
            .await
            .unwrap_err();

        assert_eq!(error.kind(), ErrorKind::InvalidInput);
        assert_eq!(start_error.kind(), ErrorKind::InvalidInput);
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
    }

    #[tokio::test]
    async fn only_assigned_agent_can_acknowledge_start_and_retries_are_idempotent() {
        let (service, assigned_agent_id, job_id, allocation_id) = scheduled_assignment(24).await;
        let timestamp = Timestamp::from_unix_millis(250);
        let timeout = Duration::from_millis(1_000);
        service
            .register_agent(
                agent_id(25),
                "other-worker.example:9000".into(),
                Timestamp::from_unix_millis(100),
            )
            .await
            .unwrap();

        let wrong_agent = service
            .acknowledge_start(
                job_id,
                agent_id(25),
                allocation_id,
                timestamp,
                timestamp,
                timeout,
            )
            .await
            .unwrap_err();
        assert_eq!(wrong_agent.kind(), ErrorKind::Conflict);
        assert_eq!(
            service.store.get_job(job_id).await.unwrap().status(),
            JobStatus::Assigned
        );

        let first = service
            .acknowledge_start(
                job_id,
                assigned_agent_id,
                allocation_id,
                timestamp,
                timestamp,
                timeout,
            )
            .await
            .unwrap();
        let retry = service
            .acknowledge_start(
                job_id,
                assigned_agent_id,
                allocation_id,
                timestamp,
                timestamp,
                timeout,
            )
            .await
            .unwrap();

        assert_eq!(first, super::AssignmentStartOutcome::Started);
        assert_eq!(retry, super::AssignmentStartOutcome::Duplicate);
        assert_eq!(
            service.store.get_job(job_id).await.unwrap().status(),
            JobStatus::Running
        );
        assert!(
            service
                .store
                .list_queued_assignments(assigned_agent_id)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            service
                .poll_assignment(assigned_agent_id, timestamp, timeout)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn start_at_assignment_deadline_expires_instead_of_starting() {
        let (service, agent_id, job_id, allocation_id) = scheduled_assignment(26).await;

        let outcome = service
            .acknowledge_start(
                job_id,
                agent_id,
                allocation_id,
                Timestamp::from_unix_millis(1_200),
                Timestamp::from_unix_millis(1_200),
                Duration::from_millis(1_000),
            )
            .await
            .unwrap();

        assert_eq!(outcome, super::AssignmentStartOutcome::Expired);
        assert_eq!(
            service.store.get_job(job_id).await.unwrap().status(),
            JobStatus::Lost
        );
        assert_eq!(
            service
                .store
                .get_allocation(allocation_id)
                .await
                .unwrap()
                .status(),
            AllocationStatus::Lost
        );
        assert_eq!(
            service
                .store
                .get_agent(agent_id)
                .await
                .unwrap()
                .availability(),
            AgentAvailability::Idle
        );
    }

    #[tokio::test]
    async fn stale_start_for_previous_allocation_does_not_change_new_reservation() {
        let (service, agent_id, old_job_id, old_allocation_id) = scheduled_assignment(27).await;
        service
            .store
            .append_event(&JobEvent::Finished {
                job_id: old_job_id,
                allocation_id: old_allocation_id,
                agent_id,
                occurred_at: Timestamp::from_unix_millis(220),
                result: ProcessResult::SpawnFailed,
            })
            .await
            .unwrap();
        let new_job_id = job_id(28);
        let new_allocation_id = allocation_id(28);
        service
            .store
            .insert_pending_job(&Job::new(
                new_job_id,
                JobSpec::new("echo", vec!["again".into()], None, None).unwrap(),
                Timestamp::from_unix_millis(230),
            ))
            .await
            .unwrap();
        service
            .store
            .assign_allocation(Allocation::new(
                new_allocation_id,
                new_job_id,
                agent_id,
                NonZeroU32::new(1).unwrap(),
                Timestamp::from_unix_millis(240),
            ))
            .await
            .unwrap();

        let error = service
            .acknowledge_start(
                old_job_id,
                agent_id,
                old_allocation_id,
                Timestamp::from_unix_millis(250),
                Timestamp::from_unix_millis(250),
                Duration::from_millis(1_000),
            )
            .await
            .unwrap_err();

        assert_eq!(error.kind(), ErrorKind::Conflict);
        assert_eq!(
            service.store.get_job(new_job_id).await.unwrap().status(),
            JobStatus::Assigned
        );
        assert_eq!(
            service
                .store
                .get_allocation(new_allocation_id)
                .await
                .unwrap()
                .status(),
            AllocationStatus::Assigned
        );
        assert_eq!(
            service
                .store
                .list_queued_assignments(agent_id)
                .await
                .unwrap()
                .len(),
            1
        );
    }
}
