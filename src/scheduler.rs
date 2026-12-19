use crate::{
    domain::{Agent, AgentAvailability, AgentHealth, AgentId, Allocation, AllocationId, Timestamp},
    state::{QueuedAssignment, StateStore, storage_error::StorageError},
};
use std::{error::Error, fmt};
use std::{num::NonZeroU32, time::Duration};

#[derive(Clone)]
pub(crate) struct Scheduler {
    store: StateStore,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum TickOutcome {
    NoPendingJobs,
    NoEligibleAgent,
    Assigned(QueuedAssignment),
}

#[derive(Debug)]
pub(crate) enum SchedulerError {
    ZeroAssignmentTimeout,
    StateStore(StorageError),
}

impl From<StorageError> for SchedulerError {
    fn from(error: StorageError) -> Self {
        Self::StateStore(error)
    }
}

impl fmt::Display for SchedulerError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ZeroAssignmentTimeout => {
                formatter.write_str("assignment timeout must be greater than zero")
            }
            Self::StateStore(error) => error.fmt(formatter),
        }
    }
}

impl Error for SchedulerError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::StateStore(error) => Some(error),
            Self::ZeroAssignmentTimeout => None,
        }
    }
}

impl Scheduler {
    pub(crate) fn new(store: StateStore) -> Self {
        Self { store }
    }

    pub(crate) async fn tick(
        &self,
        now: Timestamp,
        assignment_timeout: Duration,
    ) -> Result<TickOutcome, SchedulerError> {
        if assignment_timeout.is_zero() {
            return Err(SchedulerError::ZeroAssignmentTimeout);
        }
        self.store
            .expire_assignments(now, assignment_timeout)
            .await?;
        let pending = self.store.list_pending_jobs().await?;
        if pending.is_empty() {
            return Ok(TickOutcome::NoPendingJobs);
        }
        // No agent advertises Docker support yet. Keep FIFO among runnable jobs.
        let Some(job) = pending
            .into_iter()
            .find(|job| job.spec().process_command().is_some())
        else {
            return Ok(TickOutcome::NoEligibleAgent);
        };
        let agents = self.store.list_agents().await?;
        let Some(agent_id) = select_agent(&agents) else {
            return Ok(TickOutcome::NoEligibleAgent);
        };

        let allocation = Allocation::new(
            AllocationId::new(),
            job.id(),
            agent_id,
            NonZeroU32::MIN,
            now,
        );
        Ok(TickOutcome::Assigned(
            self.store.assign_allocation(allocation).await?,
        ))
    }
}

pub(crate) fn select_agent(agents: &[Agent]) -> Option<AgentId> {
    agents
        .iter()
        .filter(|agent| {
            agent.health() == AgentHealth::Healthy
                && agent.availability() == AgentAvailability::Idle
        })
        .map(Agent::id)
        .min()
}

#[cfg(test)]
mod tests {
    use super::{Scheduler, SchedulerError, TickOutcome, select_agent};
    use crate::{
        domain::{
            Agent, AgentAvailability, AgentHealth, AgentId, Allocation, AllocationId,
            AllocationStatus, Job, JobId, JobSpec, JobStatus, Timestamp,
        },
        state::StateStore,
    };
    use std::{collections::BTreeMap, num::NonZeroU32, sync::Arc, time::Duration};

    fn job_id(suffix: u32) -> JobId {
        format!("00000000-0000-4000-8000-{suffix:012x}")
            .parse()
            .expect("fixed UUID is valid")
    }

    fn agent_id(suffix: u32) -> AgentId {
        format!("00000000-0000-4000-8001-{suffix:012x}")
            .parse()
            .expect("fixed UUID is valid")
    }

    fn allocation_id(suffix: u32) -> AllocationId {
        format!("00000000-0000-4000-8002-{suffix:012x}")
            .parse()
            .expect("fixed UUID is valid")
    }

    fn agent(suffix: u32, registered_at: u64) -> Agent {
        Agent::new(
            agent_id(suffix),
            "worker.example:9000".into(),
            Timestamp::from_unix_millis(registered_at),
        )
    }

    fn job(id: JobId, submitted_at: u64) -> Job {
        Job::new(
            id,
            JobSpec::new(
                "echo",
                vec!["hello".into()],
                Some(BTreeMap::from([("MODE".into(), "test".into())])),
                None,
            )
            .expect("fixture job spec is valid"),
            Timestamp::from_unix_millis(submitted_at),
        )
    }

    fn id_tick(result: TickOutcome) -> (JobId, AgentId, AllocationId) {
        match result {
            TickOutcome::Assigned(assignment) => (
                assignment.job_id(),
                assignment.agent_id(),
                assignment.allocation_id(),
            ),
            other => panic!("expected assignment, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn select_agent_returns_none_for_empty_snapshot() {
        assert_eq!(select_agent(&[]), None);
    }

    #[tokio::test]
    async fn select_agent_filters_candidates_and_is_independent_of_input_order() {
        let mut busy = agent(1, 100);
        busy.set_availability(AgentAvailability::Busy);
        let mut unhealthy = agent(2, 100);
        unhealthy.mark_unhealthy();
        let candidates = vec![agent(9, 100), busy, unhealthy, agent(4, 100)];

        assert_eq!(select_agent(&candidates), Some(agent_id(4)));
        assert_eq!(
            select_agent(&candidates.into_iter().rev().collect::<Vec<_>>()),
            Some(agent_id(4))
        );
    }

    #[tokio::test]
    async fn select_agent_returns_none_when_no_candidate_is_healthy_and_idle() {
        let mut busy = agent(1, 100);
        busy.set_availability(AgentAvailability::Busy);
        let mut unhealthy = agent(2, 100);
        unhealthy.mark_unhealthy();
        assert_eq!(select_agent(&[busy, unhealthy]), None);
    }

    #[tokio::test]
    async fn tick_assigns_fifo_job_to_lowest_healthy_idle_agent_and_queues_assignment() {
        let store = StateStore::fixture().await;
        let first_job_id = job_id(1);
        let second_job_id = job_id(2);
        store
            .insert_pending_job(&job(first_job_id, 200))
            .await
            .unwrap();
        store
            .insert_pending_job(&job(second_job_id, 100))
            .await
            .unwrap();
        store.register_agent(&agent(9, 100)).await.unwrap();
        store.register_agent(&agent(4, 100)).await.unwrap();
        let scheduler = Scheduler::new(store.clone());

        let result = scheduler
            .tick(Timestamp::from_unix_millis(300), Duration::from_secs(30))
            .await
            .unwrap();
        let (assigned_job_id, assigned_agent_id, allocation_id) = id_tick(result);

        assert_eq!(assigned_job_id, first_job_id);
        assert_eq!(assigned_agent_id, agent_id(4));
        assert_eq!(
            store.get_job(first_job_id).await.unwrap().status(),
            JobStatus::Assigned
        );
        assert_eq!(
            store.get_job(second_job_id).await.unwrap().status(),
            JobStatus::Pending
        );
        assert_eq!(
            store.get_agent(agent_id(4)).await.unwrap().availability(),
            AgentAvailability::Busy
        );
        assert_eq!(
            store.get_agent(agent_id(9)).await.unwrap().availability(),
            AgentAvailability::Idle
        );
        let allocation = store
            .get_allocation_for_job(first_job_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(allocation.id(), allocation_id);
        assert_eq!(allocation.status(), AllocationStatus::Assigned);
        assert_eq!(allocation.attempt().get(), 1);
        assert_eq!(
            store
                .list_pending_jobs()
                .await
                .unwrap()
                .iter()
                .map(Job::id)
                .collect::<Vec<_>>(),
            vec![second_job_id]
        );
        assert_eq!(
            store.list_queued_assignments(agent_id(4)).await.unwrap(),
            vec![match result {
                TickOutcome::Assigned(assignment) => assignment,
                _ => unreachable!(),
            }]
        );
        assert_eq!(
            store.list_queued_assignments(agent_id(9)).await.unwrap(),
            Vec::new()
        );

        let next_result = scheduler
            .tick(Timestamp::from_unix_millis(301), Duration::from_secs(30))
            .await
            .unwrap();
        let (next_job_id, next_agent_id, _) = id_tick(next_result);
        assert_eq!(next_job_id, second_job_id);
        assert_eq!(next_agent_id, agent_id(9));
    }

    #[tokio::test]
    async fn tick_reports_no_pending_job_without_changing_agents() {
        let store = StateStore::fixture().await;
        store.register_agent(&agent(1, 100)).await.unwrap();
        let scheduler = Scheduler::new(store.clone());

        assert_eq!(
            scheduler
                .tick(Timestamp::from_unix_millis(200), Duration::from_secs(30))
                .await
                .unwrap(),
            TickOutcome::NoPendingJobs
        );
        assert_eq!(
            store.get_agent(agent_id(1)).await.unwrap().availability(),
            AgentAvailability::Idle
        );
    }

    #[tokio::test]
    async fn tick_keeps_job_pending_when_there_is_no_eligible_agent() {
        let store = StateStore::fixture().await;
        let pending_id = job_id(1);
        store
            .insert_pending_job(&job(pending_id, 100))
            .await
            .unwrap();
        store.register_agent(&agent(2, 10)).await.unwrap();
        store
            .sweep_liveness(Timestamp::from_unix_millis(100), Duration::from_millis(50))
            .await
            .unwrap();
        store.register_agent(&agent(1, 100)).await.unwrap();
        store
            .insert_pending_job(&job(job_id(2), 100))
            .await
            .unwrap();
        store
            .assign_allocation(crate::domain::Allocation::new(
                allocation_id(2),
                job_id(2),
                agent_id(1),
                std::num::NonZeroU32::MIN,
                Timestamp::from_unix_millis(100),
            ))
            .await
            .unwrap();
        let scheduler = Scheduler::new(store.clone());

        assert_eq!(
            scheduler
                .tick(Timestamp::from_unix_millis(200), Duration::from_secs(30))
                .await
                .unwrap(),
            TickOutcome::NoEligibleAgent
        );
        assert_eq!(
            store.get_job(pending_id).await.unwrap().status(),
            JobStatus::Pending
        );
        assert_eq!(store.list_pending_jobs().await.unwrap().len(), 1);
        assert_eq!(
            store.get_agent(agent_id(1)).await.unwrap().availability(),
            AgentAvailability::Busy
        );
        assert_eq!(
            store.get_agent(agent_id(2)).await.unwrap().health(),
            AgentHealth::Unhealthy
        );
    }

    #[tokio::test]
    async fn tick_keeps_job_pending_when_no_agents_are_registered() {
        let store = StateStore::fixture().await;
        let pending_id = job_id(1);
        store
            .insert_pending_job(&job(pending_id, 100))
            .await
            .unwrap();
        let scheduler = Scheduler::new(store.clone());

        assert_eq!(
            scheduler
                .tick(Timestamp::from_unix_millis(200), Duration::from_secs(30))
                .await
                .unwrap(),
            TickOutcome::NoEligibleAgent
        );
        assert_eq!(
            store.get_job(pending_id).await.unwrap().status(),
            JobStatus::Pending
        );
        assert_eq!(store.list_pending_jobs().await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn concurrent_ticks_assign_a_pending_job_at_most_once() {
        let store = StateStore::fixture().await;
        let pending_id = job_id(1);
        store
            .insert_pending_job(&job(pending_id, 100))
            .await
            .unwrap();
        store.register_agent(&agent(1, 100)).await.unwrap();
        store.register_agent(&agent(2, 100)).await.unwrap();

        let barrier = Arc::new(tokio::sync::Barrier::new(3));
        let workers = (0..2)
            .map(|_| {
                let store = store.clone();
                let barrier = Arc::clone(&barrier);
                tokio::spawn(async move {
                    let scheduler = Scheduler::new(store);
                    barrier.wait().await;
                    scheduler
                        .tick(Timestamp::from_unix_millis(200), Duration::from_secs(30))
                        .await
                })
            })
            .collect::<Vec<_>>();
        barrier.wait().await;

        let mut outcomes = Vec::new();
        for worker in workers {
            outcomes.push(worker.await.unwrap());
        }
        let assignments = outcomes
            .iter()
            .filter_map(|outcome| match outcome {
                Ok(TickOutcome::Assigned(assignment)) => Some(*assignment),
                _ => None,
            })
            .collect::<Vec<_>>();

        assert_eq!(assignments.len(), 1);
        assert_eq!(assignments[0].job_id(), pending_id);
        assert_eq!(
            store.get_job(pending_id).await.unwrap().status(),
            JobStatus::Assigned
        );
        assert_eq!(
            store
                .get_allocation_for_job(pending_id)
                .await
                .unwrap()
                .unwrap()
                .status(),
            AllocationStatus::Assigned
        );
        let queued_assignments = store
            .list_queued_assignments(agent_id(1))
            .await
            .unwrap()
            .len()
            + store
                .list_queued_assignments(agent_id(2))
                .await
                .unwrap()
                .len();
        assert_eq!(queued_assignments, 1);

        for outcome in outcomes {
            match outcome {
                Ok(TickOutcome::Assigned(_)) | Ok(TickOutcome::NoPendingJobs) => {}
                Err(SchedulerError::StateStore(e)) => assert_eq!(
                    e.code(),
                    crate::state::storage_error::StorageErrorCode::Conflict
                ),
                other => panic!("unexpected concurrent scheduler outcome: {other:?}"),
            }
        }
    }

    #[tokio::test]
    async fn tick_expires_assignment_before_scheduling_pending_job() {
        let store = StateStore::fixture().await;
        let expired_job_id = job_id(1);
        let pending_job_id = job_id(2);
        let agent_id = agent_id(1);
        store
            .insert_pending_job(&job(expired_job_id, 100))
            .await
            .unwrap();
        store
            .insert_pending_job(&job(pending_job_id, 200))
            .await
            .unwrap();
        store.register_agent(&agent(1, 100)).await.unwrap();
        store
            .assign_allocation(Allocation::new(
                allocation_id(1),
                expired_job_id,
                agent_id,
                NonZeroU32::MIN,
                Timestamp::from_unix_millis(150),
            ))
            .await
            .unwrap();
        let scheduler = Scheduler::new(store.clone());

        let result = scheduler
            .tick(Timestamp::from_unix_millis(250), Duration::from_millis(100))
            .await
            .unwrap();
        let (assigned_job_id, assigned_agent_id, _) = id_tick(result);

        assert_eq!(assigned_job_id, pending_job_id);
        assert_eq!(assigned_agent_id, agent_id);
        assert_eq!(
            store.get_job(expired_job_id).await.unwrap().status(),
            JobStatus::Lost
        );
        assert_eq!(
            store.get_job(pending_job_id).await.unwrap().status(),
            JobStatus::Assigned
        );
        assert_eq!(
            store.get_agent(agent_id).await.unwrap().availability(),
            AgentAvailability::Busy
        );
    }

    #[tokio::test]
    async fn tick_rejects_zero_assignment_timeout_without_expiring_assignments() {
        let store = StateStore::fixture().await;
        let assigned_job_id = job_id(1);
        let agent_id = agent_id(1);
        store
            .insert_pending_job(&job(assigned_job_id, 100))
            .await
            .unwrap();
        store.register_agent(&agent(1, 100)).await.unwrap();
        store
            .assign_allocation(Allocation::new(
                allocation_id(1),
                assigned_job_id,
                agent_id,
                NonZeroU32::MIN,
                Timestamp::from_unix_millis(150),
            ))
            .await
            .unwrap();
        let scheduler = Scheduler::new(store.clone());

        assert!(
            scheduler
                .tick(Timestamp::from_unix_millis(150), Duration::ZERO)
                .await
                .is_err()
        );
        assert_eq!(
            store.get_job(assigned_job_id).await.unwrap().status(),
            JobStatus::Assigned
        );
        assert_eq!(
            store.get_agent(agent_id).await.unwrap().availability(),
            AgentAvailability::Busy
        );
        assert_eq!(
            store.list_queued_assignments(agent_id).await.unwrap().len(),
            1
        );
    }

    #[tokio::test]
    async fn tick_error_does_not_partially_reserve_or_dequeue() {
        let store = StateStore::fixture().await;
        let pending_id = job_id(1);
        store
            .insert_pending_job(&job(pending_id, 200))
            .await
            .unwrap();
        store.register_agent(&agent(1, 100)).await.unwrap();
        let scheduler = Scheduler::new(store.clone());

        assert!(
            scheduler
                .tick(Timestamp::from_unix_millis(199), Duration::from_secs(30))
                .await
                .is_err()
        );
        assert_eq!(
            store.get_job(pending_id).await.unwrap().status(),
            JobStatus::Pending
        );
        assert_eq!(store.list_pending_jobs().await.unwrap().len(), 1);
        assert_eq!(
            store.get_agent(agent_id(1)).await.unwrap().availability(),
            AgentAvailability::Idle
        );
        assert!(
            store
                .get_allocation_for_job(pending_id)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            store
                .list_queued_assignments(agent_id(1))
                .await
                .unwrap()
                .is_empty()
        );
    }
}
