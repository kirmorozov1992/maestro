use super::storage_error::{StorageError, StorageErrorCode};
use crate::domain::{
    Agent, AgentAvailability, AgentHealth, AgentId, Allocation, AllocationId,
    AllocationLifecycleState, AllocationStatus, ApplyOutcome, Job, JobEvent, JobId,
    JobLifecycleState, JobSpec, JobStatus, LostReason, TerminalResult, Timestamp, apply_event,
};
use crate::state::store::{AssignmentStartOutcome, QueuedAssignment};
use serde::{Serialize, de::DeserializeOwned};
use sqlx::{
    Row, SqlitePool,
    migrate::Migrator,
    sqlite::{SqliteConnectOptions, SqlitePoolOptions, SqliteRow, SqliteSynchronous},
};
use std::{num::NonZeroU32, path::Path, str::FromStr, time::Duration};

const SPEC_VERSION: i64 = 1;
const SQLITE_BUSY_TIMEOUT: Duration = Duration::from_secs(5);
static MIGRATOR: Migrator = sqlx::migrate!("./migrations");
const JOB_FIELDS: &str = "id, spec_version, spec_json, status, submitted_at_ms, updated_at_ms, started_at_ms, finished_at_ms, terminal_result_json, terminal_allocation_id, terminal_agent_id";
const JOB_FIELDS_J: &str = "j.id AS id, j.spec_version AS spec_version, j.spec_json AS spec_json, j.status AS status, j.submitted_at_ms AS submitted_at_ms, j.updated_at_ms AS updated_at_ms, j.started_at_ms AS started_at_ms, j.finished_at_ms AS finished_at_ms, j.terminal_result_json AS terminal_result_json, j.terminal_allocation_id AS terminal_allocation_id, j.terminal_agent_id AS terminal_agent_id";
const ALLOCATION_FIELDS_A: &str = "a.id AS allocation_id, a.job_id AS allocation_job_id, a.agent_id AS allocation_agent_id, a.status AS allocation_status, a.attempt AS allocation_attempt, a.assigned_at_ms AS allocation_assigned_at_ms, a.started_at_ms AS allocation_started_at_ms, a.finished_at_ms AS allocation_finished_at_ms";
const AGENT_FIELDS: &str =
    "id, address, last_heartbeat_at_ms, health, availability, reservation_allocation_id";
const AGENT_FIELDS_A: &str = "a.id AS id, a.address AS address, a.last_heartbeat_at_ms AS last_heartbeat_at_ms, a.health AS health, a.availability AS availability, a.reservation_allocation_id AS reservation_allocation_id";

/// Async SQLite storage foundation. Application and scheduler wiring is kept
/// for the later M10 steps so their state transitions can move atomically.
pub(crate) struct SqliteStateStore {
    pool: SqlitePool,
}

#[derive(Debug)]
struct StoredJob {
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

struct StoredAgent {
    agent: Agent,
    reservation: Option<AllocationId>,
}

impl StoredJob {
    fn into_job(self) -> Job {
        Job::from_persisted(
            self.id,
            self.spec,
            JobLifecycleState {
                status: self.status,
                submitted_at: self.submitted_at,
                updated_at: self.updated_at,
                started_at: self.started_at,
                finished_at: self.finished_at,
                terminal_result: self.terminal_result,
                terminal_allocation: self.terminal_allocation,
            },
        )
    }
}

impl SqliteStateStore {
    pub(crate) async fn open(path: &Path) -> Result<Self, StorageError> {
        let options = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true)
            .foreign_keys(true)
            .busy_timeout(SQLITE_BUSY_TIMEOUT)
            .synchronous(SqliteSynchronous::Full);
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(options)
            .await
            .map_err(|error| StorageError::with_source(StorageErrorCode::Connection, error))?;

        if let Err(error) = MIGRATOR.run(&pool).await {
            pool.close().await;
            return Err(StorageError::with_source(
                StorageErrorCode::Migration,
                error,
            ));
        }

        Ok(Self { pool })
    }

    pub(crate) async fn close(&self) {
        self.pool.close().await;
    }

    pub(crate) async fn insert_pending_job(&self, job: &Job) -> Result<(), StorageError> {
        if job.status() != JobStatus::Pending {
            return Err(StorageError::with_source(
                StorageErrorCode::InvalidData,
                InvalidPendingJobStatus,
            ));
        }

        let spec_json = serde_json::to_string(job.spec())
            .map_err(|error| StorageError::with_source(StorageErrorCode::InvalidData, error))?;
        let submitted_at = encode_timestamp(job.submitted_at());
        let updated_at = encode_timestamp(job.updated_at());
        let mut transaction = self.pool.begin().await.map_err(StorageError::from_sqlx)?;
        sqlx::query(
            "INSERT INTO jobs \
             (id, spec_version, spec_json, status, submitted_at_ms, updated_at_ms) \
             VALUES (?, ?, ?, 'pending', ?, ?)",
        )
        .bind(job.id().to_string())
        .bind(SPEC_VERSION)
        .bind(spec_json)
        .bind(submitted_at)
        .bind(updated_at)
        .execute(&mut *transaction)
        .await
        .map_err(StorageError::from_sqlx)?;
        sqlx::query("INSERT INTO pending_queue (job_id) VALUES (?)")
            .bind(job.id().to_string())
            .execute(&mut *transaction)
            .await
            .map_err(StorageError::from_sqlx)?;
        transaction.commit().await.map_err(StorageError::from_sqlx)
    }

    pub(crate) async fn get_job(&self, id: JobId) -> Result<Job, StorageError> {
        let query = format!("SELECT {JOB_FIELDS} FROM jobs WHERE id = ?");
        let row = sqlx::query(&query)
            .bind(id.to_string())
            .fetch_optional(&self.pool)
            .await
            .map_err(StorageError::from_sqlx)?
            .ok_or_else(|| missing_job(id))?;

        decode_job(&row).map(StoredJob::into_job)
    }

    pub(crate) async fn list_jobs(&self) -> Result<Vec<Job>, StorageError> {
        let query = format!("SELECT {JOB_FIELDS} FROM jobs ORDER BY submitted_at_ms ASC, id ASC");
        let rows = sqlx::query(&query)
            .fetch_all(&self.pool)
            .await
            .map_err(StorageError::from_sqlx)?;

        rows.into_iter()
            .map(|row| decode_job(&row).map(StoredJob::into_job))
            .collect()
    }

    pub(crate) async fn get_job_with_allocation(
        &self,
        id: JobId,
    ) -> Result<(Job, Option<Allocation>), StorageError> {
        let query = format!(
            "SELECT {JOB_FIELDS_J}, {ALLOCATION_FIELDS_A} \
             FROM jobs j \
             LEFT JOIN allocations a ON a.id = ( \
                 SELECT a2.id FROM allocations a2 WHERE a2.job_id = j.id \
                 ORDER BY a2.attempt DESC, a2.id ASC LIMIT 1 \
             ) \
             WHERE j.id = ?"
        );
        let row = sqlx::query(&query)
            .bind(id.to_string())
            .fetch_optional(&self.pool)
            .await
            .map_err(StorageError::from_sqlx)?
            .ok_or_else(|| missing_job(id))?;
        let job = decode_job(&row)?.into_job();
        let allocation = decode_optional_allocation(&row)?;
        Ok((job, allocation))
    }

    pub(crate) async fn list_jobs_with_allocations(
        &self,
    ) -> Result<Vec<(Job, Option<Allocation>)>, StorageError> {
        let query = format!(
            "SELECT {JOB_FIELDS_J}, {ALLOCATION_FIELDS_A} \
             FROM jobs j \
             LEFT JOIN allocations a ON a.id = ( \
                 SELECT a2.id FROM allocations a2 WHERE a2.job_id = j.id \
                 ORDER BY a2.attempt DESC, a2.id ASC LIMIT 1 \
             ) \
             ORDER BY j.submitted_at_ms ASC, j.id ASC"
        );
        let rows = sqlx::query(&query)
            .fetch_all(&self.pool)
            .await
            .map_err(StorageError::from_sqlx)?;

        rows.into_iter()
            .map(|row| {
                let job = decode_job(&row)?.into_job();
                let allocation = decode_optional_allocation(&row)?;
                Ok((job, allocation))
            })
            .collect()
    }

    pub(crate) async fn list_pending_jobs(&self) -> Result<Vec<Job>, StorageError> {
        let mut transaction = self.pool.begin().await.map_err(StorageError::from_sqlx)?;
        let counts = sqlx::query(
            "SELECT \
             (SELECT COUNT(*) FROM jobs WHERE status = 'pending') AS pending_count, \
             (SELECT COUNT(*) FROM pending_queue) AS queue_count, \
             (SELECT COUNT(*) FROM pending_queue q LEFT JOIN jobs j ON j.id = q.job_id \
              WHERE j.id IS NULL OR j.status <> 'pending') AS invalid_count",
        )
        .fetch_one(&mut *transaction)
        .await
        .map_err(StorageError::from_sqlx)?;
        let pending_count: i64 = counts
            .try_get("pending_count")
            .map_err(StorageError::from_sqlx)?;
        let queue_count: i64 = counts
            .try_get("queue_count")
            .map_err(StorageError::from_sqlx)?;
        let invalid_count: i64 = counts
            .try_get("invalid_count")
            .map_err(StorageError::from_sqlx)?;
        if pending_count != queue_count || invalid_count != 0 {
            return Err(invalid_pending_queue());
        }

        let query = format!(
            "SELECT {JOB_FIELDS_J} FROM pending_queue q \
             INNER JOIN jobs j ON j.id = q.job_id ORDER BY q.queue_seq ASC"
        );
        let rows = sqlx::query(&query)
            .fetch_all(&mut *transaction)
            .await
            .map_err(StorageError::from_sqlx)?;
        if rows.len() as i64 != queue_count {
            return Err(invalid_pending_queue());
        }

        let pending = rows
            .into_iter()
            .map(|row| {
                let job = decode_job(&row)?.into_job();
                if job.status() != JobStatus::Pending {
                    return Err(invalid_pending_queue());
                }
                Ok(job)
            })
            .collect::<Result<Vec<_>, StorageError>>()?;
        transaction
            .commit()
            .await
            .map_err(StorageError::from_sqlx)?;
        Ok(pending)
    }

    pub(crate) async fn register_agent(&self, agent: &Agent) -> Result<(), StorageError> {
        if agent.address().trim().is_empty() || agent.availability() != AgentAvailability::Idle {
            return Err(StorageError::with_source(
                StorageErrorCode::InvalidData,
                InvalidAgentRegistration,
            ));
        }
        let mut transaction = self.pool.begin().await.map_err(StorageError::from_sqlx)?;
        let exists: i64 = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM agents WHERE id = ?)")
            .bind(agent.id().to_string())
            .fetch_one(&mut *transaction)
            .await
            .map_err(StorageError::from_sqlx)?;
        if exists != 0 {
            return Err(already_exists("agent", agent.id()));
        }
        sqlx::query(
            "INSERT INTO agents \
             (id, address, last_heartbeat_at_ms, health, availability) \
             VALUES (?, ?, ?, ?, 'idle')",
        )
        .bind(agent.id().to_string())
        .bind(agent.address())
        .bind(encode_timestamp(agent.last_heartbeat_at()))
        .bind(encode_enum(&agent.health())?)
        .execute(&mut *transaction)
        .await
        .map_err(StorageError::from_sqlx)?;
        transaction.commit().await.map_err(StorageError::from_sqlx)
    }

    pub(crate) async fn list_agents(&self) -> Result<Vec<Agent>, StorageError> {
        let query = format!("SELECT {AGENT_FIELDS} FROM agents ORDER BY id ASC");
        let rows = sqlx::query(&query)
            .fetch_all(&self.pool)
            .await
            .map_err(StorageError::from_sqlx)?;
        rows.into_iter()
            .map(|row| decode_agent(&row).map(|stored| stored.agent))
            .collect()
    }

    pub(crate) async fn get_agent(&self, id: AgentId) -> Result<Agent, StorageError> {
        let query = format!("SELECT {AGENT_FIELDS} FROM agents WHERE id = ?");
        let row = sqlx::query(&query)
            .bind(id.to_string())
            .fetch_optional(&self.pool)
            .await
            .map_err(StorageError::from_sqlx)?
            .ok_or_else(|| missing_entity("agent", id))?;
        decode_agent(&row).map(|stored| stored.agent)
    }

    pub(crate) async fn update_heartbeat(
        &self,
        id: AgentId,
        timestamp: Timestamp,
    ) -> Result<(), StorageError> {
        let mut transaction = self.pool.begin().await.map_err(StorageError::from_sqlx)?;
        let query = format!("SELECT {AGENT_FIELDS} FROM agents WHERE id = ?");
        let row = sqlx::query(&query)
            .bind(id.to_string())
            .fetch_optional(&mut *transaction)
            .await
            .map_err(StorageError::from_sqlx)?
            .ok_or_else(|| missing_entity("agent", id))?;
        let stored = decode_agent(&row)?;
        let recorded_at = stored.agent.last_heartbeat_at();
        if timestamp < recorded_at {
            return Err(conflict(
                "agent",
                id,
                format!(
                    "heartbeat timestamp {} is older than recorded timestamp {}",
                    timestamp.as_unix_millis(),
                    recorded_at.as_unix_millis()
                ),
            ));
        }
        let result = sqlx::query("UPDATE agents SET last_heartbeat_at_ms = ? WHERE id = ?")
            .bind(encode_timestamp(timestamp))
            .bind(id.to_string())
            .execute(&mut *transaction)
            .await
            .map_err(StorageError::from_sqlx)?;
        ensure_one_row(
            result.rows_affected(),
            "heartbeat update did not match its agent",
        )?;
        transaction.commit().await.map_err(StorageError::from_sqlx)
    }

    pub(crate) async fn assign_allocation(
        &self,
        allocation: Allocation,
    ) -> Result<QueuedAssignment, StorageError> {
        let job_id = allocation.job_id();
        let agent_id = allocation.agent_id();
        let allocation_id = allocation.id();
        let mut transaction = self.pool.begin().await.map_err(StorageError::from_sqlx)?;

        if allocation.status() != AllocationStatus::Assigned {
            return Err(conflict(
                "allocation",
                allocation_id,
                "a new scheduler assignment must be assigned",
            ));
        }
        let allocation_exists: i64 = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM allocations WHERE id = ?) \
             OR EXISTS(SELECT 1 FROM agents WHERE reservation_allocation_id = ?)",
        )
        .bind(allocation_id.to_string())
        .bind(allocation_id.to_string())
        .fetch_one(&mut *transaction)
        .await
        .map_err(StorageError::from_sqlx)?;
        if allocation_exists != 0 {
            return Err(already_exists("allocation", allocation_id));
        }

        let job_query = format!("SELECT {JOB_FIELDS} FROM jobs WHERE id = ?");
        let job_row = sqlx::query(&job_query)
            .bind(job_id.to_string())
            .fetch_optional(&mut *transaction)
            .await
            .map_err(StorageError::from_sqlx)?
            .ok_or_else(|| missing_job(job_id))?;
        let mut job = decode_job(&job_row)?.into_job();
        if job.status() != JobStatus::Pending {
            return Err(conflict(
                "job",
                job_id,
                format!("assignment requires a pending job, got {:?}", job.status()),
            ));
        }
        let pending_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM pending_queue WHERE job_id = ?")
                .bind(job_id.to_string())
                .fetch_one(&mut *transaction)
                .await
                .map_err(StorageError::from_sqlx)?;
        if pending_count != 1 {
            return Err(invalid_pending_queue());
        }
        let existing_job_allocation: i64 =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM allocations WHERE job_id = ?)")
                .bind(job_id.to_string())
                .fetch_one(&mut *transaction)
                .await
                .map_err(StorageError::from_sqlx)?;
        if existing_job_allocation != 0 {
            return Err(conflict(
                "job",
                job_id,
                "an allocation already exists for this job",
            ));
        }

        let agent_query = format!("SELECT {AGENT_FIELDS} FROM agents WHERE id = ?");
        let agent_row = sqlx::query(&agent_query)
            .bind(agent_id.to_string())
            .fetch_optional(&mut *transaction)
            .await
            .map_err(StorageError::from_sqlx)?
            .ok_or_else(|| missing_entity("agent", agent_id))?;
        let mut stored_agent = decode_agent(&agent_row)?;
        if stored_agent.agent.health() != AgentHealth::Healthy {
            return Err(conflict(
                "agent",
                agent_id,
                "unhealthy agents cannot be assigned",
            ));
        }
        match (stored_agent.reservation, stored_agent.agent.availability()) {
            (Some(_), AgentAvailability::Busy) => {
                return Err(conflict(
                    "agent",
                    agent_id,
                    "agent already has a reservation",
                ));
            }
            (None, AgentAvailability::Idle) => {}
            _ => return Err(invalid_agent_reservation()),
        }
        let active_for_agent: i64 = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM allocations \
             WHERE agent_id = ? AND status IN ('assigned', 'running'))",
        )
        .bind(agent_id.to_string())
        .fetch_one(&mut *transaction)
        .await
        .map_err(StorageError::from_sqlx)?;
        if active_for_agent != 0 {
            return Err(invariant(
                "active allocation exists without an agent reservation",
            ));
        }

        let event = JobEvent::Assigned {
            job_id,
            allocation_id,
            agent_id,
            occurred_at: allocation.assigned_at(),
        };
        let mut assigned_allocation = allocation;
        let outcome = apply_event(&mut job, Some(&mut assigned_allocation), &event)
            .map_err(|error| StorageError::with_source(StorageErrorCode::Conflict, error))?;
        if outcome != ApplyOutcome::Applied {
            return Err(invariant(
                "new assignment did not apply its domain transition",
            ));
        }

        persist_job(&mut transaction, &job).await?;
        sqlx::query(
            "INSERT INTO allocations \
             (id, job_id, agent_id, status, attempt, assigned_at_ms) \
             VALUES (?, ?, ?, 'assigned', ?, ?)",
        )
        .bind(allocation_id.to_string())
        .bind(job_id.to_string())
        .bind(agent_id.to_string())
        .bind(i64::from(assigned_allocation.attempt().get()))
        .bind(encode_timestamp(assigned_allocation.assigned_at()))
        .execute(&mut *transaction)
        .await
        .map_err(StorageError::from_sqlx)?;

        stored_agent.agent.set_availability(AgentAvailability::Busy);
        persist_agent(&mut transaction, &stored_agent.agent, Some(allocation_id)).await?;
        let pending_delete = sqlx::query("DELETE FROM pending_queue WHERE job_id = ?")
            .bind(job_id.to_string())
            .execute(&mut *transaction)
            .await
            .map_err(StorageError::from_sqlx)?;
        ensure_one_row(
            pending_delete.rows_affected(),
            "pending assignment did not remove exactly one queue entry",
        )?;
        sqlx::query("INSERT INTO assignment_queue (agent_id, allocation_id) VALUES (?, ?)")
            .bind(agent_id.to_string())
            .bind(allocation_id.to_string())
            .execute(&mut *transaction)
            .await
            .map_err(StorageError::from_sqlx)?;
        transaction
            .commit()
            .await
            .map_err(StorageError::from_sqlx)?;

        Ok(QueuedAssignment::new(job_id, agent_id, allocation_id))
    }

    pub(crate) async fn list_queued_assignments(
        &self,
        agent_id: AgentId,
    ) -> Result<Vec<QueuedAssignment>, StorageError> {
        let mut transaction = self.pool.begin().await.map_err(StorageError::from_sqlx)?;
        let agent_exists: i64 =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM agents WHERE id = ?)")
                .bind(agent_id.to_string())
                .fetch_one(&mut *transaction)
                .await
                .map_err(StorageError::from_sqlx)?;
        if agent_exists == 0 {
            return Err(missing_entity("agent", agent_id));
        }
        let rows = sqlx::query(
            "SELECT a.job_id AS job_id, q.agent_id AS agent_id, \
             q.allocation_id AS allocation_id \
             FROM assignment_queue q \
             INNER JOIN allocations a ON a.id = q.allocation_id AND a.agent_id = q.agent_id \
             WHERE q.agent_id = ? ORDER BY q.delivery_seq ASC",
        )
        .bind(agent_id.to_string())
        .fetch_all(&mut *transaction)
        .await
        .map_err(StorageError::from_sqlx)?;
        let assignments = rows
            .iter()
            .map(|row| {
                let job_id =
                    parse_field::<JobId>(row.try_get("job_id").map_err(StorageError::from_sqlx)?)?;
                let queued_agent_id = parse_field::<AgentId>(
                    row.try_get("agent_id").map_err(StorageError::from_sqlx)?,
                )?;
                let allocation_id = parse_field::<AllocationId>(
                    row.try_get("allocation_id")
                        .map_err(StorageError::from_sqlx)?,
                )?;
                if queued_agent_id != agent_id {
                    return Err(invariant(
                        "assignment queue is stored under the wrong agent",
                    ));
                }
                Ok(QueuedAssignment::new(
                    job_id,
                    queued_agent_id,
                    allocation_id,
                ))
            })
            .collect::<Result<Vec<_>, StorageError>>()?;
        transaction
            .commit()
            .await
            .map_err(StorageError::from_sqlx)?;
        Ok(assignments)
    }

    pub(crate) async fn poll_assignment(
        &self,
        agent_id: AgentId,
        now: Timestamp,
        timeout: Duration,
    ) -> Result<Option<(Job, Allocation)>, StorageError> {
        let mut transaction = self.pool.begin().await.map_err(StorageError::from_sqlx)?;
        let agent_query = format!("SELECT {AGENT_FIELDS} FROM agents WHERE id = ?");
        let agent_row = sqlx::query(&agent_query)
            .bind(agent_id.to_string())
            .fetch_optional(&mut *transaction)
            .await
            .map_err(StorageError::from_sqlx)?
            .ok_or_else(|| missing_entity("agent", agent_id))?;
        let mut stored_agent = decode_agent(&agent_row)?;

        let queue_row = sqlx::query(
            "SELECT a.job_id AS job_id, q.agent_id AS agent_id, \
             q.allocation_id AS allocation_id \
             FROM assignment_queue q \
             INNER JOIN allocations a ON a.id = q.allocation_id AND a.agent_id = q.agent_id \
             WHERE q.agent_id = ? ORDER BY q.delivery_seq ASC LIMIT 1",
        )
        .bind(agent_id.to_string())
        .fetch_optional(&mut *transaction)
        .await
        .map_err(StorageError::from_sqlx)?;
        let Some(queue_row) = queue_row else {
            transaction
                .commit()
                .await
                .map_err(StorageError::from_sqlx)?;
            return Ok(None);
        };
        let queued_job_id = parse_field::<JobId>(
            queue_row
                .try_get("job_id")
                .map_err(StorageError::from_sqlx)?,
        )?;
        let queued_agent_id = parse_field::<AgentId>(
            queue_row
                .try_get("agent_id")
                .map_err(StorageError::from_sqlx)?,
        )?;
        let allocation_id = parse_field::<AllocationId>(
            queue_row
                .try_get("allocation_id")
                .map_err(StorageError::from_sqlx)?,
        )?;
        let assignment = QueuedAssignment::new(queued_job_id, queued_agent_id, allocation_id);
        if assignment.agent_id() != agent_id {
            return Err(invariant(
                "assignment queue is stored under the wrong agent",
            ));
        }

        let allocation_query =
            format!("SELECT {ALLOCATION_FIELDS_A} FROM allocations a WHERE a.id = ?");
        let allocation_row = sqlx::query(&allocation_query)
            .bind(allocation_id.to_string())
            .fetch_optional(&mut *transaction)
            .await
            .map_err(StorageError::from_sqlx)?
            .ok_or_else(|| invariant("assignment queue references a missing allocation"))?;
        let mut allocation = decode_allocation(&allocation_row)?;
        let job_query = format!("SELECT {JOB_FIELDS} FROM jobs WHERE id = ?");
        let job_row = sqlx::query(&job_query)
            .bind(queued_job_id.to_string())
            .fetch_optional(&mut *transaction)
            .await
            .map_err(StorageError::from_sqlx)?
            .ok_or_else(|| invariant("assignment queue references a missing job"))?;
        let mut job = decode_job(&job_row)?.into_job();
        if allocation.job_id() != queued_job_id
            || allocation.agent_id() != agent_id
            || allocation.status() != AllocationStatus::Assigned
            || job.status() != JobStatus::Assigned
            || stored_agent.reservation != Some(allocation_id)
            || stored_agent.agent.availability() != AgentAvailability::Busy
        {
            return Err(invariant(
                "queued assignment does not match the active reservation",
            ));
        }

        if assignment_expired(now, allocation.assigned_at(), timeout) {
            expire_assignment_in_transaction(
                &mut transaction,
                &mut job,
                &mut allocation,
                &mut stored_agent,
                now,
            )
            .await?;
            transaction
                .commit()
                .await
                .map_err(StorageError::from_sqlx)?;
            log_assignment_expired(&allocation, now);
            return Ok(None);
        }
        transaction
            .commit()
            .await
            .map_err(StorageError::from_sqlx)?;
        Ok(Some((job, allocation)))
    }

    pub(crate) async fn acknowledge_start(
        &self,
        job_id: JobId,
        agent_id: AgentId,
        allocation_id: AllocationId,
        now: Timestamp,
        occurred_at: Timestamp,
        timeout: Duration,
    ) -> Result<AssignmentStartOutcome, StorageError> {
        let mut transaction = self.pool.begin().await.map_err(StorageError::from_sqlx)?;
        let agent_query = format!("SELECT {AGENT_FIELDS} FROM agents WHERE id = ?");
        let agent_row = sqlx::query(&agent_query)
            .bind(agent_id.to_string())
            .fetch_optional(&mut *transaction)
            .await
            .map_err(StorageError::from_sqlx)?
            .ok_or_else(|| missing_entity("agent", agent_id))?;
        let mut stored_agent = decode_agent(&agent_row)?;

        let allocation_query =
            format!("SELECT {ALLOCATION_FIELDS_A} FROM allocations a WHERE a.id = ?");
        let allocation_row = sqlx::query(&allocation_query)
            .bind(allocation_id.to_string())
            .fetch_optional(&mut *transaction)
            .await
            .map_err(StorageError::from_sqlx)?
            .ok_or_else(|| missing_entity("allocation", allocation_id))?;
        let mut allocation = decode_allocation(&allocation_row)?;
        if allocation.job_id() != job_id {
            return Err(conflict(
                "allocation",
                allocation_id,
                "start acknowledgement referenced a different job",
            ));
        }
        if allocation.agent_id() != agent_id {
            return Err(conflict(
                "allocation",
                allocation_id,
                "start acknowledgement came from an agent that does not own the allocation",
            ));
        }
        let job_query = format!("SELECT {JOB_FIELDS} FROM jobs WHERE id = ?");
        let job_row = sqlx::query(&job_query)
            .bind(job_id.to_string())
            .fetch_optional(&mut *transaction)
            .await
            .map_err(StorageError::from_sqlx)?
            .ok_or_else(|| invariant("allocation references a missing job"))?;
        let mut job = decode_job(&job_row)?.into_job();
        if stored_agent.reservation != Some(allocation_id)
            || stored_agent.agent.availability() != AgentAvailability::Busy
        {
            return Err(conflict(
                "allocation",
                allocation_id,
                "allocation is no longer the agent's active reservation",
            ));
        }
        if allocation.status() == AllocationStatus::Running && job.status() == JobStatus::Running {
            transaction
                .commit()
                .await
                .map_err(StorageError::from_sqlx)?;
            return Ok(AssignmentStartOutcome::Duplicate);
        }
        if allocation.status() != AllocationStatus::Assigned || job.status() != JobStatus::Assigned
        {
            return Err(conflict(
                "allocation",
                allocation_id,
                "only the current assigned allocation can be started",
            ));
        }
        let queued: i64 = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM assignment_queue \
             WHERE agent_id = ? AND allocation_id = ?)",
        )
        .bind(agent_id.to_string())
        .bind(allocation_id.to_string())
        .fetch_one(&mut *transaction)
        .await
        .map_err(StorageError::from_sqlx)?;
        if queued == 0 {
            return Err(invariant(
                "assigned allocation is missing from the delivery queue",
            ));
        }
        if assignment_expired(now, allocation.assigned_at(), timeout) {
            expire_assignment_in_transaction(
                &mut transaction,
                &mut job,
                &mut allocation,
                &mut stored_agent,
                now,
            )
            .await?;
            transaction
                .commit()
                .await
                .map_err(StorageError::from_sqlx)?;
            log_assignment_expired(&allocation, now);
            return Ok(AssignmentStartOutcome::Expired);
        }

        let event = JobEvent::Started {
            job_id,
            allocation_id,
            agent_id,
            occurred_at,
        };
        let outcome = apply_event(&mut job, Some(&mut allocation), &event)
            .map_err(|error| StorageError::with_source(StorageErrorCode::Conflict, error))?;
        if outcome != ApplyOutcome::Applied {
            return Err(invariant(
                "start acknowledgement did not apply its transition",
            ));
        }
        persist_job(&mut transaction, &job).await?;
        persist_allocation(&mut transaction, &allocation).await?;
        let result =
            sqlx::query("DELETE FROM assignment_queue WHERE agent_id = ? AND allocation_id = ?")
                .bind(agent_id.to_string())
                .bind(allocation_id.to_string())
                .execute(&mut *transaction)
                .await
                .map_err(StorageError::from_sqlx)?;
        ensure_one_row(
            result.rows_affected(),
            "start acknowledgement did not remove its delivery entry",
        )?;
        transaction
            .commit()
            .await
            .map_err(StorageError::from_sqlx)?;
        Ok(AssignmentStartOutcome::Started)
    }

    pub(crate) async fn get_allocation(
        &self,
        id: AllocationId,
    ) -> Result<Allocation, StorageError> {
        let query = format!("SELECT {ALLOCATION_FIELDS_A} FROM allocations a WHERE a.id = ?");
        let row = sqlx::query(&query)
            .bind(id.to_string())
            .fetch_optional(&self.pool)
            .await
            .map_err(StorageError::from_sqlx)?
            .ok_or_else(|| missing_entity("allocation", id))?;
        decode_allocation(&row)
    }

    pub(crate) async fn get_allocation_for_job(
        &self,
        job_id: JobId,
    ) -> Result<Option<Allocation>, StorageError> {
        let mut transaction = self.pool.begin().await.map_err(StorageError::from_sqlx)?;
        let exists: i64 = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM jobs WHERE id = ?)")
            .bind(job_id.to_string())
            .fetch_one(&mut *transaction)
            .await
            .map_err(StorageError::from_sqlx)?;
        if exists == 0 {
            return Err(missing_job(job_id));
        }
        let query = format!(
            "SELECT {ALLOCATION_FIELDS_A} FROM allocations a \
             WHERE a.job_id = ? ORDER BY a.attempt DESC, a.id ASC LIMIT 1"
        );
        let row = sqlx::query(&query)
            .bind(job_id.to_string())
            .fetch_optional(&mut *transaction)
            .await
            .map_err(StorageError::from_sqlx)?;
        let allocation = row.as_ref().map(decode_allocation).transpose()?;
        transaction
            .commit()
            .await
            .map_err(StorageError::from_sqlx)?;
        Ok(allocation)
    }

    #[cfg(test)]
    fn pool(&self) -> &SqlitePool {
        &self.pool
    }
}

fn decode_optional_allocation(row: &SqliteRow) -> Result<Option<Allocation>, StorageError> {
    let id: Option<String> = row
        .try_get("allocation_id")
        .map_err(StorageError::from_sqlx)?;
    id.map(|_| decode_allocation(row)).transpose()
}

fn decode_allocation(row: &SqliteRow) -> Result<Allocation, StorageError> {
    let id = parse_field::<AllocationId>(
        row.try_get("allocation_id")
            .map_err(StorageError::from_sqlx)?,
    )?;
    let job_id = parse_field::<JobId>(
        row.try_get("allocation_job_id")
            .map_err(StorageError::from_sqlx)?,
    )?;
    let agent_id = parse_field::<AgentId>(
        row.try_get("allocation_agent_id")
            .map_err(StorageError::from_sqlx)?,
    )?;
    let status: String = row
        .try_get("allocation_status")
        .map_err(StorageError::from_sqlx)?;
    let status = decode_json::<AllocationStatus>(
        serde_json::to_string(&status)
            .map_err(|error| StorageError::with_source(StorageErrorCode::InvalidData, error))?,
    )?;
    let attempt: i64 = row
        .try_get("allocation_attempt")
        .map_err(StorageError::from_sqlx)?;
    let attempt = u32::try_from(attempt)
        .ok()
        .and_then(NonZeroU32::new)
        .ok_or_else(invalid_allocation_attempt)?;
    let assigned_at = decode_timestamp(
        row.try_get("allocation_assigned_at_ms")
            .map_err(StorageError::from_sqlx)?,
    )?;
    let started_at = decode_optional_timestamp(
        row.try_get("allocation_started_at_ms")
            .map_err(StorageError::from_sqlx)?,
    )?;
    let finished_at = decode_optional_timestamp(
        row.try_get("allocation_finished_at_ms")
            .map_err(StorageError::from_sqlx)?,
    )?;

    Ok(Allocation::from_persisted(
        id,
        job_id,
        agent_id,
        AllocationLifecycleState {
            status,
            attempt,
            assigned_at,
            started_at,
            finished_at,
        },
    ))
}

fn decode_agent(row: &SqliteRow) -> Result<StoredAgent, StorageError> {
    let id = parse_field::<AgentId>(row.try_get("id").map_err(StorageError::from_sqlx)?)?;
    let address: String = row.try_get("address").map_err(StorageError::from_sqlx)?;
    if address.trim().is_empty() {
        return Err(StorageError::with_source(
            StorageErrorCode::InvalidData,
            InvalidAgentRegistration,
        ));
    }
    let last_heartbeat_at = decode_timestamp(
        row.try_get("last_heartbeat_at_ms")
            .map_err(StorageError::from_sqlx)?,
    )?;
    let health: String = row.try_get("health").map_err(StorageError::from_sqlx)?;
    let health = decode_json::<AgentHealth>(
        serde_json::to_string(&health)
            .map_err(|error| StorageError::with_source(StorageErrorCode::InvalidData, error))?,
    )?;
    let availability: String = row
        .try_get("availability")
        .map_err(StorageError::from_sqlx)?;
    let availability = decode_json::<AgentAvailability>(
        serde_json::to_string(&availability)
            .map_err(|error| StorageError::with_source(StorageErrorCode::InvalidData, error))?,
    )?;
    let reservation: Option<String> = row
        .try_get("reservation_allocation_id")
        .map_err(StorageError::from_sqlx)?;
    let reservation = reservation.map(parse_field::<AllocationId>).transpose()?;
    if !matches!(
        (availability, reservation),
        (AgentAvailability::Idle, None) | (AgentAvailability::Busy, Some(_))
    ) {
        return Err(invalid_agent_reservation());
    }
    Ok(StoredAgent {
        agent: Agent::from_persisted(id, address, last_heartbeat_at, health, availability),
        reservation,
    })
}

async fn persist_job(
    transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    job: &Job,
) -> Result<(), StorageError> {
    let terminal_result = job
        .terminal_result()
        .map(|result| serde_json::to_string(&result))
        .transpose()
        .map_err(|error| StorageError::with_source(StorageErrorCode::InvalidData, error))?;
    let terminal_allocation = job.terminal_allocation();
    let allocation_id = terminal_allocation.map(|(allocation_id, _)| allocation_id.to_string());
    let agent_id = terminal_allocation.map(|(_, agent_id)| agent_id.to_string());
    let result = sqlx::query(
        "UPDATE jobs SET status = ?, submitted_at_ms = ?, updated_at_ms = ?, \
         started_at_ms = ?, finished_at_ms = ?, terminal_result_json = ?, \
         terminal_allocation_id = ?, terminal_agent_id = ? WHERE id = ?",
    )
    .bind(encode_enum(&job.status())?)
    .bind(encode_timestamp(job.submitted_at()))
    .bind(encode_timestamp(job.updated_at()))
    .bind(job.started_at().map(encode_timestamp))
    .bind(job.finished_at().map(encode_timestamp))
    .bind(terminal_result)
    .bind(allocation_id)
    .bind(agent_id)
    .bind(job.id().to_string())
    .execute(&mut **transaction)
    .await
    .map_err(StorageError::from_sqlx)?;
    ensure_one_row(
        result.rows_affected(),
        "job lifecycle update did not match its job",
    )
}

async fn persist_allocation(
    transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    allocation: &Allocation,
) -> Result<(), StorageError> {
    let result = sqlx::query(
        "UPDATE allocations SET status = ?, started_at_ms = ?, finished_at_ms = ? WHERE id = ?",
    )
    .bind(encode_enum(&allocation.status())?)
    .bind(allocation.started_at().map(encode_timestamp))
    .bind(allocation.finished_at().map(encode_timestamp))
    .bind(allocation.id().to_string())
    .execute(&mut **transaction)
    .await
    .map_err(StorageError::from_sqlx)?;
    ensure_one_row(
        result.rows_affected(),
        "allocation lifecycle update did not match its allocation",
    )
}

async fn persist_agent(
    transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    agent: &Agent,
    reservation: Option<AllocationId>,
) -> Result<(), StorageError> {
    let result = sqlx::query(
        "UPDATE agents SET last_heartbeat_at_ms = ?, health = ?, availability = ?, \
         reservation_allocation_id = ? WHERE id = ?",
    )
    .bind(encode_timestamp(agent.last_heartbeat_at()))
    .bind(encode_enum(&agent.health())?)
    .bind(encode_enum(&agent.availability())?)
    .bind(reservation.map(|id| id.to_string()))
    .bind(agent.id().to_string())
    .execute(&mut **transaction)
    .await
    .map_err(StorageError::from_sqlx)?;
    ensure_one_row(
        result.rows_affected(),
        "agent update did not match its agent",
    )
}

async fn expire_assignment_in_transaction(
    transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    job: &mut Job,
    allocation: &mut Allocation,
    stored_agent: &mut StoredAgent,
    occurred_at: Timestamp,
) -> Result<(), StorageError> {
    let event = JobEvent::Lost {
        job_id: job.id(),
        allocation_id: allocation.id(),
        agent_id: allocation.agent_id(),
        occurred_at,
        reason: LostReason::AssignmentExpired,
    };
    let outcome = apply_event(job, Some(allocation), &event)
        .map_err(|error| StorageError::with_source(StorageErrorCode::Conflict, error))?;
    if outcome != ApplyOutcome::Applied {
        return Err(invariant(
            "expired assignment did not apply its domain transition",
        ));
    }
    persist_job(transaction, job).await?;
    persist_allocation(transaction, allocation).await?;
    stored_agent.agent.set_availability(AgentAvailability::Idle);
    persist_agent(transaction, &stored_agent.agent, None).await?;
    let result =
        sqlx::query("DELETE FROM assignment_queue WHERE agent_id = ? AND allocation_id = ?")
            .bind(stored_agent.agent.id().to_string())
            .bind(allocation.id().to_string())
            .execute(&mut **transaction)
            .await
            .map_err(StorageError::from_sqlx)?;
    ensure_one_row(
        result.rows_affected(),
        "expired assignment did not remove its delivery entry",
    )?;
    sqlx::query("DELETE FROM stop_requests WHERE allocation_id = ?")
        .bind(allocation.id().to_string())
        .execute(&mut **transaction)
        .await
        .map_err(StorageError::from_sqlx)?;
    Ok(())
}

fn decode_job(row: &SqliteRow) -> Result<StoredJob, StorageError> {
    let id = parse_field::<JobId>(row.try_get("id").map_err(StorageError::from_sqlx)?)?;
    let spec_version: i64 = row
        .try_get("spec_version")
        .map_err(StorageError::from_sqlx)?;
    if spec_version != SPEC_VERSION {
        return Err(StorageError::with_source(
            StorageErrorCode::InvalidData,
            UnsupportedSpecVersion,
        ));
    }
    let spec: JobSpec = decode_json(row.try_get("spec_json").map_err(StorageError::from_sqlx)?)?;
    let status: String = row.try_get("status").map_err(StorageError::from_sqlx)?;
    let status = decode_status(&status)?;
    let submitted_at = decode_timestamp(
        row.try_get("submitted_at_ms")
            .map_err(StorageError::from_sqlx)?,
    )?;
    let updated_at = decode_timestamp(
        row.try_get("updated_at_ms")
            .map_err(StorageError::from_sqlx)?,
    )?;
    let started_at = decode_optional_timestamp(
        row.try_get("started_at_ms")
            .map_err(StorageError::from_sqlx)?,
    )?;
    let finished_at = decode_optional_timestamp(
        row.try_get("finished_at_ms")
            .map_err(StorageError::from_sqlx)?,
    )?;
    let terminal_result_json: Option<String> = row
        .try_get("terminal_result_json")
        .map_err(StorageError::from_sqlx)?;
    let terminal_result = terminal_result_json.map(decode_json).transpose()?;
    let terminal_allocation_id: Option<String> = row
        .try_get("terminal_allocation_id")
        .map_err(StorageError::from_sqlx)?;
    let terminal_agent_id: Option<String> = row
        .try_get("terminal_agent_id")
        .map_err(StorageError::from_sqlx)?;
    let terminal_allocation = match (terminal_allocation_id, terminal_agent_id) {
        (Some(allocation_id), Some(agent_id)) => Some((
            parse_field::<AllocationId>(allocation_id)?,
            parse_field::<AgentId>(agent_id)?,
        )),
        (None, None) => None,
        _ => {
            return Err(StorageError::with_source(
                StorageErrorCode::InvalidData,
                InvalidTerminalContext,
            ));
        }
    };

    Ok(StoredJob {
        id,
        spec,
        status,
        submitted_at,
        updated_at,
        started_at,
        finished_at,
        terminal_result,
        terminal_allocation,
    })
}

fn decode_status(value: &str) -> Result<JobStatus, StorageError> {
    let json = serde_json::to_string(value)
        .map_err(|error| StorageError::with_source(StorageErrorCode::InvalidData, error))?;
    decode_json(json)
}

fn encode_enum<T: Serialize>(value: &T) -> Result<String, StorageError> {
    let value = serde_json::to_value(value)
        .map_err(|error| StorageError::with_source(StorageErrorCode::InvalidData, error))?;
    value
        .as_str()
        .map(str::to_owned)
        .ok_or_else(invalid_enum_value)
}

fn decode_json<T: DeserializeOwned>(value: String) -> Result<T, StorageError> {
    serde_json::from_str(&value)
        .map_err(|error| StorageError::with_source(StorageErrorCode::InvalidData, error))
}

fn parse_field<T>(value: String) -> Result<T, StorageError>
where
    T: FromStr,
    T::Err: std::error::Error + Send + Sync + 'static,
{
    value
        .parse()
        .map_err(|error| StorageError::with_source(StorageErrorCode::InvalidData, error))
}

fn encode_timestamp(timestamp: Timestamp) -> String {
    format!("{:020}", timestamp.as_unix_millis())
}

fn decode_timestamp(value: String) -> Result<Timestamp, StorageError> {
    if value.len() != 20 || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(StorageError::with_source(
            StorageErrorCode::InvalidData,
            InvalidTimestamp,
        ));
    }

    let value = value
        .parse::<u64>()
        .map_err(|error| StorageError::with_source(StorageErrorCode::InvalidData, error))?;
    Ok(Timestamp::from_unix_millis(value))
}

fn decode_optional_timestamp(value: Option<String>) -> Result<Option<Timestamp>, StorageError> {
    value.map(decode_timestamp).transpose()
}

fn assignment_expired(now: Timestamp, assigned_at: Timestamp, timeout: Duration) -> bool {
    Duration::from_millis(
        now.as_unix_millis()
            .saturating_sub(assigned_at.as_unix_millis()),
    ) >= timeout
}

fn log_assignment_expired(allocation: &Allocation, expired_at: Timestamp) {
    tracing::warn!(
        event = "job_terminal",
        job_id = %allocation.job_id(),
        allocation_id = %allocation.id(),
        agent_id = %allocation.agent_id(),
        occurred_at_ms = expired_at.as_unix_millis(),
        result = "lost",
        reason = "assignment_expired"
    );
}

fn ensure_one_row(rows_affected: u64, message: &'static str) -> Result<(), StorageError> {
    if rows_affected == 1 {
        Ok(())
    } else {
        Err(invariant(message))
    }
}

#[derive(Debug)]
struct InvalidPendingJobStatus;

impl std::fmt::Display for InvalidPendingJobStatus {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("newly inserted job must be pending")
    }
}

impl std::error::Error for InvalidPendingJobStatus {}

#[derive(Debug)]
struct UnsupportedSpecVersion;

impl std::fmt::Display for UnsupportedSpecVersion {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("stored job spec version is unsupported")
    }
}

impl std::error::Error for UnsupportedSpecVersion {}

#[derive(Debug)]
struct InvalidTerminalContext;

impl std::fmt::Display for InvalidTerminalContext {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("terminal allocation context is incomplete")
    }
}

impl std::error::Error for InvalidTerminalContext {}

fn missing_job(id: JobId) -> StorageError {
    StorageError::with_source(StorageErrorCode::NotFound, MissingJob(id.to_string()))
}

fn missing_entity(resource: &'static str, id: impl ToString) -> StorageError {
    StorageError::with_source(
        StorageErrorCode::NotFound,
        StorageOperationFailure(format!("{resource} `{}` not found", id.to_string())),
    )
}

fn already_exists(resource: &'static str, id: impl ToString) -> StorageError {
    StorageError::with_source(
        StorageErrorCode::AlreadyExists,
        StorageOperationFailure(format!("{resource} `{}` already exists", id.to_string())),
    )
}

fn conflict(resource: &'static str, id: impl ToString, reason: impl Into<String>) -> StorageError {
    StorageError::with_source(
        StorageErrorCode::Conflict,
        StorageOperationFailure(format!(
            "{resource} `{}` conflict: {}",
            id.to_string(),
            reason.into()
        )),
    )
}

fn invariant(message: &'static str) -> StorageError {
    StorageError::with_source(
        StorageErrorCode::InvariantViolation,
        StorageOperationFailure(message.to_owned()),
    )
}

#[derive(Debug)]
struct StorageOperationFailure(String);

impl std::fmt::Display for StorageOperationFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for StorageOperationFailure {}

fn invalid_agent_reservation() -> StorageError {
    StorageError::with_source(StorageErrorCode::InvalidData, InvalidAgentReservation)
}

#[derive(Debug)]
struct InvalidAgentReservation;

impl std::fmt::Display for InvalidAgentReservation {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("agent availability and reservation do not agree")
    }
}

impl std::error::Error for InvalidAgentReservation {}

fn invalid_enum_value() -> StorageError {
    StorageError::with_source(StorageErrorCode::InvalidData, InvalidEnumValue)
}

#[derive(Debug)]
struct InvalidEnumValue;

impl std::fmt::Display for InvalidEnumValue {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("stored enum could not be encoded as a string")
    }
}

impl std::error::Error for InvalidEnumValue {}

#[derive(Debug)]
struct InvalidAgentRegistration;

impl std::fmt::Display for InvalidAgentRegistration {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("newly registered agent must have an address and be idle")
    }
}

impl std::error::Error for InvalidAgentRegistration {}

#[derive(Debug)]
struct MissingJob(String);

impl std::fmt::Display for MissingJob {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "job `{}` not found", self.0)
    }
}

impl std::error::Error for MissingJob {}

fn invalid_pending_queue() -> StorageError {
    StorageError::with_source(StorageErrorCode::InvariantViolation, InvalidPendingQueue)
}

#[derive(Debug)]
struct InvalidPendingQueue;

impl std::fmt::Display for InvalidPendingQueue {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("pending queue and pending jobs disagree")
    }
}

impl std::error::Error for InvalidPendingQueue {}

fn invalid_allocation_attempt() -> StorageError {
    StorageError::with_source(StorageErrorCode::InvalidData, InvalidAllocationAttempt)
}

#[derive(Debug)]
struct InvalidAllocationAttempt;

impl std::fmt::Display for InvalidAllocationAttempt {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("stored allocation attempt is outside the valid range")
    }
}

impl std::error::Error for InvalidAllocationAttempt {}

#[derive(Debug)]
struct InvalidTimestamp;

impl std::fmt::Display for InvalidTimestamp {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("stored timestamp is not a 20-digit unsigned decimal")
    }
}

impl std::error::Error for InvalidTimestamp {}

#[cfg(test)]
mod tests {
    use super::{SqliteStateStore, encode_timestamp};
    use crate::domain::{
        Agent, AgentAvailability, AgentId, Allocation, AllocationId, AllocationSnapshot,
        AllocationStatus, Job, JobId, JobSnapshot, JobSpec, JobStatus, TerminalResult, Timestamp,
    };
    use crate::state::storage_error::StorageErrorCode;
    use crate::state::store::{AssignmentStartOutcome, QueuedAssignment};
    use sqlx::Row;
    use std::{error::Error, num::NonZeroU32, path::PathBuf, str::FromStr, time::Duration};
    use uuid::Uuid;

    fn database_path() -> PathBuf {
        std::env::temp_dir().join(format!(
            "maestro-state-{}-{}.db",
            std::process::id(),
            Uuid::new_v4()
        ))
    }

    fn pending_job(submitted_at: u64) -> Job {
        Job::new(
            JobId::new(),
            JobSpec::new("echo", vec!["hello".into()], None, None)
                .expect("test job spec should be valid"),
            Timestamp::from_unix_millis(submitted_at),
        )
    }

    fn pending_job_with_id(id: &str, submitted_at: u64) -> Job {
        Job::new(
            JobId::from_str(id).expect("test job ID should be valid"),
            JobSpec::new("echo", vec!["hello".into()], None, None)
                .expect("test job spec should be valid"),
            Timestamp::from_unix_millis(submitted_at),
        )
    }

    fn test_agent(id: &str, registered_at: u64) -> Agent {
        Agent::new(
            AgentId::from_str(id).expect("test agent ID should be valid"),
            "worker.example:9000".into(),
            Timestamp::from_unix_millis(registered_at),
        )
    }

    async fn submit_and_assign(
        store: &SqliteStateStore,
        submitted_at: u64,
        assigned_at: u64,
    ) -> (Job, Agent, Allocation, QueuedAssignment) {
        let job = pending_job(submitted_at);
        let agent = test_agent("550e8400-e29b-41d4-a716-446655440011", submitted_at);
        store
            .insert_pending_job(&job)
            .await
            .expect("job should be queued");
        store
            .register_agent(&agent)
            .await
            .expect("agent should register");
        let allocation = Allocation::new(
            AllocationId::new(),
            job.id(),
            agent.id(),
            NonZeroU32::MIN,
            Timestamp::from_unix_millis(assigned_at),
        );
        let queued = store
            .assign_allocation(allocation.clone())
            .await
            .expect("job should be assigned");
        (job, agent, allocation, queued)
    }

    async fn add_assigned_allocation(
        store: &SqliteStateStore,
        job: &Job,
    ) -> (AllocationId, AgentId) {
        let allocation_id = AllocationId::new();
        let agent_id = AgentId::new();
        let timestamp = encode_timestamp(job.updated_at());
        let mut transaction = store
            .pool()
            .begin()
            .await
            .expect("test transaction should start");
        sqlx::query(
            "INSERT INTO agents \
             (id, address, last_heartbeat_at_ms, health, availability, reservation_allocation_id) \
             VALUES (?, '127.0.0.1:9000', ?, 'healthy', 'busy', ?)",
        )
        .bind(agent_id.to_string())
        .bind(&timestamp)
        .bind(allocation_id.to_string())
        .execute(&mut *transaction)
        .await
        .expect("test agent should insert");
        sqlx::query("UPDATE jobs SET status = 'assigned', updated_at_ms = ? WHERE id = ?")
            .bind(&timestamp)
            .bind(job.id().to_string())
            .execute(&mut *transaction)
            .await
            .expect("test job should become assigned");
        sqlx::query("DELETE FROM pending_queue WHERE job_id = ?")
            .bind(job.id().to_string())
            .execute(&mut *transaction)
            .await
            .expect("test queue entry should be removed");
        sqlx::query(
            "INSERT INTO allocations \
             (id, job_id, agent_id, status, attempt, assigned_at_ms) \
             VALUES (?, ?, ?, 'assigned', 1, ?)",
        )
        .bind(allocation_id.to_string())
        .bind(job.id().to_string())
        .bind(agent_id.to_string())
        .bind(timestamp)
        .execute(&mut *transaction)
        .await
        .expect("test allocation should insert");
        transaction
            .commit()
            .await
            .expect("test allocation transaction should commit");
        (allocation_id, agent_id)
    }

    #[tokio::test]
    async fn migration_runner_reopens_database_without_losing_rows() {
        let path = database_path();
        let first = SqliteStateStore::open(&path)
            .await
            .expect("first database open should apply migrations");
        let job = pending_job(17);
        first
            .insert_pending_job(&job)
            .await
            .expect("job should be inserted");
        first.close().await;

        let reopened = SqliteStateStore::open(&path)
            .await
            .expect("opening an already migrated database should succeed");
        let stored = reopened
            .get_job(job.id())
            .await
            .expect("inserted job should remain stored");
        assert_eq!(stored.id(), job.id());
        assert_eq!(stored.spec(), job.spec());
        assert_eq!(stored.status(), JobStatus::Pending);
        assert_eq!(stored.submitted_at(), job.submitted_at());

        let migration_count: i64 = sqlx::query("SELECT COUNT(*) AS count FROM _sqlx_migrations")
            .fetch_one(reopened.pool())
            .await
            .expect("migration metadata should be present")
            .try_get("count")
            .expect("migration count should be an integer");
        assert_eq!(migration_count, 1);
    }

    #[tokio::test]
    async fn connection_enforces_foreign_keys_busy_timeout_and_full_synchronous_mode() {
        let store = SqliteStateStore::open(&database_path())
            .await
            .expect("database should open");
        let foreign_keys: i64 = sqlx::query("PRAGMA foreign_keys")
            .fetch_one(store.pool())
            .await
            .expect("foreign keys pragma should be readable")
            .try_get(0)
            .expect("foreign keys pragma should be an integer");
        let busy_timeout: i64 = sqlx::query("PRAGMA busy_timeout")
            .fetch_one(store.pool())
            .await
            .expect("busy timeout pragma should be readable")
            .try_get(0)
            .expect("busy timeout pragma should be an integer");
        let synchronous: i64 = sqlx::query("PRAGMA synchronous")
            .fetch_one(store.pool())
            .await
            .expect("synchronous pragma should be readable")
            .try_get(0)
            .expect("synchronous pragma should be an integer");

        assert_eq!(foreign_keys, 1);
        assert_eq!(busy_timeout, 5_000);
        assert_eq!(synchronous, 2);
    }

    #[tokio::test]
    async fn open_rejects_missing_parent_directory_with_safe_error() {
        let parent = std::env::temp_dir().join(format!("maestro-missing-{}", Uuid::new_v4()));
        let error = match SqliteStateStore::open(&parent.join("state.db")).await {
            Ok(_) => panic!("missing parent directory should fail to open"),
            Err(error) => error,
        };

        assert_eq!(error.code(), StorageErrorCode::Connection);
        assert!(!error.to_string().contains(&parent.display().to_string()));
        assert!(!format!("{error:?}").contains(&parent.display().to_string()));
    }

    #[tokio::test]
    async fn get_and_list_return_domain_jobs_in_submission_order() {
        let store = SqliteStateStore::open(&database_path())
            .await
            .expect("database should open");
        let later = pending_job(20);
        let earlier = pending_job(10);
        store
            .insert_pending_job(&later)
            .await
            .expect("later job should insert");
        store
            .insert_pending_job(&earlier)
            .await
            .expect("earlier job should insert");

        let found = store.get_job(later.id()).await.expect("job should exist");
        assert_eq!(found.id(), later.id());
        assert_eq!(found.status(), JobStatus::Pending);
        assert_eq!(found.updated_at(), later.updated_at());

        let listed = store.list_jobs().await.expect("listing should succeed");
        assert_eq!(
            listed.iter().map(Job::id).collect::<Vec<_>>(),
            vec![earlier.id(), later.id()]
        );
    }

    #[tokio::test]
    async fn timestamps_round_trip_the_full_unsigned_range() {
        let store = SqliteStateStore::open(&database_path())
            .await
            .expect("database should open");
        let job = pending_job(u64::MAX);
        store
            .insert_pending_job(&job)
            .await
            .expect("maximum timestamp should insert");

        let stored = store.get_job(job.id()).await.expect("job should exist");
        assert_eq!(stored.submitted_at().as_unix_millis(), u64::MAX);
        assert_eq!(stored.updated_at().as_unix_millis(), u64::MAX);
    }

    #[tokio::test]
    async fn unknown_job_lookups_return_a_typed_not_found_error() {
        let store = SqliteStateStore::open(&database_path())
            .await
            .expect("database should open");
        let missing = JobId::new();

        assert_eq!(
            store
                .get_job(missing)
                .await
                .expect_err("unknown job should not resolve")
                .code(),
            StorageErrorCode::NotFound
        );
        assert_eq!(
            store
                .get_job_with_allocation(missing)
                .await
                .expect_err("unknown job details should not resolve")
                .code(),
            StorageErrorCode::NotFound
        );
    }

    #[tokio::test]
    async fn details_and_projections_preserve_submission_order_for_equal_timestamps() {
        let store = SqliteStateStore::open(&database_path())
            .await
            .expect("database should open");
        let first_id = "550e8400-e29b-41d4-a716-446655440001";
        let second_id = "550e8400-e29b-41d4-a716-446655440002";
        let first = pending_job_with_id(first_id, 70);
        let second = pending_job_with_id(second_id, 70);
        store
            .insert_pending_job(&second)
            .await
            .expect("second job should insert first");
        store
            .insert_pending_job(&first)
            .await
            .expect("first job should insert second");
        let (allocation_id, agent_id) = add_assigned_allocation(&store, &first).await;

        let (detail_job, detail_allocation) = store
            .get_job_with_allocation(first.id())
            .await
            .expect("job details should resolve");
        assert_eq!(detail_job.id(), first.id());
        let allocation = detail_allocation.expect("assigned job should include its allocation");
        assert_eq!(allocation.id(), allocation_id);
        assert_eq!(allocation.job_id(), first.id());
        assert_eq!(allocation.agent_id(), agent_id);
        assert_eq!(allocation.status(), AllocationStatus::Assigned);
        assert_eq!(allocation.attempt(), NonZeroU32::new(1).unwrap());
        assert_eq!(AllocationSnapshot::from(&allocation).id, allocation_id);

        let projected = store
            .list_jobs_with_allocations()
            .await
            .expect("job projections should list");
        assert_eq!(
            projected
                .iter()
                .map(|(job, _)| job.id())
                .collect::<Vec<_>>(),
            vec![first.id(), second.id()]
        );
        assert_eq!(
            projected[0].1.as_ref().map(|item| item.id()),
            Some(allocation_id)
        );
        assert_eq!(projected[1].1, None);
    }

    #[tokio::test]
    async fn terminal_job_details_reconstruct_snapshot_fields() {
        let store = SqliteStateStore::open(&database_path())
            .await
            .expect("database should open");
        let job = pending_job(80);
        store
            .insert_pending_job(&job)
            .await
            .expect("job should insert");
        let finished_at = Timestamp::from_unix_millis(85);
        let mut transaction = store
            .pool()
            .begin()
            .await
            .expect("test transaction should start");
        sqlx::query(
            "UPDATE jobs SET status = 'stopped', updated_at_ms = ?, \
             finished_at_ms = ?, terminal_result_json = '\"stopped\"' WHERE id = ?",
        )
        .bind(encode_timestamp(finished_at))
        .bind(encode_timestamp(finished_at))
        .bind(job.id().to_string())
        .execute(&mut *transaction)
        .await
        .expect("terminal job should update");
        sqlx::query("DELETE FROM pending_queue WHERE job_id = ?")
            .bind(job.id().to_string())
            .execute(&mut *transaction)
            .await
            .expect("terminal job should leave pending queue");
        transaction
            .commit()
            .await
            .expect("terminal state should commit");

        let (found, allocation) = store
            .get_job_with_allocation(job.id())
            .await
            .expect("terminal details should resolve");
        assert_eq!(found.status(), JobStatus::Stopped);
        assert_eq!(found.updated_at(), finished_at);
        assert_eq!(found.finished_at(), Some(finished_at));
        assert_eq!(found.terminal_result(), Some(TerminalResult::Stopped));
        assert_eq!(allocation, None);
        assert_eq!(JobSnapshot::from(&found).status, JobStatus::Stopped);
    }

    #[tokio::test]
    async fn pending_snapshot_uses_queue_sequence_not_submission_time() {
        let store = SqliteStateStore::open(&database_path())
            .await
            .expect("database should open");
        let first = pending_job(90);
        let second = pending_job(10);
        store
            .insert_pending_job(&first)
            .await
            .expect("first job should enter queue");
        store
            .insert_pending_job(&second)
            .await
            .expect("second job should enter queue");

        let pending = store
            .list_pending_jobs()
            .await
            .expect("pending snapshot should load");
        assert_eq!(
            pending.iter().map(Job::id).collect::<Vec<_>>(),
            vec![first.id(), second.id()]
        );
    }

    #[tokio::test]
    async fn pending_snapshot_rejects_a_missing_queue_entry() {
        let store = SqliteStateStore::open(&database_path())
            .await
            .expect("database should open");
        let job = pending_job(100);
        store
            .insert_pending_job(&job)
            .await
            .expect("job should insert");
        sqlx::query("DELETE FROM pending_queue WHERE job_id = ?")
            .bind(job.id().to_string())
            .execute(store.pool())
            .await
            .expect("test should remove queue entry");

        assert_eq!(
            store
                .list_pending_jobs()
                .await
                .expect_err("pending status without queue entry is inconsistent")
                .code(),
            StorageErrorCode::InvariantViolation
        );
    }

    #[tokio::test]
    async fn pending_snapshot_rejects_a_nonpending_queue_entry() {
        let store = SqliteStateStore::open(&database_path())
            .await
            .expect("database should open");
        let job = pending_job(110);
        store
            .insert_pending_job(&job)
            .await
            .expect("job should insert");
        sqlx::query(
            "UPDATE jobs SET status = 'stopped', updated_at_ms = ?, \
             finished_at_ms = ?, terminal_result_json = '\"stopped\"' WHERE id = ?",
        )
        .bind(encode_timestamp(Timestamp::from_unix_millis(115)))
        .bind(encode_timestamp(Timestamp::from_unix_millis(115)))
        .bind(job.id().to_string())
        .execute(store.pool())
        .await
        .expect("test should make the job terminal");

        assert_eq!(
            store
                .list_pending_jobs()
                .await
                .expect_err("terminal job cannot remain in the pending queue")
                .code(),
            StorageErrorCode::InvariantViolation
        );
    }

    #[tokio::test]
    async fn database_rejects_duplicate_job_id_with_typed_constraint_error() {
        let store = SqliteStateStore::open(&database_path())
            .await
            .expect("database should open");
        let job = pending_job(30);
        store
            .insert_pending_job(&job)
            .await
            .expect("first insert should succeed");

        let error = store
            .insert_pending_job(&job)
            .await
            .expect_err("duplicate primary key should fail");
        assert_eq!(
            error.code(),
            super::super::storage_error::StorageErrorCode::UniqueConstraint
        );
        assert_eq!(
            error.to_string(),
            "SQLite storage operation failed (unique_constraint)"
        );
        assert!(error.source().is_some());
    }

    #[tokio::test]
    async fn dropping_uncommitted_transaction_rolls_back_insert() {
        let store = SqliteStateStore::open(&database_path())
            .await
            .expect("database should open");
        let job = pending_job(40);
        let spec_json = serde_json::to_string(job.spec()).expect("spec should serialize");
        let mut transaction = store
            .pool()
            .begin()
            .await
            .expect("transaction should start");
        sqlx::query(
            "INSERT INTO jobs \
             (id, spec_version, spec_json, status, submitted_at_ms, updated_at_ms) \
             VALUES (?, ?, ?, 'pending', ?, ?)",
        )
        .bind(job.id().to_string())
        .bind(1_i64)
        .bind(spec_json)
        .bind(encode_timestamp(job.submitted_at()))
        .bind(encode_timestamp(job.updated_at()))
        .execute(&mut *transaction)
        .await
        .expect("uncommitted row should insert");
        drop(transaction);

        assert!(store.get_job(job.id()).await.is_err());
    }

    #[tokio::test]
    async fn queue_insert_failure_rolls_back_job_insert() {
        let store = SqliteStateStore::open(&database_path())
            .await
            .expect("database should open");
        sqlx::query(
            "CREATE TRIGGER reject_pending_queue_insert \
             BEFORE INSERT ON pending_queue \
             BEGIN SELECT RAISE(ABORT, 'test failure'); END",
        )
        .execute(store.pool())
        .await
        .expect("test trigger should be created");
        let job = pending_job(45);

        let error = store
            .insert_pending_job(&job)
            .await
            .expect_err("queue failure should reject the store operation");
        assert!(error.source().is_some());
        assert_eq!(
            store
                .get_job(job.id())
                .await
                .expect_err("rolled back job should not exist")
                .code(),
            StorageErrorCode::NotFound
        );
    }

    #[tokio::test]
    async fn pending_queue_sequence_is_monotonic_and_ordered() {
        let store = SqliteStateStore::open(&database_path())
            .await
            .expect("database should open");
        let first = pending_job(50);
        let second = pending_job(50);
        store
            .insert_pending_job(&first)
            .await
            .expect("first job should insert");
        store
            .insert_pending_job(&second)
            .await
            .expect("second job should insert");
        let rows = sqlx::query("SELECT job_id FROM pending_queue ORDER BY queue_seq")
            .fetch_all(store.pool())
            .await
            .expect("queue should read in sequence order");
        let ids = rows
            .iter()
            .map(|row| {
                let value: String = row.try_get("job_id").expect("job ID should be text");
                JobId::from_str(&value).expect("job ID should be valid")
            })
            .collect::<Vec<_>>();
        assert_eq!(ids, vec![first.id(), second.id()]);
    }

    #[tokio::test]
    async fn agent_registration_reads_and_heartbeats_preserve_order_and_monotonicity() {
        let store = SqliteStateStore::open(&database_path())
            .await
            .expect("database should open");
        let first = test_agent("550e8400-e29b-41d4-a716-446655440001", 100);
        let second = test_agent("550e8400-e29b-41d4-a716-446655440002", 90);
        store
            .register_agent(&second)
            .await
            .expect("second agent should register");
        store
            .register_agent(&first)
            .await
            .expect("first agent should register");

        assert_eq!(store.get_agent(first.id()).await.unwrap(), first);
        assert_eq!(
            store
                .list_agents()
                .await
                .unwrap()
                .iter()
                .map(Agent::id)
                .collect::<Vec<_>>(),
            vec![first.id(), second.id()]
        );
        store
            .update_heartbeat(first.id(), Timestamp::from_unix_millis(120))
            .await
            .expect("new heartbeat should be accepted");
        store
            .update_heartbeat(first.id(), Timestamp::from_unix_millis(120))
            .await
            .expect("equal heartbeat should be idempotently accepted");
        assert_eq!(
            store
                .get_agent(first.id())
                .await
                .unwrap()
                .last_heartbeat_at(),
            Timestamp::from_unix_millis(120)
        );
        assert_eq!(
            store
                .update_heartbeat(first.id(), Timestamp::from_unix_millis(119))
                .await
                .expect_err("older heartbeat must not rewind state")
                .code(),
            StorageErrorCode::Conflict
        );
        assert_eq!(
            store
                .register_agent(&first)
                .await
                .expect_err("duplicate agent ID must be rejected")
                .code(),
            StorageErrorCode::AlreadyExists
        );
        assert_eq!(
            store
                .get_agent(AgentId::new())
                .await
                .expect_err("unknown agent should not resolve")
                .code(),
            StorageErrorCode::NotFound
        );
    }

    #[tokio::test]
    async fn assignment_atomically_persists_job_allocation_reservation_and_delivery() {
        let store = SqliteStateStore::open(&database_path())
            .await
            .expect("database should open");
        let (job, agent, allocation, queued) = submit_and_assign(&store, 200, 210).await;

        assert_eq!(queued.job_id(), job.id());
        assert_eq!(queued.agent_id(), agent.id());
        assert_eq!(queued.allocation_id(), allocation.id());
        assert_eq!(
            store.get_job(job.id()).await.unwrap().status(),
            JobStatus::Assigned
        );
        assert!(store.list_pending_jobs().await.unwrap().is_empty());
        assert_eq!(
            store.get_agent(agent.id()).await.unwrap().availability(),
            AgentAvailability::Busy
        );
        assert_eq!(
            store.get_allocation(allocation.id()).await.unwrap(),
            allocation
        );
        assert_eq!(
            store.get_allocation_for_job(job.id()).await.unwrap(),
            Some(allocation.clone())
        );
        assert_eq!(
            store.list_queued_assignments(agent.id()).await.unwrap(),
            vec![queued]
        );

        let first_poll = store
            .poll_assignment(
                agent.id(),
                Timestamp::from_unix_millis(220),
                Duration::from_secs(5),
            )
            .await
            .unwrap()
            .expect("assignment should be delivered");
        let repeated_poll = store
            .poll_assignment(
                agent.id(),
                Timestamp::from_unix_millis(230),
                Duration::from_secs(5),
            )
            .await
            .unwrap()
            .expect("unacknowledged assignment should be delivered again");
        assert_eq!(first_poll, repeated_poll);
        assert_eq!(first_poll.0.status(), JobStatus::Assigned);
        assert_eq!(first_poll.1.id(), allocation.id());
    }

    #[tokio::test]
    async fn start_acknowledgement_updates_lifecycle_and_removes_sticky_delivery() {
        let store = SqliteStateStore::open(&database_path())
            .await
            .expect("database should open");
        let (job, agent, allocation, _) = submit_and_assign(&store, 300, 310).await;
        let started_at = Timestamp::from_unix_millis(320);

        assert_eq!(
            store
                .acknowledge_start(
                    job.id(),
                    agent.id(),
                    allocation.id(),
                    started_at,
                    started_at,
                    Duration::from_secs(5),
                )
                .await
                .unwrap(),
            AssignmentStartOutcome::Started
        );
        assert_eq!(
            store.get_job(job.id()).await.unwrap().status(),
            JobStatus::Running
        );
        assert_eq!(
            store
                .get_allocation(allocation.id())
                .await
                .unwrap()
                .status(),
            AllocationStatus::Running
        );
        assert_eq!(
            store.get_agent(agent.id()).await.unwrap().availability(),
            AgentAvailability::Busy
        );
        assert!(
            store
                .list_queued_assignments(agent.id())
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            store
                .acknowledge_start(
                    job.id(),
                    agent.id(),
                    allocation.id(),
                    started_at,
                    started_at,
                    Duration::from_secs(5),
                )
                .await
                .unwrap(),
            AssignmentStartOutcome::Duplicate
        );
        assert!(
            store
                .poll_assignment(agent.id(), started_at, Duration::from_secs(5))
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn start_acknowledgement_rejects_mismatched_job_and_agent_ownership() {
        let store = SqliteStateStore::open(&database_path())
            .await
            .expect("database should open");
        let (job, agent, allocation, queued) = submit_and_assign(&store, 350, 360).await;
        let other_agent = test_agent("550e8400-e29b-41d4-a716-446655440012", 350);
        store.register_agent(&other_agent).await.unwrap();
        let occurred_at = Timestamp::from_unix_millis(370);

        assert_eq!(
            store
                .acknowledge_start(
                    JobId::new(),
                    agent.id(),
                    allocation.id(),
                    occurred_at,
                    occurred_at,
                    Duration::from_secs(5),
                )
                .await
                .expect_err("allocation cannot acknowledge a different job")
                .code(),
            StorageErrorCode::Conflict
        );
        assert_eq!(
            store
                .acknowledge_start(
                    job.id(),
                    other_agent.id(),
                    allocation.id(),
                    occurred_at,
                    occurred_at,
                    Duration::from_secs(5),
                )
                .await
                .expect_err("another registered agent cannot acknowledge this allocation")
                .code(),
            StorageErrorCode::Conflict
        );
        assert_eq!(
            store.get_job(job.id()).await.unwrap().status(),
            JobStatus::Assigned
        );
        assert_eq!(
            store
                .get_allocation(allocation.id())
                .await
                .unwrap()
                .status(),
            AllocationStatus::Assigned
        );
        assert_eq!(
            store.list_queued_assignments(agent.id()).await.unwrap(),
            vec![queued]
        );
        assert_eq!(
            store.get_agent(agent.id()).await.unwrap().availability(),
            AgentAvailability::Busy
        );
        assert_eq!(
            store
                .get_agent(other_agent.id())
                .await
                .unwrap()
                .availability(),
            AgentAvailability::Idle
        );
    }

    #[tokio::test]
    async fn expired_assignment_is_lost_and_releases_its_reservation_atomically() {
        let store = SqliteStateStore::open(&database_path())
            .await
            .expect("database should open");
        let (job, agent, allocation, _) = submit_and_assign(&store, 400, 410).await;
        let expired_at = Timestamp::from_unix_millis(5_410);

        assert!(
            store
                .poll_assignment(agent.id(), expired_at, Duration::from_secs(5))
                .await
                .unwrap()
                .is_none()
        );
        let terminal_job = store.get_job(job.id()).await.unwrap();
        assert_eq!(terminal_job.status(), JobStatus::Lost);
        assert_eq!(terminal_job.finished_at(), Some(expired_at));
        assert_eq!(
            store
                .get_allocation(allocation.id())
                .await
                .unwrap()
                .status(),
            AllocationStatus::Lost
        );
        assert_eq!(
            store.get_agent(agent.id()).await.unwrap().availability(),
            AgentAvailability::Idle
        );
        assert!(
            store
                .list_queued_assignments(agent.id())
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn assignment_queue_failure_rolls_back_allocation_job_and_reservation() {
        let store = SqliteStateStore::open(&database_path())
            .await
            .expect("database should open");
        let job = pending_job(500);
        let agent = test_agent("550e8400-e29b-41d4-a716-446655440011", 500);
        store.insert_pending_job(&job).await.unwrap();
        store.register_agent(&agent).await.unwrap();
        sqlx::query(
            "CREATE TRIGGER reject_assignment_delivery \
             BEFORE INSERT ON assignment_queue \
             BEGIN SELECT RAISE(ABORT, 'test failure'); END",
        )
        .execute(store.pool())
        .await
        .expect("test trigger should be created");
        let allocation = Allocation::new(
            AllocationId::new(),
            job.id(),
            agent.id(),
            NonZeroU32::MIN,
            Timestamp::from_unix_millis(510),
        );

        assert_eq!(
            store
                .assign_allocation(allocation.clone())
                .await
                .expect_err("delivery insert failure should abort assignment")
                .code(),
            StorageErrorCode::Query
        );
        assert_eq!(
            store.get_job(job.id()).await.unwrap().status(),
            JobStatus::Pending
        );
        assert_eq!(store.list_pending_jobs().await.unwrap(), vec![job]);
        assert_eq!(
            store.get_agent(agent.id()).await.unwrap().availability(),
            AgentAvailability::Idle
        );
        assert_eq!(
            store
                .get_allocation(allocation.id())
                .await
                .expect_err("rolled back allocation should not exist")
                .code(),
            StorageErrorCode::NotFound
        );
        assert!(
            store
                .list_queued_assignments(agent.id())
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn concurrent_assignments_cannot_reserve_one_agent_twice() {
        let store = SqliteStateStore::open(&database_path())
            .await
            .expect("database should open");
        let first = pending_job(600);
        let second = pending_job(600);
        let agent = test_agent("550e8400-e29b-41d4-a716-446655440011", 600);
        store.insert_pending_job(&first).await.unwrap();
        store.insert_pending_job(&second).await.unwrap();
        store.register_agent(&agent).await.unwrap();
        let first_allocation = Allocation::new(
            AllocationId::new(),
            first.id(),
            agent.id(),
            NonZeroU32::MIN,
            Timestamp::from_unix_millis(610),
        );
        let second_allocation = Allocation::new(
            AllocationId::new(),
            second.id(),
            agent.id(),
            NonZeroU32::MIN,
            Timestamp::from_unix_millis(610),
        );

        let (first_result, second_result) = tokio::join!(
            store.assign_allocation(first_allocation),
            store.assign_allocation(second_allocation)
        );
        assert_eq!(
            usize::from(first_result.is_ok()) + usize::from(second_result.is_ok()),
            1
        );
        let failure = if let Err(error) = first_result {
            error
        } else {
            second_result.expect_err("only one assignment may reserve the agent")
        };
        assert_eq!(failure.code(), StorageErrorCode::Conflict);
        assert_eq!(
            store.get_agent(agent.id()).await.unwrap().availability(),
            AgentAvailability::Busy
        );
        assert_eq!(
            store
                .list_queued_assignments(agent.id())
                .await
                .unwrap()
                .len(),
            1
        );
        assert_eq!(store.list_pending_jobs().await.unwrap().len(), 1);
    }
}
