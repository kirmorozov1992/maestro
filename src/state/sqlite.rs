use super::storage_error::{StorageError, StorageErrorCode};
use crate::domain::{
    AgentId, Allocation, AllocationId, AllocationLifecycleState, AllocationStatus, Job, JobId,
    JobLifecycleState, JobSpec, JobStatus, TerminalResult, Timestamp,
};
use serde::de::DeserializeOwned;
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
        AgentId, AllocationId, AllocationSnapshot, AllocationStatus, Job, JobId, JobSnapshot,
        JobSpec, JobStatus, TerminalResult, Timestamp,
    };
    use crate::state::storage_error::StorageErrorCode;
    use sqlx::Row;
    use std::{error::Error, num::NonZeroU32, path::PathBuf, str::FromStr};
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
}
