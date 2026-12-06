use super::storage_error::{StorageError, StorageErrorCode};
use crate::domain::{
    AgentId, AllocationId, Job, JobId, JobSpec, JobStatus, TerminalResult, Timestamp,
};
use serde::de::DeserializeOwned;
use sqlx::{
    Row, SqlitePool,
    migrate::Migrator,
    sqlite::{SqliteConnectOptions, SqlitePoolOptions, SqliteRow, SqliteSynchronous},
};
use std::{path::Path, str::FromStr, time::Duration};

const SPEC_VERSION: i64 = 1;
const SQLITE_BUSY_TIMEOUT: Duration = Duration::from_secs(5);
static MIGRATOR: Migrator = sqlx::migrate!("./migrations");

/// Async SQLite storage foundation. Application and scheduler wiring is kept
/// for the later M10 steps so their state transitions can move atomically.
pub(crate) struct SqliteStateStore {
    pool: SqlitePool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct StoredJob {
    pub(crate) id: JobId,
    pub(crate) spec_version: i64,
    pub(crate) spec: JobSpec,
    pub(crate) status: JobStatus,
    pub(crate) submitted_at: Timestamp,
    pub(crate) updated_at: Timestamp,
    pub(crate) started_at: Option<Timestamp>,
    pub(crate) finished_at: Option<Timestamp>,
    pub(crate) terminal_result: Option<TerminalResult>,
    pub(crate) terminal_allocation: Option<(AllocationId, AgentId)>,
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

    pub(crate) async fn get_job(&self, id: JobId) -> Result<Option<StoredJob>, StorageError> {
        let row = sqlx::query(
            "SELECT id, spec_version, spec_json, status, submitted_at_ms, updated_at_ms, \
             started_at_ms, finished_at_ms, terminal_result_json, \
             terminal_allocation_id, terminal_agent_id \
             FROM jobs WHERE id = ?",
        )
        .bind(id.to_string())
        .fetch_optional(&self.pool)
        .await
        .map_err(StorageError::from_sqlx)?;

        row.map(decode_job).transpose()
    }

    pub(crate) async fn list_jobs(&self) -> Result<Vec<StoredJob>, StorageError> {
        let rows = sqlx::query(
            "SELECT id, spec_version, spec_json, status, submitted_at_ms, updated_at_ms, \
             started_at_ms, finished_at_ms, terminal_result_json, \
             terminal_allocation_id, terminal_agent_id \
             FROM jobs ORDER BY submitted_at_ms ASC, id ASC",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(StorageError::from_sqlx)?;

        rows.into_iter().map(decode_job).collect()
    }

    #[cfg(test)]
    fn pool(&self) -> &SqlitePool {
        &self.pool
    }
}

fn decode_job(row: SqliteRow) -> Result<StoredJob, StorageError> {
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
        spec_version,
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
    use crate::domain::{Job, JobId, JobSpec, Timestamp};
    use crate::state::storage_error::StorageErrorCode;
    use sqlx::Row;
    use std::{error::Error, path::PathBuf, str::FromStr};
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
            .expect("job lookup should succeed")
            .expect("inserted job should remain stored");
        assert_eq!(stored.id, job.id());
        assert_eq!(stored.spec_version, 1);
        assert_eq!(stored.spec, *job.spec());
        assert_eq!(stored.submitted_at, job.submitted_at());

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
    async fn insert_get_and_list_preserve_values_and_order() {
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

        let found = store
            .get_job(later.id())
            .await
            .expect("lookup should succeed")
            .expect("job should exist");
        assert_eq!(found.id, later.id());
        assert_eq!(found.status, crate::domain::JobStatus::Pending);
        assert_eq!(found.updated_at, later.updated_at());

        let listed = store.list_jobs().await.expect("listing should succeed");
        assert_eq!(
            listed.iter().map(|job| job.id).collect::<Vec<_>>(),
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

        let stored = store
            .get_job(job.id())
            .await
            .expect("lookup should succeed")
            .expect("job should exist");
        assert_eq!(stored.submitted_at.as_unix_millis(), u64::MAX);
        assert_eq!(stored.updated_at.as_unix_millis(), u64::MAX);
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

        assert!(
            store
                .get_job(job.id())
                .await
                .expect("lookup should succeed")
                .is_none()
        );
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
        assert!(
            store
                .get_job(job.id())
                .await
                .expect("lookup should succeed")
                .is_none()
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
