use crate::{
    application::{AgentsService, JobDetails, JobsService, StopOutcome},
    config::ServerConfig,
    domain::{AgentId, AllocationId, ApplyOutcome, JobEvent, ProcessResult, StopReason, Timestamp},
    error::{AppError, ErrorKind},
    scheduler::{Scheduler, SchedulerError, TickOutcome},
    scheduler_loop::{SchedulerLoop, SchedulerLoopError},
    state::{AssignmentStartOutcome, StateStore},
    transport::v1::{
        AgentResponse, AllocationEventRequest, AssignmentResponse, CreateJobRequest, ErrorResponse,
        EventReportResponse, HealthResponse, JobListResponse, JobResponse, RegisterAgentRequest,
        StopCommandResponse, StopJobResponse,
    },
};
use axum::{
    Json, Router,
    extract::{
        DefaultBodyLimit, Path, State,
        rejection::{JsonRejection, PathRejection},
    },
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use std::{
    error::Error,
    fmt,
    future::Future,
    io,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::net::TcpListener;

pub(crate) enum ServerError {
    Storage(crate::state::storage_error::StorageError),
    StartupClock(&'static str),
    Runtime(io::Error),
    Bind(io::Error),
    ShutdownSignal(io::Error),
    Serve(io::Error),
    SchedulerLoop(SchedulerLoopError),
    Logging(Box<dyn Error + Send + Sync>),
}

impl fmt::Debug for ServerError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, formatter)
    }
}

impl fmt::Display for ServerError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::StartupClock(reason) => formatter.write_str(reason),
            Self::Storage(e) => e.fmt(formatter),
            Self::Runtime(_) => formatter.write_str("server runtime could not be created"),
            Self::Bind(_) => formatter.write_str("server could not bind to the configured address"),
            Self::Serve(_) => formatter.write_str("HTTP server stopped with an I/O error"),
            Self::ShutdownSignal(_) => {
                formatter.write_str("server shutdown signal listener could not be installed")
            }
            Self::SchedulerLoop(error) => {
                write!(formatter, "scheduler could not start or stop ({error})")
            }
            Self::Logging(_) => formatter.write_str("server logging could not be initialized"),
        }
    }
}

impl Error for ServerError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::StartupClock(_) => None,
            Self::Storage(e) => Some(e),
            Self::Runtime(source)
            | Self::Bind(source)
            | Self::Serve(source)
            | Self::ShutdownSignal(source) => Some(source),
            Self::SchedulerLoop(source) => Some(source),
            Self::Logging(source) => Some(source.as_ref()),
        }
    }
}

struct ServerState {
    jobs: JobsService,
    agents: AgentsService,
    assignment_timeout: Duration,
}

const MAX_JSON_REQUEST_BODY_BYTES: usize = 1_048_576;

pub(crate) fn run(config: ServerConfig) -> Result<(), ServerError> {
    initialize_logging()?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(ServerError::Runtime)?;
    runtime.block_on(async move {
        let shutdown = shutdown_signal().map_err(ServerError::ShutdownSignal)?;
        let store = StateStore::open(&config.state_db)
            .await
            .map_err(ServerError::Storage)?;
        let result = async {
            let startup = current_timestamp().map_err(ServerError::StartupClock)?;
            store
                .begin_recovery(startup, config.liveness_timeout)
                .await
                .map_err(ServerError::Storage)?;
            let listener = TcpListener::bind(config.bind_addr)
                .await
                .map_err(ServerError::Bind)?;
            run_with_listener(config, listener, shutdown, store.clone()).await
        }
        .await;
        store.close().await;
        result
    })
}

fn initialize_logging() -> Result<(), ServerError> {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(io::stderr)
        .try_init()
        .map_err(ServerError::Logging)
}

async fn run_with_listener<Shutdown>(
    config: ServerConfig,
    listener: TcpListener,
    shutdown: Shutdown,
    store: StateStore,
) -> Result<(), ServerError>
where
    Shutdown: Future<Output = ()> + Send + 'static,
{
    let bind_addr = listener.local_addr().map_err(ServerError::Bind)?;

    let state = server_state(store.clone(), config.assignment_timeout);
    let mut scheduler_loop =
        SchedulerLoop::new(config.scheduler_interval).map_err(ServerError::SchedulerLoop)?;
    scheduler_loop
        .start(
            scheduler_tick_with_clock(
                Scheduler::new(store),
                state.agents.clone(),
                &config,
                current_timestamp,
            ),
            |error| tracing::error!(event = "scheduler_tick_failed", error = %error),
        )
        .map_err(ServerError::SchedulerLoop)?;

    tracing::info!(event = "server_started", bind_addr = %bind_addr);
    let serve_result = axum::serve(listener, router(state))
        .with_graceful_shutdown(shutdown)
        .await;
    let scheduler_result = scheduler_loop.stop().await;

    serve_result.map_err(ServerError::Serve)?;
    scheduler_result.map_err(ServerError::SchedulerLoop)?;
    tracing::info!(event = "server_stopped", bind_addr = %bind_addr);
    Ok(())
}

fn server_state(store: StateStore, assignment_timeout: Duration) -> Arc<ServerState> {
    Arc::new(ServerState {
        jobs: JobsService::new(store.clone()),
        agents: AgentsService::new(store),
        assignment_timeout,
    })
}

fn router(state: Arc<ServerState>) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/v1/jobs", get(list_jobs).post(create_job))
        .route("/v1/jobs/{job_id}", get(get_job))
        .route("/v1/jobs/{job_id}/stop", post(stop_job))
        .route("/v1/agents/register", post(register_agent))
        .route("/v1/agents/{agent_id}/heartbeat", post(heartbeat_agent))
        .route(
            "/v1/agents/{agent_id}/assignments/next",
            get(next_assignment),
        )
        .route(
            "/v1/agents/{agent_id}/allocations/{allocation_id}/stop",
            get(poll_stop),
        )
        .route(
            "/v1/allocations/{allocation_id}/events",
            post(report_allocation_event),
        )
        .layer(DefaultBodyLimit::max(MAX_JSON_REQUEST_BODY_BYTES))
        .with_state(state)
}

async fn health(State(_state): State<Arc<ServerState>>) -> Json<HealthResponse> {
    Json(HealthResponse::ok())
}

async fn create_job(
    State(state): State<Arc<ServerState>>,
    request: Result<Json<CreateJobRequest>, JsonRejection>,
) -> Response {
    let Json(request) = match request {
        Ok(request) => request,
        Err(rejection) => return json_rejection_response(rejection),
    };
    let submitted_at = match current_timestamp() {
        Ok(timestamp) => timestamp,
        Err(reason) => return clock_error_response(reason),
    };
    match state.jobs.submit_job(request, submitted_at).await {
        Ok(job) => {
            tracing::info!(
                event = "job_submitted", job_id = %job.id,
                occurred_at_ms = submitted_at.as_unix_millis()
            );
            (
                StatusCode::CREATED,
                Json(JobResponse::from_parts(&job, None)),
            )
                .into_response()
        }
        Err(error) => app_error_response(error),
    }
}

async fn list_jobs(State(state): State<Arc<ServerState>>) -> Response {
    match state.jobs.list_job_details().await {
        Ok(jobs) => {
            let items = jobs.iter().map(job_response).collect();
            (StatusCode::OK, Json(JobListResponse { items })).into_response()
        }
        Err(error) => app_error_response(error),
    }
}

async fn get_job(
    State(state): State<Arc<ServerState>>,
    path: Result<Path<String>, PathRejection>,
) -> Response {
    let Path(id) = match path {
        Ok(path) => path,
        Err(_) => return invalid_job_id_response(),
    };
    let id = match id.parse() {
        Ok(id) => id,
        Err(_) => return invalid_job_id_response(),
    };
    match state.jobs.get_job_details(id).await {
        Ok(job) => (StatusCode::OK, Json(job_response(&job))).into_response(),
        Err(error) => app_error_response(error),
    }
}

async fn stop_job(
    State(state): State<Arc<ServerState>>,
    path: Result<Path<String>, PathRejection>,
) -> Response {
    let Path(id) = match path {
        Ok(path) => path,
        Err(_) => return invalid_job_id_response(),
    };
    let id = match id.parse() {
        Ok(id) => id,
        Err(_) => return invalid_job_id_response(),
    };
    let stopped_at = match current_timestamp() {
        Ok(timestamp) => timestamp,
        Err(reason) => return clock_error_response(reason),
    };
    match state.jobs.stop_job(id, stopped_at).await {
        Ok(outcome) => {
            let status = match outcome {
                StopOutcome::Completed(_) => StatusCode::OK,
                StopOutcome::Requested(_) => StatusCode::ACCEPTED,
            };
            (status, Json(StopJobResponse::from(outcome))).into_response()
        }
        Err(error) => app_error_response(error),
    }
}

async fn register_agent(
    State(state): State<Arc<ServerState>>,
    request: Result<Json<RegisterAgentRequest>, JsonRejection>,
) -> Response {
    let Json(request) = match request {
        Ok(request) => request,
        Err(rejection) => return json_rejection_response(rejection),
    };
    let registered_at = match current_timestamp() {
        Ok(timestamp) => timestamp,
        Err(reason) => return clock_error_response(reason),
    };
    match state
        .agents
        .register_agent(AgentId::new(), request.address, registered_at)
        .await
    {
        Ok(agent) => (StatusCode::CREATED, Json(AgentResponse::from(&agent))).into_response(),
        Err(error) => app_error_response(error),
    }
}

async fn heartbeat_agent(
    State(state): State<Arc<ServerState>>,
    path: Result<Path<String>, PathRejection>,
) -> Response {
    let Path(id) = match path {
        Ok(path) => path,
        Err(_) => return invalid_agent_id_response(),
    };
    let id = match id.parse::<AgentId>() {
        Ok(id) => id,
        Err(_) => return invalid_agent_id_response(),
    };
    let timestamp = match current_timestamp() {
        Ok(timestamp) => timestamp,
        Err(reason) => return clock_error_response(reason),
    };
    match state.agents.heartbeat(id, timestamp).await {
        Ok(agent) => (StatusCode::OK, Json(AgentResponse::from(&agent))).into_response(),
        Err(error) => app_error_response(error),
    }
}

async fn next_assignment(
    State(state): State<Arc<ServerState>>,
    path: Result<Path<String>, PathRejection>,
) -> Response {
    let Path(id) = match path {
        Ok(path) => path,
        Err(_) => return invalid_agent_id_response(),
    };
    let id = match id.parse::<AgentId>() {
        Ok(id) => id,
        Err(_) => return invalid_agent_id_response(),
    };
    let now = match current_timestamp() {
        Ok(timestamp) => timestamp,
        Err(reason) => return clock_error_response(reason),
    };
    match state
        .agents
        .poll_assignment(id, now, state.assignment_timeout)
        .await
    {
        Ok(Some(assignment)) => (
            StatusCode::OK,
            Json(AssignmentResponse::new(&assignment, now)),
        )
            .into_response(),
        Ok(None) => StatusCode::NO_CONTENT.into_response(),
        Err(error) => app_error_response(error),
    }
}

async fn poll_stop(
    State(state): State<Arc<ServerState>>,
    path: Result<Path<(String, String)>, PathRejection>,
) -> Response {
    let Path((agent, allocation)) = match path {
        Ok(path) => path,
        Err(_) => return invalid_agent_id_response(),
    };
    let agent = match agent.parse::<AgentId>() {
        Ok(id) => id,
        Err(_) => return invalid_agent_id_response(),
    };
    let allocation = match allocation.parse::<AllocationId>() {
        Ok(id) => id,
        Err(_) => return invalid_allocation_id_response(),
    };
    match state.agents.poll_stop(agent, allocation).await {
        Ok(Some(command)) => {
            (StatusCode::OK, Json(StopCommandResponse::from(command))).into_response()
        }
        Ok(None) => StatusCode::NO_CONTENT.into_response(),
        Err(error) => app_error_response(error),
    }
}

async fn report_allocation_event(
    State(state): State<Arc<ServerState>>,
    path: Result<Path<String>, PathRejection>,
    request: Result<Json<AllocationEventRequest>, JsonRejection>,
) -> Response {
    let Path(id) = match path {
        Ok(path) => path,
        Err(_) => return invalid_allocation_id_response(),
    };
    let id = match id.parse::<AllocationId>() {
        Ok(id) => id,
        Err(_) => return invalid_allocation_id_response(),
    };
    let Json(request) = match request {
        Ok(request) => request,
        Err(rejection) => return json_rejection_response(rejection),
    };
    let event: JobEvent = request.into_domain_event(id);
    match event {
        JobEvent::Started {
            job_id,
            allocation_id,
            agent_id,
            occurred_at,
        } => {
            let now = match current_timestamp() {
                Ok(timestamp) => timestamp,
                Err(reason) => return clock_error_response(reason),
            };
            match state
                .agents
                .acknowledge_start(
                    job_id,
                    agent_id,
                    allocation_id,
                    now,
                    occurred_at,
                    state.assignment_timeout,
                )
                .await
            {
                Ok(AssignmentStartOutcome::Started) => {
                    tracing::info!(
                        event = "job_started", %job_id, %allocation_id, %agent_id,
                        occurred_at_ms = occurred_at.as_unix_millis()
                    );
                    event_report_response(ApplyOutcome::Applied)
                }
                Ok(AssignmentStartOutcome::Duplicate) => {
                    event_report_response(ApplyOutcome::Duplicate)
                }
                Ok(AssignmentStartOutcome::Expired) => {
                    app_error_response(AppError::conflict("assignment expired"))
                }
                Err(error) => app_error_response(error),
            }
        }
        event => {
            let now = match current_timestamp() {
                Ok(timestamp) => timestamp,
                Err(reason) => return clock_error_response(reason),
            };
            match state
                .agents
                .report_allocation_event(&event, now, state.assignment_timeout)
                .await
            {
                Ok(outcome) => {
                    if outcome == ApplyOutcome::Applied {
                        log_terminal_event(&event);
                    }
                    event_report_response(outcome)
                }
                Err(error) => app_error_response(error),
            }
        }
    }
}

fn log_terminal_event(event: &JobEvent) {
    let (job_id, allocation_id, agent_id, occurred_at, result, exit_code, reason) = match *event {
        JobEvent::Finished {
            job_id,
            allocation_id,
            agent_id,
            occurred_at,
            result,
        } => {
            let (result, exit_code) = match result {
                ProcessResult::Exited { exit_code } => ("exited", Some(exit_code)),
                ProcessResult::SpawnFailed => ("spawn_failed", None),
                ProcessResult::ExecutionFailed => ("execution_failed", None),
            };
            (
                job_id,
                allocation_id,
                agent_id,
                occurred_at,
                result,
                exit_code,
                None,
            )
        }
        JobEvent::Stopped {
            job_id,
            allocation_id: Some(allocation_id),
            agent_id: Some(agent_id),
            occurred_at,
            reason,
        } => {
            let reason = match reason {
                StopReason::UserRequested => "user_requested",
                StopReason::AgentShutdown => "agent_shutdown",
            };
            (
                job_id,
                allocation_id,
                agent_id,
                occurred_at,
                "stopped",
                None,
                Some(reason),
            )
        }
        _ => return,
    };
    tracing::info!(
        event = "job_terminal",
        %job_id, %allocation_id, %agent_id,
        occurred_at_ms = occurred_at.as_unix_millis(), result, exit_code, reason
    );
}

fn event_report_response(outcome: ApplyOutcome) -> Response {
    (StatusCode::OK, Json(EventReportResponse::from(outcome))).into_response()
}

fn job_response(details: &JobDetails) -> JobResponse {
    JobResponse::from_parts(&details.job, details.allocation.as_ref())
}

fn invalid_job_id_response() -> Response {
    app_error_response(AppError::invalid_input("job ID path is invalid"))
}

fn invalid_agent_id_response() -> Response {
    app_error_response(AppError::invalid_input("agent ID path is invalid"))
}

fn invalid_allocation_id_response() -> Response {
    app_error_response(AppError::invalid_input("allocation ID path is invalid"))
}

fn json_rejection_response(rejection: JsonRejection) -> Response {
    let status = rejection.status();
    let error = if status.is_server_error() {
        AppError::internal(
            "request JSON could not be decoded",
            io::Error::other("JSON extractor failed"),
        )
    } else {
        AppError::invalid_input("request JSON is invalid")
    };
    error_response(status, &error)
}

fn clock_error_response(reason: &'static str) -> Response {
    app_error_response(AppError::internal(
        "server clock is unavailable",
        io::Error::other(reason),
    ))
}

fn app_error_response(error: AppError) -> Response {
    let status = match error.kind() {
        ErrorKind::InvalidInput => StatusCode::BAD_REQUEST,
        ErrorKind::NotFound => StatusCode::NOT_FOUND,
        ErrorKind::Conflict => StatusCode::CONFLICT,
        ErrorKind::Internal | ErrorKind::Transport | ErrorKind::Process => {
            StatusCode::INTERNAL_SERVER_ERROR
        }
    };
    error_response(status, &error)
}

fn error_response(status: StatusCode, error: &AppError) -> Response {
    (status, Json(ErrorResponse::from(error))).into_response()
}

fn current_timestamp() -> Result<Timestamp, &'static str> {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| "system clock is before the Unix epoch")?;
    let millis = u64::try_from(elapsed.as_millis())
        .map_err(|_| "system timestamp exceeds the supported range")?;
    Ok(Timestamp::from_unix_millis(millis))
}

fn scheduler_tick_with_clock<Clock>(
    scheduler: Scheduler,
    agents: AgentsService,
    config: &ServerConfig,
    mut clock: Clock,
) -> impl FnMut() -> std::pin::Pin<Box<dyn Future<Output = Result<(), SchedulerError>> + Send>>
+ Send
+ 'static
where
    Clock: FnMut() -> Result<Timestamp, &'static str> + Send + 'static,
{
    let liveness_timeout = config.liveness_timeout;
    let assignment_timeout = config.assignment_timeout;
    move || {
        let time = clock();
        let scheduler = scheduler.clone();
        let agents = agents.clone();
        Box::pin(async move {
            let now = match time {
                Ok(now) => now,
                Err(reason) => {
                    tracing::error!(event = "scheduler_clock_failed", reason);
                    return Ok(());
                }
            };
            if let Err(error) = agents.sweep_liveness(now, liveness_timeout).await {
                tracing::error!(event = "agent_liveness_sweep_failed", error = %error);
                return Ok(());
            }
            if let TickOutcome::Assigned(assignment) =
                scheduler.tick(now, assignment_timeout).await?
            {
                tracing::info!(
                    event = "job_assigned",
                    job_id = %assignment.job_id(),
                    allocation_id = %assignment.allocation_id(),
                    agent_id = %assignment.agent_id(),
                    occurred_at_ms = now.as_unix_millis()
                );
            }
            Ok(())
        })
    }
}

fn shutdown_signal() -> io::Result<impl Future<Output = ()> + Send + 'static> {
    // Install Unix listeners before binding the server, so signals received
    // before Axum polls the waiter are still observed.
    #[cfg(unix)]
    let (mut interrupt, mut terminate) = {
        use tokio::signal::unix::{SignalKind, signal};
        (
            signal(SignalKind::interrupt())?,
            signal(SignalKind::terminate())?,
        )
    };

    Ok(async move {
        #[cfg(unix)]
        let signal = tokio::select! {
            _ = interrupt.recv() => "sigint",
            _ = terminate.recv() => "sigterm",
        };

        #[cfg(not(unix))]
        let signal = {
            if let Err(error) = tokio::signal::ctrl_c().await {
                tracing::error!(
                    event = "shutdown_signal_wait_failed",
                    signal = "ctrl_c",
                    error = %error
                );
            }
            "ctrl_c"
        };

        tracing::info!(event = "shutdown_signal_received", signal);
    })
}

#[cfg(test)]
mod tests {
    #[cfg(unix)]
    mod shutdown_tests;
    mod stop_tests;
    use crate::{
        config::ServerConfig,
        domain::{
            Agent, AgentId, Allocation, AllocationId, Job, JobId, JobSpec, JobStatus, Timestamp,
        },
        scheduler::Scheduler,
        state::StateStore,
    };
    use serde_json::{Value, json};
    use std::{
        collections::BTreeMap,
        io::{Read, Write},
        net::SocketAddr,
        num::NonZeroU32,
        time::Duration,
    };
    use tokio::{net::TcpListener, sync::oneshot, task::JoinHandle};

    // A cancelled HTTP request can retire the pool's only connection.
    // File-backed fixtures keep the schema and committed rows across reconnects.
    async fn server_store() -> StateStore {
        StateStore::file_fixture().await
    }

    fn config() -> ServerConfig {
        ServerConfig {
            state_db: "maestro.db".into(),
            bind_addr: "127.0.0.1:0".parse().expect("fixture address is valid"),
            liveness_timeout: Duration::from_secs(30),
            assignment_timeout: Duration::from_secs(1),
            scheduler_interval: Duration::from_secs(60),
        }
    }

    async fn assigned_store() -> (StateStore, JobId) {
        let store = server_store().await;
        let job_id = "00000000-0000-4000-8000-000000000001"
            .parse::<JobId>()
            .expect("fixture job id is valid");
        let agent_id = "00000000-0000-4000-8001-000000000001"
            .parse::<AgentId>()
            .expect("fixture agent id is valid");
        let allocation_id = "00000000-0000-4000-8002-000000000001"
            .parse::<AllocationId>()
            .expect("fixture allocation id is valid");
        let assigned_at = Timestamp::from_unix_millis(1_000);
        store
            .insert_pending_job(&Job::new(
                job_id,
                JobSpec::new("echo", Vec::new(), None, None).expect("fixture job spec is valid"),
                assigned_at,
            ))
            .await
            .expect("fixture job should be stored");
        store
            .register_agent(&Agent::new(
                agent_id,
                "worker.example:9000".into(),
                assigned_at,
            ))
            .await
            .expect("fixture agent should be stored");
        store
            .assign_allocation(Allocation::new(
                allocation_id,
                job_id,
                agent_id,
                NonZeroU32::MIN,
                assigned_at,
            ))
            .await
            .expect("fixture allocation should be stored");
        (store, job_id)
    }

    async fn agent_assignment_store() -> (StateStore, JobId, AgentId, AllocationId) {
        let store = server_store().await;
        let job_id = JobId::new();
        let agent_id = AgentId::new();
        let allocation_id = AllocationId::new();
        let assigned_at = Timestamp::from_unix_millis(1_000);
        let env = BTreeMap::from([("TOKEN".to_owned(), "must-not-leak".to_owned())]);
        store
            .insert_pending_job(&Job::new(
                job_id,
                JobSpec::new("echo", Vec::new(), Some(env), None)
                    .expect("fixture job spec is valid"),
                assigned_at,
            ))
            .await
            .expect("fixture job should be stored");
        store
            .register_agent(&Agent::new(
                agent_id,
                "worker.example:9000".into(),
                assigned_at,
            ))
            .await
            .expect("fixture agent should be stored");
        store
            .assign_allocation(Allocation::new(
                allocation_id,
                job_id,
                agent_id,
                NonZeroU32::MIN,
                assigned_at,
            ))
            .await
            .expect("fixture allocation should be stored");
        (store, job_id, agent_id, allocation_id)
    }

    async fn start_test_router(
        store: StateStore,
    ) -> (
        SocketAddr,
        oneshot::Sender<()>,
        JoinHandle<Result<(), std::io::Error>>,
    ) {
        start_test_router_with_timeout(store, Duration::from_secs(30)).await
    }

    async fn start_test_router_with_timeout(
        store: StateStore,
        assignment_timeout: Duration,
    ) -> (
        SocketAddr,
        oneshot::Sender<()>,
        JoinHandle<Result<(), std::io::Error>>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("test listener should bind");
        let address = listener.local_addr().expect("listener has an address");
        let (shutdown_sender, shutdown_receiver) = oneshot::channel();
        let server = tokio::spawn(async move {
            axum::serve(
                listener,
                super::router(super::server_state(store, assignment_timeout)),
            )
            .with_graceful_shutdown(async move {
                let _ = shutdown_receiver.await;
            })
            .await
        });
        (address, shutdown_sender, server)
    }

    async fn http_request(address: SocketAddr, method: &str, path: &str, body: &str) -> String {
        http_request_with_content_type(address, method, path, "application/json", body).await
    }

    async fn http_request_with_content_type(
        address: SocketAddr,
        method: &str,
        path: &str,
        content_type: &str,
        body: &str,
    ) -> String {
        let request = format!(
            "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        exchange_http(address, request.into_bytes()).await
    }

    async fn http_chunked_job_request(address: SocketAddr, body: &str) -> String {
        let mut request = b"POST /v1/jobs HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n".to_vec();
        for chunk in body.as_bytes().chunks(16 * 1024) {
            write!(request, "{:x}\r\n", chunk.len()).unwrap();
            request.extend_from_slice(chunk);
            request.extend_from_slice(b"\r\n");
        }
        request.extend_from_slice(b"0\r\n\r\n");
        exchange_http(address, request).await
    }

    async fn exchange_http(address: SocketAddr, request: Vec<u8>) -> String {
        tokio::task::spawn_blocking(move || {
            let mut stream = std::net::TcpStream::connect(address)
                .expect("test server should accept the request");
            stream
                .set_read_timeout(Some(Duration::from_secs(2)))
                .expect("read timeout should be set");
            stream
                .set_write_timeout(Some(Duration::from_secs(2)))
                .expect("write timeout should be set");
            stream
                .write_all(&request)
                .expect("request should be written");
            let mut response = String::new();
            stream
                .read_to_string(&mut response)
                .expect("response should finish");
            response
        })
        .await
        .expect("blocking HTTP client should complete")
    }

    fn response_status(response: &str) -> u16 {
        response
            .lines()
            .next()
            .and_then(|line| line.split_whitespace().nth(1))
            .and_then(|status| status.parse().ok())
            .expect("response should have an HTTP status")
    }

    fn response_json(response: &str) -> Value {
        let (_, body) = response
            .split_once("\r\n\r\n")
            .expect("response should contain headers and body");
        serde_json::from_str(body).expect("response should contain JSON")
    }

    fn response_body(response: &str) -> &str {
        response
            .split_once("\r\n\r\n")
            .map(|(_, body)| body)
            .expect("response should contain headers and a body")
    }

    #[tokio::test]
    async fn serves_health_and_gracefully_stops_the_scheduler() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("ephemeral listener should bind");
        let address: SocketAddr = listener.local_addr().expect("listener has an address");
        let (shutdown_sender, shutdown_receiver) = oneshot::channel();
        let server = tokio::spawn(super::run_with_listener(
            config(),
            listener,
            async move {
                let _ = shutdown_receiver.await;
            },
            server_store().await,
        ));

        let response = tokio::task::spawn_blocking(move || {
            let mut stream = std::net::TcpStream::connect(address)
                .expect("server should accept the health request");
            stream
                .set_read_timeout(Some(Duration::from_secs(2)))
                .expect("read timeout should be set");
            stream
                .write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                .expect("health request should be written");
            let mut response = String::new();
            stream
                .read_to_string(&mut response)
                .expect("health response should finish");
            response
        })
        .await
        .expect("blocking HTTP client should complete");

        let (headers, body) = response
            .split_once("\r\n\r\n")
            .expect("HTTP response should contain headers and body");
        assert!(headers.starts_with("HTTP/1.1 200 OK"));
        assert_eq!(body.trim(), r#"{"status":"ok"}"#);

        shutdown_sender
            .send(())
            .expect("server should still be waiting for shutdown");
        server
            .await
            .expect("server task should finish")
            .expect("server should stop cleanly");
    }

    #[tokio::test]
    async fn rejects_mixed_or_invalid_container_submissions_before_enqueue() {
        let store = server_store().await;
        let (address, shutdown, server) = start_test_router(store.clone()).await;
        for (payload, status) in [
            (
                r#"{"command":"echo","execution":{"type":"container","image":"demo"}}"#,
                422,
            ),
            (
                r#"{"execution":{"type":"container","image":"demo","env":{"KEY":"secret-value","KEY":"two"}}}"#,
                422,
            ),
            (
                r#"{"execution":{"type":"container","image":"secret-value/../name"}}"#,
                400,
            ),
            (
                r#"{"execution":{"type":"container","image":"demo","HostConfig":{"Binds":["secret-value"]}}}"#,
                422,
            ),
            (
                r#"{"execution":{"type":"container","image":"demo","privileged":true}}"#,
                422,
            ),
            (
                r#"{"execution":{"type":"container","image":"demo","args":["secret-value"]}}"#,
                400,
            ),
        ] {
            let response = http_request(address, "POST", "/v1/jobs", payload).await;
            assert_eq!(response_status(&response), status);
            assert!(!response.contains("secret-value"));
        }
        assert!(store.list_pending_jobs().await.unwrap().is_empty());
        shutdown.send(()).unwrap();
        server.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn jobs_http_routes_create_list_and_get_safe_job_responses() {
        let (address, shutdown_sender, server) = start_test_router(server_store().await).await;
        let create = http_request(
            address,
            "POST",
            "/v1/jobs",
            r#"{"command":"echo","args":["hello"],"env":{"TOKEN":"must-not-leak"}}"#,
        )
        .await;

        assert_eq!(response_status(&create), 201);
        let created = response_json(&create);
        let job_id = created["id"]
            .as_str()
            .expect("created response should include job ID");
        assert_eq!(created["status"], "pending");
        assert_eq!(created["spec"]["env_keys"], json!(["TOKEN"]));
        assert!(!create.contains("must-not-leak"));

        let list = http_request(address, "GET", "/v1/jobs", "").await;
        assert_eq!(response_status(&list), 200);
        assert_eq!(response_json(&list)["items"][0]["id"], job_id);

        let path = format!("/v1/jobs/{job_id}");
        let get = http_request(address, "GET", &path, "").await;
        assert_eq!(response_status(&get), 200);
        assert_eq!(response_json(&get)["id"], job_id);

        shutdown_sender
            .send(())
            .expect("test server should still be running");
        server
            .await
            .expect("test server task should finish")
            .expect("test router should stop cleanly");
    }

    #[tokio::test]
    async fn json_body_limit_accepts_exact_limit_and_rejects_one_byte_over_safely() {
        const EXPECTED_LIMIT_BYTES: usize = 1_048_576;
        let (address, shutdown_sender, server) = start_test_router(server_store().await).await;
        let valid_json = r#"{"command":"echo","args":["request-marker"]}"#;
        let body_at_limit = format!(
            "{valid_json}{}",
            " ".repeat(EXPECTED_LIMIT_BYTES - valid_json.len())
        );
        let body_over_limit = format!("{body_at_limit} ");

        let at_limit = http_request(address, "POST", "/v1/jobs", &body_at_limit).await;
        assert_eq!(response_status(&at_limit), 201);

        let over_limit = http_request(address, "POST", "/v1/jobs", &body_over_limit).await;
        assert_eq!(response_status(&over_limit), 413);
        assert_eq!(response_json(&over_limit)["code"], "invalid_input");
        assert!(!over_limit.contains("request-marker"));

        let chunked_at_limit = http_chunked_job_request(address, &body_at_limit).await;
        assert_eq!(response_status(&chunked_at_limit), 201);

        let chunked_over_limit = http_chunked_job_request(address, &body_over_limit).await;
        assert_eq!(response_status(&chunked_over_limit), 413);
        assert_eq!(response_json(&chunked_over_limit)["code"], "invalid_input");
        assert!(!chunked_over_limit.contains("request-marker"));

        let jobs = http_request(address, "GET", "/v1/jobs", "").await;
        assert_eq!(response_status(&jobs), 200);
        assert_eq!(response_json(&jobs)["items"].as_array().unwrap().len(), 2);

        shutdown_sender
            .send(())
            .expect("test server should still be running");
        server
            .await
            .expect("test server task should finish")
            .expect("test router should stop cleanly");
    }

    #[tokio::test]
    async fn jobs_http_routes_return_safe_input_and_lookup_errors() {
        let (address, shutdown_sender, server) = start_test_router(server_store().await).await;
        let malformed = http_request(
            address,
            "POST",
            "/v1/jobs",
            r#"{"command":"private-marker", broken}"#,
        )
        .await;
        assert_eq!(response_status(&malformed), 400);
        assert_eq!(response_json(&malformed)["code"], "invalid_input");
        assert!(!malformed.contains("private-marker"));

        let invalid_spec = http_request(address, "POST", "/v1/jobs", r#"{"command":"  "}"#).await;
        assert_eq!(response_status(&invalid_spec), 400);
        assert_eq!(response_json(&invalid_spec)["code"], "invalid_input");

        let unknown_field = http_request(
            address,
            "POST",
            "/v1/jobs",
            r#"{"command":"echo","private_field":"must-not-leak"}"#,
        )
        .await;
        assert_eq!(response_status(&unknown_field), 422);
        assert_eq!(response_json(&unknown_field)["code"], "invalid_input");
        assert!(!unknown_field.contains("must-not-leak"));

        let invalid_id = http_request(address, "GET", "/v1/jobs/not-a-uuid", "").await;
        assert_eq!(response_status(&invalid_id), 400);
        assert_eq!(response_json(&invalid_id)["code"], "invalid_input");

        let unknown_id = http_request(
            address,
            "GET",
            "/v1/jobs/00000000-0000-4000-8000-000000000099",
            "",
        )
        .await;
        assert_eq!(response_status(&unknown_id), 404);
        assert_eq!(response_json(&unknown_id)["code"], "not_found");

        shutdown_sender
            .send(())
            .expect("test server should still be running");
        server
            .await
            .expect("test server task should finish")
            .expect("test router should stop cleanly");
    }

    #[tokio::test]
    async fn job_requests_preserve_unicode_and_reject_invalid_spec_without_inserting_jobs() {
        let store = server_store().await;
        let (address, shutdown_sender, server) = start_test_router(store.clone()).await;
        let request = json!({
            "command": "программа",
            "args": ["", "é", "🧪"],
            "env": {"ПУСТО": "", "РЕЖИМ": "unique-environment-value"},
            "working_dir": "рабочая папка",
        });
        let response = http_request(address, "POST", "/v1/jobs", &request.to_string()).await;
        assert_eq!(response_status(&response), 201);
        let spec = &response_json(&response)["spec"];
        assert_eq!(spec["command"], request["command"]);
        assert_eq!(spec["args"], request["args"]);
        assert_eq!(spec["working_dir"], request["working_dir"]);
        assert_eq!(spec["env_keys"], json!(["ПУСТО", "РЕЖИМ"]));
        assert!(!response.contains("unique-environment-value"));

        for (body, status) in [
            (
                r#"{"command":"echo","env":{"MODE":"private-value","MODE":"other"}}"#.to_owned(),
                422,
            ),
            (json!({"command":""}).to_string(), 400),
            (json!({"command":"\u{2003}\u{00a0}"}).to_string(), 400),
            (json!({"command":"echo","working_dir":""}).to_string(), 400),
            (
                json!({"command":"echo","working_dir":"\u{2003}"}).to_string(),
                400,
            ),
            (json!({"command":"echo","args":[null]}).to_string(), 422),
        ] {
            let response = http_request(address, "POST", "/v1/jobs", &body).await;
            assert_eq!(response_status(&response), status);
            assert_eq!(
                response_json(&response),
                json!({"code":"invalid_input", "message":"request contains invalid input"})
            );
            assert!(!response.contains("private-value"));
        }
        assert_eq!(store.list_jobs().await.unwrap().len(), 1);
        shutdown_sender.send(()).unwrap();
        server.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn invalid_allocation_result_does_not_change_assignment() {
        let (store, job_id, agent_id, allocation_id) = agent_assignment_store().await;
        let (address, shutdown_sender, server) =
            start_test_router_with_timeout(store.clone(), Duration::from_millis(u64::MAX)).await;
        let path = format!("/v1/allocations/{allocation_id}/events");
        let request = json!({
            "type":"finished", "job_id":job_id, "agent_id":agent_id, "occurred_at":1_001,
            "result":{"type":"spawn_failed", "message":"private-value"},
        });
        let rejected = http_request(address, "POST", &path, &request.to_string()).await;
        assert_eq!(response_status(&rejected), 422);
        assert_eq!(response_json(&rejected)["code"], "invalid_input");
        assert!(!rejected.contains("private-value"));
        assert_eq!(
            store.get_job(job_id).await.unwrap().status(),
            JobStatus::Assigned
        );
        let mut valid = request;
        valid["result"] = json!({"type":"spawn_failed"});
        assert_eq!(
            response_status(&http_request(address, "POST", &path, &valid.to_string()).await),
            200
        );
        assert_eq!(
            store.get_job(job_id).await.unwrap().status(),
            JobStatus::Failed
        );
        shutdown_sender.send(()).unwrap();
        server.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn json_rejections_preserve_unsupported_media_type_safely() {
        let (address, shutdown_sender, server) = start_test_router(server_store().await).await;
        let response = http_request_with_content_type(
            address,
            "POST",
            "/v1/jobs",
            "text/plain",
            "private-marker",
        )
        .await;

        assert_eq!(response_status(&response), 415);
        assert_eq!(response_json(&response)["code"], "invalid_input");
        assert!(!response.contains("private-marker"));

        shutdown_sender
            .send(())
            .expect("test server should still be running");
        server
            .await
            .expect("test server task should finish")
            .expect("test router should stop cleanly");
    }

    #[tokio::test]
    async fn jobs_http_stop_maps_completed_requested_and_conflict_outcomes() {
        let (address, shutdown_sender, server) = start_test_router(server_store().await).await;
        let create = http_request(address, "POST", "/v1/jobs", r#"{"command":"echo"}"#).await;
        let pending_job_id = response_json(&create)["id"]
            .as_str()
            .expect("created job should have an ID")
            .to_owned();

        let stop_path = format!("/v1/jobs/{pending_job_id}/stop");
        let completed = http_request(address, "POST", &stop_path, "").await;
        assert_eq!(response_status(&completed), 200);
        assert_eq!(response_json(&completed)["outcome"], "completed");
        assert_eq!(response_json(&completed)["job"]["status"], "stopped");

        let conflict = http_request(address, "POST", &stop_path, "").await;
        assert_eq!(response_status(&conflict), 409);
        assert_eq!(response_json(&conflict)["code"], "conflict");

        shutdown_sender
            .send(())
            .expect("test server should still be running");
        server
            .await
            .expect("test server task should finish")
            .expect("test router should stop cleanly");

        let (assigned_store, assigned_job_id) = assigned_store().await;
        let store_snapshot = assigned_store.clone();
        let (address, shutdown_sender, server) = start_test_router(assigned_store).await;
        let assigned_path = format!("/v1/jobs/{assigned_job_id}");
        let assigned = http_request(address, "GET", &assigned_path, "").await;
        assert_eq!(response_status(&assigned), 200);
        assert_eq!(response_json(&assigned)["status"], "assigned");
        assert_eq!(response_json(&assigned)["allocation"]["status"], "assigned");

        let stop_path = format!("/v1/jobs/{assigned_job_id}/stop");
        let requested = http_request(address, "POST", &stop_path, "").await;
        assert_eq!(response_status(&requested), 202);
        assert_eq!(response_json(&requested)["outcome"], "requested");
        assert_eq!(
            response_json(&requested)["job_id"],
            assigned_job_id.to_string()
        );
        assert_eq!(
            store_snapshot
                .get_job(assigned_job_id)
                .await
                .unwrap()
                .status(),
            JobStatus::Assigned
        );

        shutdown_sender
            .send(())
            .expect("test server should still be running");
        server
            .await
            .expect("test server task should finish")
            .expect("test router should stop cleanly");
    }

    #[tokio::test]
    async fn agent_registration_heartbeat_and_empty_poll_routes_work() {
        let (address, shutdown_sender, server) = start_test_router(server_store().await).await;
        let registered = http_request(
            address,
            "POST",
            "/v1/agents/register",
            r#"{"address":"worker.example:9000"}"#,
        )
        .await;

        assert_eq!(response_status(&registered), 201);
        let registered_agent = response_json(&registered);
        let agent_id = registered_agent["id"]
            .as_str()
            .expect("registration response should include agent ID");
        assert_eq!(registered_agent["address"], "worker.example:9000");
        assert_eq!(registered_agent["health"], "healthy");
        assert_eq!(registered_agent["availability"], "idle");

        let heartbeat_path = format!("/v1/agents/{agent_id}/heartbeat");
        let heartbeat = http_request(address, "POST", &heartbeat_path, "").await;
        assert_eq!(response_status(&heartbeat), 200);
        assert_eq!(response_json(&heartbeat)["id"], agent_id);
        let repeated_heartbeat = http_request(address, "POST", &heartbeat_path, "").await;
        assert_eq!(response_status(&repeated_heartbeat), 200);
        assert!(
            response_json(&repeated_heartbeat)["last_heartbeat_at"]
                .as_u64()
                .expect("heartbeat response should contain a timestamp")
                >= response_json(&heartbeat)["last_heartbeat_at"]
                    .as_u64()
                    .expect("heartbeat response should contain a timestamp")
        );

        let empty_poll_path = format!("/v1/agents/{agent_id}/assignments/next");
        let empty_poll = http_request(address, "GET", &empty_poll_path, "").await;
        assert_eq!(response_status(&empty_poll), 204);
        assert!(response_body(&empty_poll).is_empty());

        let malformed = http_request(address, "POST", "/v1/agents/not-a-uuid/heartbeat", "").await;
        assert_eq!(response_status(&malformed), 400);
        assert_eq!(response_json(&malformed)["code"], "invalid_input");

        shutdown_sender
            .send(())
            .expect("test server should still be running");
        server
            .await
            .expect("test server task should finish")
            .expect("test router should stop cleanly");
    }

    #[tokio::test]
    async fn agent_routes_return_not_found_for_unknown_agents() {
        let (address, shutdown_sender, server) = start_test_router(server_store().await).await;
        let unknown_agent_id = AgentId::new();
        let heartbeat_path = format!("/v1/agents/{unknown_agent_id}/heartbeat");
        let heartbeat = http_request(address, "POST", &heartbeat_path, "").await;
        assert_eq!(response_status(&heartbeat), 404);
        assert_eq!(response_json(&heartbeat)["code"], "not_found");

        let assignment_path = format!("/v1/agents/{unknown_agent_id}/assignments/next");
        let assignment = http_request(address, "GET", &assignment_path, "").await;
        assert_eq!(response_status(&assignment), 404);
        assert_eq!(response_json(&assignment)["code"], "not_found");

        shutdown_sender
            .send(())
            .expect("test server should still be running");
        server
            .await
            .expect("test server task should finish")
            .expect("test router should stop cleanly");
    }

    #[tokio::test]
    async fn assignment_poll_is_sticky_and_delivers_env_only_in_execution_payload() {
        let (store, job_id, agent_id, allocation_id) = agent_assignment_store().await;
        let (address, shutdown_sender, server) =
            start_test_router_with_timeout(store.clone(), Duration::from_millis(u64::MAX)).await;
        let path = format!("/v1/agents/{agent_id}/assignments/next");

        let before = store.get_job_with_allocation(job_id).await.unwrap();
        let first = http_request(address, "GET", &path, "").await;
        assert_eq!(response_status(&first), 200);
        let first_json = response_json(&first);
        assert_eq!(first_json["job"]["id"], job_id.to_string());
        assert_eq!(first_json["allocation"]["id"], allocation_id.to_string());
        assert_eq!(first_json["job"]["spec"]["env_keys"], json!(["TOKEN"]));
        assert_eq!(first_json["execution"]["env"]["TOKEN"], "must-not-leak");
        assert!(first_json["job"]["spec"].get("env").is_none());
        assert!(first_json["server_time"].as_u64().unwrap() >= 1_000);

        let repeated = http_request(address, "GET", &path, "").await;
        assert_eq!(response_status(&repeated), 200);
        let repeated_json = response_json(&repeated);
        assert_eq!(repeated_json["job"], first_json["job"]);
        assert_eq!(repeated_json["allocation"], first_json["allocation"]);
        assert_eq!(repeated_json["execution"], first_json["execution"]);
        assert_eq!(store.get_job_with_allocation(job_id).await.unwrap(), before);

        shutdown_sender
            .send(())
            .expect("test server should still be running");
        server
            .await
            .expect("test server task should finish")
            .expect("test router should stop cleanly");
    }

    #[tokio::test]
    async fn allocation_events_check_ownership_staleness_and_terminal_duplicates() {
        let (store, job_id, agent_id, allocation_id) = agent_assignment_store().await;
        let (address, shutdown_sender, server) =
            start_test_router_with_timeout(store.clone(), Duration::from_millis(u64::MAX)).await;
        let path = format!("/v1/allocations/{allocation_id}/events");
        let foreign_agent_id = AgentId::new();
        store
            .register_agent(&Agent::new(
                foreign_agent_id,
                "foreign-worker.example:9000".into(),
                Timestamp::from_unix_millis(1_000),
            ))
            .await
            .expect("foreign agent fixture should be stored");
        let unknown_allocation_id = AllocationId::new();
        let unknown_path = format!("/v1/allocations/{unknown_allocation_id}/events");

        let unknown_allocation = http_request(
            address,
            "POST",
            &unknown_path,
            &format!(
                r#"{{"type":"started","job_id":"{job_id}","agent_id":"{agent_id}","occurred_at":2000}}"#
            ),
        )
        .await;
        assert_eq!(response_status(&unknown_allocation), 404);
        assert_eq!(response_json(&unknown_allocation)["code"], "not_found");

        let foreign_start = http_request(
            address,
            "POST",
            &path,
            &format!(
                r#"{{"type":"started","job_id":"{job_id}","agent_id":"{foreign_agent_id}","occurred_at":2000}}"#
            ),
        )
        .await;
        assert_eq!(response_status(&foreign_start), 409);
        assert_eq!(response_json(&foreign_start)["code"], "conflict");

        let started_body = format!(
            r#"{{"type":"started","job_id":"{job_id}","agent_id":"{agent_id}","occurred_at":2000}}"#
        );
        let started = http_request(address, "POST", &path, &started_body).await;
        assert_eq!(response_status(&started), 200);
        assert_eq!(response_json(&started)["outcome"], "applied");

        let running = store.get_job_with_allocation(job_id).await.unwrap();
        let repeated_start = http_request(address, "POST", &path, &started_body).await;
        assert_eq!(response_status(&repeated_start), 200);
        assert_eq!(response_json(&repeated_start)["outcome"], "duplicate");
        assert_eq!(
            store.get_job_with_allocation(job_id).await.unwrap(),
            running
        );

        let stale_finish = http_request(
            address,
            "POST",
            &path,
            &format!(
                r#"{{"type":"finished","job_id":"{job_id}","agent_id":"{agent_id}","occurred_at":1500,"result":{{"type":"exited","exit_code":0}}}}"#
            ),
        )
        .await;
        assert_eq!(response_status(&stale_finish), 409);

        let finished_body = format!(
            r#"{{"type":"finished","job_id":"{job_id}","agent_id":"{agent_id}","occurred_at":3000,"result":{{"type":"exited","exit_code":0}}}}"#
        );
        let finished = http_request(address, "POST", &path, &finished_body).await;
        assert_eq!(response_status(&finished), 200);
        assert_eq!(response_json(&finished)["outcome"], "applied");

        let duplicate = http_request(address, "POST", &path, &finished_body).await;
        assert_eq!(response_status(&duplicate), 200);
        assert_eq!(response_json(&duplicate)["outcome"], "duplicate");

        assert_eq!(
            store.get_job(job_id).await.unwrap().status(),
            JobStatus::Succeeded
        );
        shutdown_sender
            .send(())
            .expect("test server should still be running");
        server
            .await
            .expect("test server task should finish")
            .expect("test router should stop cleanly");
    }

    #[tokio::test]
    async fn start_event_cannot_bypass_assignment_deadline() {
        let (store, job_id, agent_id, allocation_id) = agent_assignment_store().await;
        let (address, shutdown_sender, server) =
            start_test_router_with_timeout(store.clone(), Duration::from_millis(1)).await;
        let path = format!("/v1/allocations/{allocation_id}/events");
        let body = format!(
            r#"{{"type":"started","job_id":"{job_id}","agent_id":"{agent_id}","occurred_at":2000}}"#
        );

        let response = http_request(address, "POST", &path, &body).await;

        assert_eq!(response_status(&response), 409);
        assert_eq!(response_json(&response)["code"], "conflict");
        assert_eq!(
            store.get_job(job_id).await.unwrap().status(),
            JobStatus::Lost
        );

        shutdown_sender
            .send(())
            .expect("test server should still be running");
        server
            .await
            .expect("test server task should finish")
            .expect("test router should stop cleanly");
    }

    #[tokio::test]
    async fn terminal_event_cannot_bypass_unstarted_assignment_deadline() {
        let (store, job_id, agent_id, allocation_id) = agent_assignment_store().await;
        let (address, shutdown_sender, server) =
            start_test_router_with_timeout(store.clone(), Duration::from_millis(1)).await;
        let path = format!("/v1/allocations/{allocation_id}/events");
        let body = format!(
            r#"{{"type":"finished","job_id":"{job_id}","agent_id":"{agent_id}","occurred_at":2000,"result":{{"type":"spawn_failed"}}}}"#
        );

        let response = http_request(address, "POST", &path, &body).await;

        assert_eq!(response_status(&response), 409);
        assert_eq!(response_json(&response)["code"], "conflict");
        assert_eq!(
            store.get_job(job_id).await.unwrap().status(),
            JobStatus::Lost
        );

        shutdown_sender
            .send(())
            .expect("test server should still be running");
        server
            .await
            .expect("test server task should finish")
            .expect("test router should stop cleanly");
    }

    #[tokio::test]
    async fn scheduler_tick_uses_the_shared_assignment_timeout() {
        let config = config();
        let (store, job_id) = assigned_store().await;
        let state = super::server_state(store.clone(), config.assignment_timeout);
        let mut tick = super::scheduler_tick_with_clock(
            Scheduler::new(store.clone()),
            state.agents.clone(),
            &config,
            || Ok(Timestamp::from_unix_millis(2_000)),
        );

        tick().await.expect("scheduler tick should succeed");

        assert_eq!(
            store.get_job(job_id).await.unwrap().status(),
            JobStatus::Lost
        );
        let allocation = store.get_allocation_for_job(job_id).await.unwrap().unwrap();
        let agent = store.get_agent(allocation.agent_id()).await.unwrap();
        assert_eq!(agent.health(), crate::domain::AgentHealth::Healthy);
    }

    #[tokio::test]
    async fn expired_agent_cannot_receive_a_pending_job_in_the_same_tick() {
        use crate::domain::AgentHealth;

        let config = config();
        let store = server_store().await;
        let agent_id = AgentId::new();
        let job_id = JobId::new();
        let registered = Timestamp::from_unix_millis(1_000);
        let deadline = Timestamp::from_unix_millis(31_000);
        store
            .register_agent(&Agent::new(agent_id, "worker".into(), registered))
            .await
            .unwrap();
        store
            .insert_pending_job(&Job::new(
                job_id,
                JobSpec::new("echo", Vec::new(), None, None).unwrap(),
                deadline,
            ))
            .await
            .unwrap();
        let mut tick = super::scheduler_tick_with_clock(
            Scheduler::new(store.clone()),
            crate::application::AgentsService::new(store.clone()),
            &config,
            move || Ok(deadline),
        );

        tick().await.unwrap();

        assert_eq!(
            store.get_agent(agent_id).await.unwrap().health(),
            AgentHealth::Unhealthy
        );
        assert_eq!(
            store.get_job(job_id).await.unwrap().status(),
            JobStatus::Pending
        );
        assert!(
            store
                .get_allocation_for_job(job_id)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn refreshed_heartbeat_expires_without_blocking_other_work() {
        use crate::domain::AgentHealth;

        let config = config();
        let (store, running_id) = assigned_store().await;
        let allocation = store
            .get_allocation_for_job(running_id)
            .await
            .unwrap()
            .unwrap();
        let agent_id = allocation.agent_id();
        let future_start = Timestamp::from_unix_millis(40_000);
        store
            .acknowledge_start(
                running_id,
                agent_id,
                allocation.id(),
                Timestamp::from_unix_millis(1_100),
                future_start,
                config.assignment_timeout,
            )
            .await
            .unwrap();
        store
            .update_heartbeat(agent_id, Timestamp::from_unix_millis(2_000))
            .await
            .unwrap();

        let registered_deadline = Timestamp::from_unix_millis(31_000);
        let refreshed_deadline = Timestamp::from_unix_millis(32_000);
        let mut times = [registered_deadline, refreshed_deadline].into_iter();
        let mut tick = super::scheduler_tick_with_clock(
            Scheduler::new(store.clone()),
            crate::application::AgentsService::new(store.clone()),
            &config,
            move || Ok(times.next().unwrap()),
        );
        tick().await.unwrap();
        assert_eq!(
            store.get_agent(agent_id).await.unwrap().health(),
            AgentHealth::Healthy
        );
        assert_eq!(
            store.get_job(running_id).await.unwrap().status(),
            JobStatus::Running
        );

        let fresh_agent = AgentId::new();
        store
            .register_agent(&Agent::new(
                fresh_agent,
                "fresh".into(),
                registered_deadline,
            ))
            .await
            .unwrap();
        let pending = JobId::new();
        store
            .insert_pending_job(&Job::new(
                pending,
                JobSpec::new("echo", Vec::new(), None, None).unwrap(),
                registered_deadline,
            ))
            .await
            .unwrap();
        tick().await.unwrap();

        let lost = store.get_job(running_id).await.unwrap();
        assert_eq!(lost.status(), JobStatus::Lost);
        assert_eq!(lost.finished_at(), Some(future_start));
        assert_eq!(
            store.get_agent(agent_id).await.unwrap().health(),
            AgentHealth::Unhealthy
        );
        let assignment = store
            .get_allocation_for_job(pending)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(assignment.agent_id(), fresh_agent);
        assert_eq!(assignment.assigned_at(), refreshed_deadline);
    }

    #[tokio::test]
    async fn lifecycle_reporting_runs_real_assignment_through_server_and_agent() {
        use crate::{
            config::AgentConfig,
            domain::{AgentAvailability, TerminalResult},
        };
        for code in [Some(0), Some(7), None] {
            let store = server_store().await;
            let (address, server_stop, server) =
                start_test_router_with_timeout(store.clone(), Duration::from_secs(10)).await;
            let (agent_stop, agent_shutdown) = oneshot::channel();
            let agent = tokio::spawn(crate::worker::agent::run_with_shutdown(
                AgentConfig {
                    server_addr: address,
                    agent_address: format!("m67-{code:?}"),
                    heartbeat_interval: Duration::from_millis(10),
                    poll_interval: Duration::from_millis(5),
                    working_dir: std::env::temp_dir(),
                },
                async {
                    let _ = agent_shutdown.await;
                },
            ));
            tokio::time::timeout(Duration::from_secs(3), async {
                while store.list_agents().await.unwrap().is_empty() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            let command = if code.is_some() {
                std::env::current_exe().unwrap()
            } else {
                std::env::temp_dir().join(format!("missing-{}", JobId::new()))
            };
            let request = json!({"command":command,"args":["--exact","worker::lifecycle::tests::process_fixture","--ignored","--nocapture"],"env":{"MAESTRO_M67_MODE":"exit","MAESTRO_M67_CODE":code.unwrap_or(0).to_string()}});
            let client = reqwest::Client::new();
            let response = client
                .post(format!("http://{address}/v1/jobs"))
                .json(&request)
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), reqwest::StatusCode::CREATED);
            let response: Value = response.json().await.unwrap();
            assert!(response["spec"].get("env").is_none());
            let job_id: JobId = response["id"].as_str().unwrap().parse().unwrap();
            Scheduler::new(store.clone())
                .tick(super::current_timestamp().unwrap(), Duration::from_secs(10))
                .await
                .unwrap();
            let result = tokio::time::timeout(Duration::from_secs(3), async {
                loop {
                    let job = store.get_job(job_id).await.unwrap();
                    if job.finished_at().is_some() {
                        break job;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await;
            let _ = agent_stop.send(());
            let agent_result = tokio::time::timeout(Duration::from_secs(3), agent)
                .await
                .unwrap()
                .unwrap();
            server_stop.send(()).unwrap();
            server.await.unwrap().unwrap();
            agent_result.unwrap();
            let job = result.unwrap();
            assert_eq!(
                job.status(),
                if code == Some(0) {
                    JobStatus::Succeeded
                } else {
                    JobStatus::Failed
                }
            );
            assert_eq!(
                job.terminal_result(),
                Some(match code {
                    Some(exit_code) => TerminalResult::Exited { exit_code },
                    None => TerminalResult::SpawnFailed,
                })
            );
            assert_eq!(job.started_at().is_some(), code.is_some());
            assert_eq!(
                store.list_agents().await.unwrap()[0].availability(),
                AgentAvailability::Idle
            );
        }
    }
    #[tokio::test]
    async fn lifecycle_reporting_shutdown_reaps_active_assignment_and_reports_stop() {
        use crate::{config::AgentConfig, domain::AgentAvailability};
        let store = server_store().await;
        let (address, server_stop, server) =
            start_test_router_with_timeout(store.clone(), Duration::from_secs(10)).await;
        let directory = std::env::temp_dir().join(format!("maestro-m67-runtime-{}", JobId::new()));
        std::fs::create_dir(&directory).unwrap();
        let (agent_stop, agent_shutdown) = oneshot::channel();
        let agent = tokio::spawn(crate::worker::agent::run_with_shutdown(
            AgentConfig {
                server_addr: address,
                agent_address: "m67-shutdown".into(),
                heartbeat_interval: Duration::from_millis(10),
                poll_interval: Duration::from_millis(5),
                working_dir: directory.clone(),
            },
            async {
                let _ = agent_shutdown.await;
            },
        ));
        tokio::time::timeout(Duration::from_secs(3), async {
            while store.list_agents().await.unwrap().is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let request = json!({"command":std::env::current_exe().unwrap(),"args":["--exact","worker::lifecycle::tests::process_fixture","--ignored","--nocapture"],"env":{"MAESTRO_M67_MODE":"wait","MAESTRO_M67_CODE":"0","MAESTRO_M67_READY":directory.join("ready"),"MAESTRO_M67_RELEASE":directory.join("release")}});
        let response: Value = reqwest::Client::new()
            .post(format!("http://{address}/v1/jobs"))
            .json(&request)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let job_id: JobId = response["id"].as_str().unwrap().parse().unwrap();
        Scheduler::new(store.clone())
            .tick(super::current_timestamp().unwrap(), Duration::from_secs(10))
            .await
            .unwrap();
        let running = tokio::time::timeout(Duration::from_secs(3), async {
            while store.get_job(job_id).await.unwrap().status() != JobStatus::Running
                || !directory.join("ready").exists()
            {
                tokio::task::yield_now().await;
            }
        })
        .await;
        let _ = agent_stop.send(());
        let stopped = tokio::time::timeout(Duration::from_secs(3), agent)
            .await
            .unwrap()
            .unwrap();
        server_stop.send(()).unwrap();
        server.await.unwrap().unwrap();
        std::fs::remove_dir_all(directory).unwrap();
        running.unwrap();
        stopped.unwrap();
        assert_eq!(
            store.get_job(job_id).await.unwrap().status(),
            JobStatus::Stopped
        );
        assert_eq!(
            store.list_agents().await.unwrap()[0].availability(),
            AgentAvailability::Idle
        );
    }
}
