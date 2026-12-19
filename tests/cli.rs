use std::{
    path::PathBuf,
    process::{Command, Output, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use axum::{
    Json, Router,
    body::Bytes,
    extract::{Path, State},
    http::StatusCode,
    routing::{get, post},
};
use serde_json::{Value, json};
use tokio::{net::TcpListener, sync::oneshot, task::JoinHandle};

const SUBMITTED_JOB_ID: &str = "550e8400-e29b-41d4-a716-446655440000";
const STATUS_JOB_ID: &str = "550e8400-e29b-41d4-a716-446655440010";
const STATUS_PENDING_JOB_ID: &str = "550e8400-e29b-41d4-a716-446655440011";

static NEXT_TEMP_ID: AtomicUsize = AtomicUsize::new(0);

fn run_cli(args: &[&str]) -> Output {
    run_cli_with_env(args, &[])
}

fn run_cli_with_env(args: &[&str], env: &[(&str, &str)]) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_maestro"));
    command.env_clear().args(args);
    for (key, value) in env {
        command.env(key, value);
    }
    command.output().expect("maestro binary should start")
}

fn unique_temp_path() -> PathBuf {
    let id = NEXT_TEMP_ID.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!("maestro-config-test-{}-{id}", std::process::id()))
}

#[derive(Clone)]
struct SubmitMockState {
    requests: Arc<Mutex<Vec<Value>>>,
    response_status: StatusCode,
    response_body: Value,
}

struct SubmitMockServer {
    address: std::net::SocketAddr,
    requests: Arc<Mutex<Vec<Value>>>,
    shutdown: oneshot::Sender<()>,
    task: JoinHandle<()>,
}

impl SubmitMockServer {
    async fn start(response_status: StatusCode, response_body: Value) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("submit fixture should bind a loopback address");
        let address = listener
            .local_addr()
            .expect("submit fixture address should be available");
        let requests = Arc::new(Mutex::new(Vec::new()));
        let state = SubmitMockState {
            requests: Arc::clone(&requests),
            response_status,
            response_body,
        };
        let app = Router::new()
            .route("/v1/jobs", post(submit_handler))
            .with_state(state);
        let (shutdown, shutdown_signal) = oneshot::channel();
        let task = tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(async move {
                    let _ = shutdown_signal.await;
                })
                .await
                .expect("submit fixture should shut down cleanly");
        });

        Self {
            address,
            requests,
            shutdown,
            task,
        }
    }

    fn requests(&self) -> Vec<Value> {
        self.requests
            .lock()
            .expect("request list should not be poisoned")
            .clone()
    }

    async fn stop(self) {
        self.shutdown
            .send(())
            .expect("submit fixture should still be running");
        self.task
            .await
            .expect("submit fixture task should finish cleanly");
    }
}

async fn submit_handler(
    State(state): State<SubmitMockState>,
    Json(request): Json<Value>,
) -> (StatusCode, Json<Value>) {
    state
        .requests
        .lock()
        .expect("request list should not be poisoned")
        .push(request);
    (state.response_status, Json(state.response_body))
}

#[derive(Clone)]
struct StatusMockState {
    requests: Arc<Mutex<Vec<String>>>,
    response_status: StatusCode,
    response_body: Value,
}

struct StatusMockServer {
    address: std::net::SocketAddr,
    requests: Arc<Mutex<Vec<String>>>,
    shutdown: oneshot::Sender<()>,
    task: JoinHandle<()>,
}

#[derive(Clone)]
struct StopMockState {
    requests: Arc<Mutex<Vec<RecordedStopRequest>>>,
    response_status: StatusCode,
    response_body: Value,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct RecordedStopRequest {
    path: String,
    body: Vec<u8>,
}

struct StopMockServer {
    address: std::net::SocketAddr,
    requests: Arc<Mutex<Vec<RecordedStopRequest>>>,
    shutdown: oneshot::Sender<()>,
    task: JoinHandle<()>,
}

impl StopMockServer {
    async fn start(response_status: StatusCode, response_body: Value) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("stop fixture should bind a loopback address");
        let address = listener
            .local_addr()
            .expect("stop fixture address should be available");
        let requests = Arc::new(Mutex::new(Vec::new()));
        let state = StopMockState {
            requests: Arc::clone(&requests),
            response_status,
            response_body,
        };
        let app = Router::new()
            .route("/v1/jobs/{job_id}/stop", post(stop_handler))
            .with_state(state);
        let (shutdown, shutdown_signal) = oneshot::channel();
        let task = tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(async move {
                    let _ = shutdown_signal.await;
                })
                .await
                .expect("stop fixture should shut down cleanly");
        });

        Self {
            address,
            requests,
            shutdown,
            task,
        }
    }

    fn requests(&self) -> Vec<RecordedStopRequest> {
        self.requests
            .lock()
            .expect("stop request list should not be poisoned")
            .clone()
    }

    async fn stop(self) {
        self.shutdown
            .send(())
            .expect("stop fixture should still be running");
        self.task
            .await
            .expect("stop fixture task should finish cleanly");
    }
}

async fn stop_handler(
    Path(job_id): Path<String>,
    State(state): State<StopMockState>,
    body: Bytes,
) -> (StatusCode, Json<Value>) {
    state
        .requests
        .lock()
        .expect("stop request list should not be poisoned")
        .push(RecordedStopRequest {
            path: format!("/v1/jobs/{job_id}/stop"),
            body: body.to_vec(),
        });
    (state.response_status, Json(state.response_body.clone()))
}

impl StatusMockServer {
    async fn start(response_status: StatusCode, response_body: Value) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("status fixture should bind a loopback address");
        let address = listener
            .local_addr()
            .expect("status fixture address should be available");
        let requests = Arc::new(Mutex::new(Vec::new()));
        let state = StatusMockState {
            requests: Arc::clone(&requests),
            response_status,
            response_body,
        };
        let app = Router::new()
            .route("/v1/jobs", get(status_list_handler))
            .route("/v1/jobs/{job_id}", get(status_job_handler))
            .with_state(state);
        let (shutdown, shutdown_signal) = oneshot::channel();
        let task = tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(async move {
                    let _ = shutdown_signal.await;
                })
                .await
                .expect("status fixture should shut down cleanly");
        });

        Self {
            address,
            requests,
            shutdown,
            task,
        }
    }

    fn requests(&self) -> Vec<String> {
        self.requests
            .lock()
            .expect("request list should not be poisoned")
            .clone()
    }

    async fn stop(self) {
        self.shutdown
            .send(())
            .expect("status fixture should still be running");
        self.task
            .await
            .expect("status fixture task should finish cleanly");
    }
}

async fn status_list_handler(State(state): State<StatusMockState>) -> (StatusCode, Json<Value>) {
    state
        .requests
        .lock()
        .expect("request list should not be poisoned")
        .push("GET /v1/jobs".into());
    (state.response_status, Json(state.response_body.clone()))
}

async fn status_job_handler(
    Path(job_id): Path<String>,
    State(state): State<StatusMockState>,
) -> (StatusCode, Json<Value>) {
    state
        .requests
        .lock()
        .expect("request list should not be poisoned")
        .push(format!("GET /v1/jobs/{job_id}"));
    (state.response_status, Json(state.response_body.clone()))
}

fn submitted_job_response() -> Value {
    json!({
        "id": SUBMITTED_JOB_ID,
        "spec": {
            "command": "/bin/echo",
            "args": ["hello"],
            "env_keys": null,
            "working_dir": null
        },
        "status": "pending",
        "submitted_at": 100,
        "updated_at": 100,
        "started_at": null,
        "finished_at": null,
        "terminal_result": null,
        "allocation": null
    })
}

fn stop_requested_response() -> Value {
    json!({
        "outcome": "requested",
        "job_id": SUBMITTED_JOB_ID,
        "allocation_id": "550e8400-e29b-41d4-a716-446655440002",
        "agent_id": "550e8400-e29b-41d4-a716-446655440001"
    })
}

fn stop_completed_response() -> Value {
    json!({
        "outcome": "completed",
        "job": status_job_response(SUBMITTED_JOB_ID, "stopped", Some(150), None)
    })
}

fn status_job_response(
    id: &str,
    status: &str,
    started_at: Option<u64>,
    allocation: Option<Value>,
) -> Value {
    json!({
        "id": id,
        "spec": {
            "command": "/bin/echo",
            "args": ["private-argument"],
            "env_keys": ["TOKEN"],
            "working_dir": null
        },
        "status": status,
        "submitted_at": 100,
        "updated_at": 120,
        "started_at": started_at,
        "finished_at": null,
        "terminal_result": null,
        "allocation": allocation
    })
}

fn status_allocation_response(job_id: &str, status: &str) -> Value {
    json!({
        "id": "550e8400-e29b-41d4-a716-446655440002",
        "job_id": job_id,
        "agent_id": "550e8400-e29b-41d4-a716-446655440001",
        "status": status,
        "attempt": 1,
        "assigned_at": 110,
        "started_at": 115,
        "finished_at": null
    })
}

fn run_cli_owned(args: Vec<String>) -> Output {
    let arg_refs = args.iter().map(String::as_str).collect::<Vec<_>>();
    run_cli(&arg_refs)
}

#[test]
fn help_lists_the_supported_commands() {
    let output = run_cli(&["--help"]);
    let stdout = String::from_utf8_lossy(&output.stdout);

    assert!(output.status.success());
    assert!(stdout.contains("Usage:"));
    for command in ["server", "agent", "submit", "status", "stop"] {
        assert!(stdout.contains(command), "help is missing {command}");
    }
}

#[test]
fn agent_startup_reports_server_unavailable_without_echoing_address() {
    let address = "private-agent-label:1234";
    let output = run_cli(&[
        "agent",
        "--server-addr",
        "127.0.0.1:0",
        "--agent-address",
        address,
    ]);
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(!output.status.success());
    assert!(stderr.contains("agent startup failed"));
    assert!(!stderr.contains(address));
    assert!(!stderr.contains("http://"));
}

#[test]
fn invalid_arguments_fail_without_echoing_the_input() {
    let secret = "do-not-print-this-value";

    for args in [
        &[secret][..],
        &["server", secret][..],
        &["--token", secret][..],
    ] {
        let output = run_cli(args);
        let stderr = String::from_utf8_lossy(&output.stderr);

        assert!(!output.status.success(), "invalid arguments were accepted");
        assert!(
            !stderr.contains(secret),
            "parser echoed user input: {stderr}"
        );
    }
}

#[test]
fn unknown_command_has_a_clear_safe_error() {
    let command = "not-a-real-command";
    let output = run_cli(&[command]);
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(!output.status.success());
    assert!(stderr.contains("unknown command"));
    assert!(!stderr.contains(command));
}

#[test]
fn agent_help_shows_config_options_and_defaults() {
    let output = run_cli(&["agent", "--help"]);
    let stdout = String::from_utf8_lossy(&output.stdout);

    assert!(output.status.success());
    for expected in [
        "--agent-address",
        "MAESTRO_AGENT_ADDRESS",
        "--server-addr",
        "--heartbeat-interval-secs",
        "--poll-interval-secs",
        "--working-dir",
        "127.0.0.1:8080",
        "5",
        "1",
    ] {
        assert!(stdout.contains(expected), "help is missing {expected}");
    }
}

#[test]
fn server_help_shows_scheduler_timeouts_and_defaults() {
    let output = run_cli(&["server", "--help"]);
    let stdout = String::from_utf8_lossy(&output.stdout);

    assert!(output.status.success());
    for expected in [
        "--assignment-timeout-secs",
        "MAESTRO_ASSIGNMENT_TIMEOUT_SECS",
        "30",
        "--scheduler-interval-secs",
        "MAESTRO_SCHEDULER_INTERVAL_SECS",
        "1",
    ] {
        assert!(stdout.contains(expected), "help is missing {expected}");
    }
}

#[test]
fn server_rejects_invalid_scheduler_timeout_environment_values_safely() {
    for (variable, value) in [
        ("MAESTRO_ASSIGNMENT_TIMEOUT_SECS", "not-a-duration"),
        ("MAESTRO_SCHEDULER_INTERVAL_SECS", "not-a-duration"),
    ] {
        let output = run_cli_with_env(&["server"], &[(variable, value)]);
        let stderr = String::from_utf8_lossy(&output.stderr);

        assert!(!output.status.success(), "{variable} was ignored");
        assert!(stderr.contains(&format!("invalid value for {variable}")));
        assert!(!stderr.contains(value));
    }
}

#[test]
fn server_cli_values_override_invalid_environment_values() {
    let db = unique_temp_path();
    let mut command = Command::new(env!("CARGO_BIN_EXE_maestro"));
    command
        .env_clear()
        .env("MAESTRO_STATE_DB", &db)
        .env("MAESTRO_BIND_ADDR", "not-a-socket")
        .env("MAESTRO_ASSIGNMENT_TIMEOUT_SECS", "not-a-duration")
        .env("MAESTRO_SCHEDULER_INTERVAL_SECS", "not-a-duration")
        .args([
            "server",
            "--bind-addr",
            "127.0.0.1:0",
            "--assignment-timeout-secs",
            "2",
            "--scheduler-interval-secs",
            "1",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = command.spawn().expect("server process should start");
    let deadline = Instant::now() + Duration::from_secs(2);

    let stayed_running = loop {
        if child
            .try_wait()
            .expect("server process should be observable")
            .is_some()
        {
            break false;
        }
        if Instant::now() >= deadline {
            break true;
        }
        thread::sleep(Duration::from_millis(10));
    };

    if stayed_running {
        child.kill().expect("test server should be stoppable");
        child.wait().expect("test server should exit after kill");
    } else {
        let output = child
            .wait_with_output()
            .expect("early server exit output should be readable");
        panic!(
            "server exited before CLI overrides were applied: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    std::fs::remove_file(db).unwrap();
    assert!(stayed_running);
}

#[tokio::test]
async fn stop_accepts_server_address_configuration() {
    let response = stop_requested_response();
    let server = StopMockServer::start(StatusCode::ACCEPTED, response).await;
    let address = server.address.to_string();
    let output = tokio::task::spawn_blocking(move || {
        run_cli_owned(vec![
            "stop".into(),
            "--server-addr".into(),
            address,
            SUBMITTED_JOB_ID.into(),
        ])
    })
    .await
    .expect("CLI subprocess should finish");

    assert_eq!(output.status.code(), Some(0));
    assert_eq!(
        server.requests(),
        vec![RecordedStopRequest {
            path: format!("/v1/jobs/{SUBMITTED_JOB_ID}/stop"),
            body: Vec::new(),
        }]
    );

    server.stop().await;
}

#[tokio::test]
async fn submit_positional_command_posts_request_and_prints_job_id() {
    let server = SubmitMockServer::start(StatusCode::CREATED, submitted_job_response()).await;
    let address = server.address.to_string();
    let output = tokio::task::spawn_blocking(move || {
        run_cli_owned(vec![
            "submit".into(),
            "--server-addr".into(),
            address,
            "/bin/echo".into(),
            "--help".into(),
            "hello".into(),
            "two words".into(),
        ])
    })
    .await
    .expect("CLI subprocess should finish");

    assert_eq!(output.status.code(), Some(0));
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        format!("job_id: {SUBMITTED_JOB_ID}\n")
    );
    assert!(output.stderr.is_empty());
    assert_eq!(
        server.requests(),
        vec![json!({
            "command": "/bin/echo",
            "args": ["--help", "hello", "two words"],
            "env": null,
            "working_dir": null
        })]
    );

    server.stop().await;
}

#[tokio::test]
async fn submit_spec_file_prints_json_job_id() {
    let server = SubmitMockServer::start(StatusCode::CREATED, submitted_job_response()).await;
    let spec_path = unique_temp_path();
    let spec_path_text = spec_path.to_string_lossy().into_owned();
    let spec = r#"{"command":"/bin/echo","args":["from file"],"env":{"TOKEN":"private-value"},"working_dir":"/tmp"}"#;
    std::fs::write(&spec_path, spec).expect("spec file should be writable");
    let address = server.address.to_string();
    let output = tokio::task::spawn_blocking(move || {
        run_cli_owned(vec![
            "submit".into(),
            "--server-addr".into(),
            address,
            "--spec".into(),
            spec_path_text,
            "--json".into(),
        ])
    })
    .await
    .expect("CLI subprocess should finish");

    assert_eq!(output.status.code(), Some(0));
    assert_eq!(output.stderr, b"");
    assert_eq!(
        serde_json::from_slice::<Value>(&output.stdout).unwrap(),
        json!({"job_id": SUBMITTED_JOB_ID})
    );
    assert_eq!(
        server.requests(),
        vec![json!({
            "command": "/bin/echo",
            "args": ["from file"],
            "env": {"TOKEN": "private-value"},
            "working_dir": "/tmp"
        })]
    );

    std::fs::remove_file(spec_path).expect("spec file should be removable");
    server.stop().await;
}

#[tokio::test]
async fn submit_api_error_returns_nonzero_and_safe_stderr() {
    let server = SubmitMockServer::start(
        StatusCode::BAD_REQUEST,
        json!({
            "code": "invalid_input",
            "message": "request contains invalid input",
            "details": null
        }),
    )
    .await;
    let address = server.address.to_string();
    let expected_address = address.clone();
    let output = tokio::task::spawn_blocking(move || {
        run_cli_owned(vec![
            "submit".into(),
            "--server-addr".into(),
            address,
            "--".into(),
            "/bin/echo".into(),
        ])
    })
    .await
    .expect("CLI subprocess should finish");
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert_eq!(output.status.code(), Some(2));
    assert!(output.stdout.is_empty());
    assert!(stderr.contains("request contains invalid input"));
    assert!(stderr.contains("invalid_input"));
    assert!(stderr.contains("400"));
    assert!(!stderr.contains(&expected_address));
    assert!(!stderr.contains("http://"));

    server.stop().await;
}

#[test]
fn submit_rejects_invalid_spec_file_without_echoing_input() {
    let spec_path = unique_temp_path();
    let secret = "private-spec-content";
    std::fs::write(&spec_path, format!(r#"{{"command":"{secret}","args":["#))
        .expect("invalid spec file should be writable");
    let path = spec_path.to_string_lossy().into_owned();
    let output = run_cli(&["submit", "--spec", &path]);
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert_eq!(output.status.code(), Some(2));
    assert!(stderr.contains("job specification file is invalid"));
    assert!(!stderr.contains(secret));
    assert!(!stderr.contains(&path));
    std::fs::remove_file(spec_path).expect("spec file should be removable");
}

#[test]
fn submit_rejects_missing_spec_file_without_echoing_path() {
    let spec_path = unique_temp_path();
    let path = spec_path.to_string_lossy().into_owned();
    let output = run_cli(&["submit", "--spec", &path]);
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert_eq!(output.status.code(), Some(2));
    assert!(stderr.contains("could not read job specification file"));
    assert!(!stderr.contains(&path));
}

#[test]
fn submit_rejects_oversized_spec_file_before_http_request() {
    let spec_path = unique_temp_path();
    let spec = format!(r#"{{"command":"echo"}}{}"#, " ".repeat(1024 * 1024 + 1));
    std::fs::write(&spec_path, spec).expect("oversized spec file should be writable");
    let path = spec_path.to_string_lossy().into_owned();
    let output = run_cli(&["submit", "--server-addr", "127.0.0.1:0", "--spec", &path]);
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert_eq!(output.status.code(), Some(2));
    assert!(stderr.contains("job specification file exceeds the 1 MiB limit"));
    assert!(!stderr.contains(&path));
    assert!(!stderr.contains("request to control plane"));
    std::fs::remove_file(spec_path).expect("spec file should be removable");
}

#[test]
fn submit_rejects_non_regular_spec_file_without_echoing_path() {
    let spec_path = unique_temp_path();
    std::fs::create_dir_all(&spec_path).expect("spec directory should be writable");
    let path = spec_path.to_string_lossy().into_owned();
    let output = run_cli(&["submit", "--spec", &path]);
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert_eq!(output.status.code(), Some(2));
    assert!(stderr.contains("job specification must be a regular file"));
    assert!(!stderr.contains(&path));
    std::fs::remove_dir_all(spec_path).expect("spec directory should be removable");
}

#[test]
fn submit_validates_command_before_http_request() {
    let output = run_cli(&["submit", "--server-addr", "127.0.0.1:0", "--", ""]);
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert_eq!(output.status.code(), Some(2));
    assert!(stderr.contains("command must not be empty"));
    assert!(!stderr.contains("request to control plane"));
}

#[test]
fn submit_rejects_spec_with_positional_command() {
    let spec_path = unique_temp_path();
    let path = spec_path.to_string_lossy().into_owned();
    let output = run_cli(&["submit", "--spec", &path, "--", "/bin/true"]);
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert_eq!(output.status.code(), Some(2));
    assert!(stderr.contains("invalid command-line arguments"));
    assert!(!stderr.contains(&path));
}

#[tokio::test]
async fn status_list_prints_human_readable_jobs() {
    let running_job = status_job_response(
        STATUS_JOB_ID,
        "running",
        Some(115),
        Some(status_allocation_response(STATUS_JOB_ID, "running")),
    );
    let pending_job = status_job_response(STATUS_PENDING_JOB_ID, "pending", None, None);
    let response = json!({"items": [running_job, pending_job]});
    let server = StatusMockServer::start(StatusCode::OK, response).await;
    let address = server.address.to_string();
    let output = tokio::task::spawn_blocking(move || {
        run_cli_owned(vec!["status".into(), "--server-addr".into(), address])
    })
    .await
    .expect("CLI subprocess should finish");
    let stdout = String::from_utf8_lossy(&output.stdout);

    assert_eq!(output.status.code(), Some(0));
    assert!(output.stderr.is_empty());
    assert!(stdout.contains("jobs: 2"));
    assert!(stdout.contains(&format!("job_id: {STATUS_JOB_ID}")));
    assert!(stdout.contains(&format!("job_id: {STATUS_PENDING_JOB_ID}")));
    assert!(stdout.contains("status: running"));
    assert!(stdout.contains("status: pending"));
    assert!(stdout.contains("submitted_at_ms: 100"));
    assert!(stdout.contains("updated_at_ms: 120"));
    assert!(stdout.contains("started_at_ms: 115"));
    assert!(stdout.contains("allocation_id: 550e8400-e29b-41d4-a716-446655440002"));
    assert!(stdout.contains("allocation_status: running"));
    assert!(stdout.contains("agent_id: 550e8400-e29b-41d4-a716-446655440001"));
    assert!(stdout.contains("assigned_at_ms: 110"));
    assert!(stdout.contains("allocation_started_at_ms: 115"));
    assert!(stdout.contains("allocation: none"));
    assert!(!stdout.contains("private-argument"));
    assert!(!stdout.contains("TOKEN"));
    assert_eq!(server.requests(), vec!["GET /v1/jobs"]);

    server.stop().await;
}

#[tokio::test]
async fn status_single_job_prints_human_readable_fields() {
    let response = status_job_response(
        STATUS_JOB_ID,
        "running",
        Some(115),
        Some(status_allocation_response(STATUS_JOB_ID, "running")),
    );
    let server = StatusMockServer::start(StatusCode::OK, response).await;
    let address = server.address.to_string();
    let output = tokio::task::spawn_blocking(move || {
        run_cli_owned(vec![
            "status".into(),
            "--server-addr".into(),
            address,
            STATUS_JOB_ID.into(),
        ])
    })
    .await
    .expect("CLI subprocess should finish");
    let stdout = String::from_utf8_lossy(&output.stdout);

    assert_eq!(output.status.code(), Some(0));
    assert!(output.stderr.is_empty());
    assert!(stdout.contains(&format!("job_id: {STATUS_JOB_ID}")));
    assert!(stdout.contains("status: running"));
    assert!(stdout.contains("submitted_at_ms: 100"));
    assert!(stdout.contains("updated_at_ms: 120"));
    assert!(stdout.contains("started_at_ms: 115"));
    assert!(stdout.contains("finished_at_ms: -"));
    assert!(stdout.contains("allocation_status: running"));
    assert!(stdout.contains("allocation_finished_at_ms: -"));
    assert!(!stdout.contains("private-argument"));
    assert_eq!(
        server.requests(),
        vec![format!("GET /v1/jobs/{STATUS_JOB_ID}")]
    );

    server.stop().await;
}

#[tokio::test]
async fn status_single_job_prints_json_response() {
    let response = status_job_response(
        STATUS_JOB_ID,
        "running",
        Some(115),
        Some(status_allocation_response(STATUS_JOB_ID, "running")),
    );
    let server = StatusMockServer::start(StatusCode::OK, response.clone()).await;
    let address = server.address.to_string();
    let output = tokio::task::spawn_blocking(move || {
        run_cli_owned(vec![
            "status".into(),
            "--server-addr".into(),
            address,
            STATUS_JOB_ID.into(),
            "--json".into(),
        ])
    })
    .await
    .expect("CLI subprocess should finish");

    assert_eq!(output.status.code(), Some(0));
    assert!(output.stderr.is_empty());
    assert_eq!(
        serde_json::from_slice::<Value>(&output.stdout).unwrap(),
        response
    );
    assert!(!String::from_utf8_lossy(&output.stdout).contains("private-env-value"));
    assert_eq!(
        server.requests(),
        vec![format!("GET /v1/jobs/{STATUS_JOB_ID}")]
    );

    server.stop().await;
}

#[tokio::test]
async fn status_list_prints_json_response() {
    let response = json!({
        "items": [
            status_job_response(
                STATUS_JOB_ID,
                "running",
                Some(115),
                Some(status_allocation_response(STATUS_JOB_ID, "running")),
            ),
            status_job_response(STATUS_PENDING_JOB_ID, "pending", None, None),
        ]
    });
    let server = StatusMockServer::start(StatusCode::OK, response.clone()).await;
    let address = server.address.to_string();
    let output = tokio::task::spawn_blocking(move || {
        run_cli_owned(vec![
            "status".into(),
            "--server-addr".into(),
            address,
            "--json".into(),
        ])
    })
    .await
    .expect("CLI subprocess should finish");

    assert_eq!(output.status.code(), Some(0));
    assert!(output.stderr.is_empty());
    assert_eq!(
        serde_json::from_slice::<Value>(&output.stdout).unwrap(),
        response
    );
    assert_eq!(server.requests(), vec!["GET /v1/jobs"]);

    server.stop().await;
}

#[tokio::test]
async fn status_empty_list_prints_clear_human_message() {
    let server = StatusMockServer::start(StatusCode::OK, json!({"items": []})).await;
    let address = server.address.to_string();
    let output = tokio::task::spawn_blocking(move || {
        run_cli_owned(vec!["status".into(), "--server-addr".into(), address])
    })
    .await
    .expect("CLI subprocess should finish");

    assert_eq!(output.status.code(), Some(0));
    assert_eq!(output.stdout, b"no jobs found\n");
    assert!(output.stderr.is_empty());
    assert_eq!(server.requests(), vec!["GET /v1/jobs"]);

    server.stop().await;
}

#[test]
fn status_rejects_invalid_job_id_without_echoing_input() {
    let invalid_id = "not-a-uuid-secret";
    let output = run_cli(&["status", "--server-addr", "127.0.0.1:0", invalid_id]);
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert_eq!(output.status.code(), Some(2));
    assert!(stderr.contains("job ID must be a valid UUID"));
    assert!(!stderr.contains(invalid_id));
    assert!(!stderr.contains("request to control plane"));
}

#[tokio::test]
async fn status_not_found_returns_nonzero_and_safe_stderr() {
    let server = StatusMockServer::start(
        StatusCode::NOT_FOUND,
        json!({
            "code": "not_found",
            "message": "job was not found",
            "details": null
        }),
    )
    .await;
    let address = server.address.to_string();
    let expected_address = address.clone();
    let output = tokio::task::spawn_blocking(move || {
        run_cli_owned(vec![
            "status".into(),
            "--server-addr".into(),
            address,
            STATUS_JOB_ID.into(),
        ])
    })
    .await
    .expect("CLI subprocess should finish");
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert_eq!(output.status.code(), Some(2));
    assert!(output.stdout.is_empty());
    assert!(stderr.contains("job was not found"));
    assert!(stderr.contains("not_found"));
    assert!(stderr.contains("404"));
    assert!(!stderr.contains(&expected_address));
    assert!(!stderr.contains("http://"));
    assert_eq!(
        server.requests(),
        vec![format!("GET /v1/jobs/{STATUS_JOB_ID}")]
    );

    server.stop().await;
}

#[tokio::test]
async fn stop_requested_response_is_human_readable() {
    let server = StopMockServer::start(StatusCode::ACCEPTED, stop_requested_response()).await;
    let address = server.address.to_string();
    let output = tokio::task::spawn_blocking(move || {
        run_cli_owned(vec![
            "stop".into(),
            "--server-addr".into(),
            address,
            SUBMITTED_JOB_ID.into(),
        ])
    })
    .await
    .expect("CLI subprocess should finish");

    assert_eq!(output.status.code(), Some(0));
    assert!(output.stderr.is_empty());
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        format!(
            "stop: requested\njob_id: {SUBMITTED_JOB_ID}\nallocation_id: 550e8400-e29b-41d4-a716-446655440002\nagent_id: 550e8400-e29b-41d4-a716-446655440001\njob_status: not included; run `maestro status {SUBMITTED_JOB_ID}` to check\n"
        )
    );
    assert_eq!(
        server.requests(),
        vec![RecordedStopRequest {
            path: format!("/v1/jobs/{SUBMITTED_JOB_ID}/stop"),
            body: Vec::new(),
        }]
    );

    server.stop().await;
}

#[tokio::test]
async fn stop_completed_response_shows_status() {
    let server = StopMockServer::start(StatusCode::OK, stop_completed_response()).await;
    let address = server.address.to_string();
    let output = tokio::task::spawn_blocking(move || {
        run_cli_owned(vec![
            "stop".into(),
            "--server-addr".into(),
            address,
            SUBMITTED_JOB_ID.into(),
        ])
    })
    .await
    .expect("CLI subprocess should finish");

    assert_eq!(output.status.code(), Some(0));
    assert!(output.stderr.is_empty());
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        format!("stop: completed\njob_id: {SUBMITTED_JOB_ID}\nstatus: stopped\n")
    );
    assert_eq!(
        server.requests(),
        vec![RecordedStopRequest {
            path: format!("/v1/jobs/{SUBMITTED_JOB_ID}/stop"),
            body: Vec::new(),
        }]
    );

    server.stop().await;
}

#[tokio::test]
async fn stop_requested_response_can_be_json() {
    let response = stop_requested_response();
    let server = StopMockServer::start(StatusCode::ACCEPTED, response.clone()).await;
    let address = server.address.to_string();
    let output = tokio::task::spawn_blocking(move || {
        run_cli_owned(vec![
            "stop".into(),
            "--server-addr".into(),
            address,
            SUBMITTED_JOB_ID.into(),
            "--json".into(),
        ])
    })
    .await
    .expect("CLI subprocess should finish");

    assert_eq!(output.status.code(), Some(0));
    assert!(output.stderr.is_empty());
    assert_eq!(
        serde_json::from_slice::<Value>(&output.stdout).unwrap(),
        response
    );
    assert_eq!(
        server.requests(),
        vec![RecordedStopRequest {
            path: format!("/v1/jobs/{SUBMITTED_JOB_ID}/stop"),
            body: Vec::new(),
        }]
    );

    server.stop().await;
}

#[tokio::test]
async fn stop_completed_response_can_be_json() {
    let response = stop_completed_response();
    let server = StopMockServer::start(StatusCode::OK, response.clone()).await;
    let address = server.address.to_string();
    let output = tokio::task::spawn_blocking(move || {
        run_cli_owned(vec![
            "stop".into(),
            "--server-addr".into(),
            address,
            SUBMITTED_JOB_ID.into(),
            "--json".into(),
        ])
    })
    .await
    .expect("CLI subprocess should finish");

    assert_eq!(output.status.code(), Some(0));
    assert!(output.stderr.is_empty());
    assert_eq!(
        serde_json::from_slice::<Value>(&output.stdout).unwrap(),
        response
    );
    assert_eq!(
        server.requests(),
        vec![RecordedStopRequest {
            path: format!("/v1/jobs/{SUBMITTED_JOB_ID}/stop"),
            body: Vec::new(),
        }]
    );

    server.stop().await;
}

#[tokio::test]
async fn stop_rejects_invalid_job_id_before_http() {
    let server = StopMockServer::start(StatusCode::ACCEPTED, stop_requested_response()).await;
    let address = server.address.to_string();
    let invalid_id = "not-a-uuid-secret";
    let output = tokio::task::spawn_blocking(move || {
        run_cli_owned(vec![
            "stop".into(),
            "--server-addr".into(),
            address,
            invalid_id.into(),
        ])
    })
    .await
    .expect("CLI subprocess should finish");
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert_eq!(output.status.code(), Some(2));
    assert!(output.stdout.is_empty());
    assert!(stderr.contains("job ID must be a valid UUID"));
    assert!(!stderr.contains("not-a-uuid-secret"));
    assert!(server.requests().is_empty());

    server.stop().await;
}

#[tokio::test]
async fn stop_terminal_conflict_is_not_reported_as_success() {
    let server = StopMockServer::start(
        StatusCode::CONFLICT,
        json!({
            "code": "conflict",
            "message": "job is already terminal",
            "details": null
        }),
    )
    .await;
    let address = server.address.to_string();
    let output = tokio::task::spawn_blocking(move || {
        run_cli_owned(vec![
            "stop".into(),
            "--server-addr".into(),
            address,
            SUBMITTED_JOB_ID.into(),
        ])
    })
    .await
    .expect("CLI subprocess should finish");
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert_eq!(output.status.code(), Some(2));
    assert!(output.stdout.is_empty());
    assert!(stderr.contains("job is already terminal"));
    assert!(stderr.contains("conflict"));
    assert!(stderr.contains("409"));
    assert!(!stderr.contains("http://"));
    assert_eq!(
        server.requests(),
        vec![RecordedStopRequest {
            path: format!("/v1/jobs/{SUBMITTED_JOB_ID}/stop"),
            body: Vec::new(),
        }]
    );

    server.stop().await;
}

#[test]
fn stop_requires_a_job_id() {
    let output = run_cli(&["stop"]);
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert_eq!(output.status.code(), Some(2));
    assert!(stderr.contains("invalid command-line arguments"));
}

#[tokio::test]
async fn environment_values_are_used_and_cli_values_take_precedence() {
    let invalid_environment = [("MAESTRO_SERVER_ADDR", "not-a-socket")];
    let output = run_cli_with_env(&["status"], &invalid_environment);
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(!output.status.success());
    assert!(stderr.contains("invalid value for MAESTRO_SERVER_ADDR"));
    assert!(!stderr.contains("not-a-socket"));

    let server = StatusMockServer::start(StatusCode::OK, json!({"items": []})).await;
    let address = server.address.to_string();
    let output = tokio::task::spawn_blocking(move || {
        run_cli_with_env(&["status", "--server-addr", &address], &invalid_environment)
    })
    .await
    .expect("CLI subprocess should finish");
    assert!(
        output.status.success(),
        "status command failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(server.requests(), vec!["GET /v1/jobs"]);
    server.stop().await;
}

#[test]
fn rejects_zero_intervals_and_invalid_socket_addresses() {
    let zero_interval = run_cli(&["agent", "--heartbeat-interval-secs", "0"]);
    let zero_interval_error = String::from_utf8_lossy(&zero_interval.stderr);
    assert!(!zero_interval.status.success());
    assert!(zero_interval_error.contains("invalid configuration value"));

    let invalid_address = run_cli(&["server", "--bind-addr", "not-a-socket"]);
    let invalid_address_error = String::from_utf8_lossy(&invalid_address.stderr);
    assert!(!invalid_address.status.success());
    assert!(invalid_address_error.contains("invalid configuration value"));
    assert!(!invalid_address_error.contains("not-a-socket"));
}

#[test]
fn creates_a_missing_agent_working_directory() {
    let working_dir = unique_temp_path();
    let path = working_dir.to_string_lossy().into_owned();
    let output = run_cli(&[
        "agent",
        "--server-addr",
        "127.0.0.1:0",
        "--working-dir",
        &path,
    ]);
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(!output.status.success());
    assert!(stderr.contains("agent startup failed"));
    assert!(working_dir.is_dir());
    std::fs::remove_dir_all(working_dir).expect("test directory should be removable");
}

#[test]
fn rejects_a_file_as_agent_working_directory_without_echoing_its_path() {
    let file_path = unique_temp_path();
    std::fs::write(&file_path, "test").expect("test file should be writable");
    let path = file_path.to_string_lossy().into_owned();
    let output = run_cli(&["agent", "--working-dir", &path]);
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(!output.status.success());
    assert!(stderr.contains("agent working directory must be a directory"));
    assert!(!stderr.contains(&path));
    std::fs::remove_file(file_path).expect("test file should be removable");
}

#[test]
fn server_database_failure_is_redacted_before_bind() {
    let missing = unique_temp_path().join("private-db-path.db");
    let occupied = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let output = run_cli(&[
        "server",
        "--bind-addr",
        &occupied.local_addr().unwrap().to_string(),
        "--state-db",
        missing.to_str().unwrap(),
    ]);
    assert!(!output.status.success());
    let log = String::from_utf8_lossy(&output.stderr);
    assert!(log.contains("SQLite storage operation failed"));
    assert!(!log.contains("private-db-path"));
    assert!(!log.contains("server_started"));
}

#[tokio::test]
async fn incompatible_schema_stops_startup_before_bind_without_exposing_details() {
    use sqlx::{Connection, SqliteConnection, sqlite::SqliteConnectOptions};

    let path = std::env::temp_dir().join(format!("maestro-migration-{}.db", uuid::Uuid::new_v4()));
    let options = SqliteConnectOptions::new()
        .filename(&path)
        .create_if_missing(true);
    let mut db = SqliteConnection::connect_with(&options).await.unwrap();
    // A pre-existing jobs table conflicts with the initial migration.
    sqlx::query("CREATE TABLE jobs (sentinel INTEGER NOT NULL)")
        .execute(&mut db)
        .await
        .unwrap();
    sqlx::query("INSERT INTO jobs VALUES (42)")
        .execute(&mut db)
        .await
        .unwrap();
    db.close().await.unwrap();

    let occupied = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let output = run_cli(&[
        "server",
        "--bind-addr",
        &occupied.local_addr().unwrap().to_string(),
        "--state-db",
        path.to_str().unwrap(),
    ]);
    assert!(!output.status.success());
    let log = String::from_utf8_lossy(&output.stderr);
    assert!(log.contains("SQLite storage operation failed (migration)"));
    assert!(!log.contains(path.file_name().unwrap().to_str().unwrap()));
    assert!(!log.contains("already exists"));
    assert!(!log.contains("server_started"));

    let mut db = SqliteConnection::connect_with(&options).await.unwrap();
    let values: Vec<i64> = sqlx::query_scalar("SELECT sentinel FROM jobs")
        .fetch_all(&mut db)
        .await
        .unwrap();
    assert_eq!(values, [42]);
    db.close().await.unwrap();
    std::fs::remove_file(path).unwrap();
}
