use super::*;
use crate::transport::v1::ProcessResultV1;
use crate::worker::{client::AgentHttpClient, executor::Executor};
use crate::{
    domain::{AllocationId, Timestamp},
    transport::v1::AssignmentResponse,
};
use axum::{
    Json, Router,
    extract::State,
    routing::{get, post},
};
use serde_json::{Value, json};
use std::{collections::VecDeque, path::PathBuf, sync::Arc, time::Duration};
use tokio::sync::{Mutex, Notify, oneshot};

const AGENT: &str = "550e8400-e29b-41d4-a716-446655440001";
const JOB: &str = "550e8400-e29b-41d4-a716-446655440000";
const ALLOCATION: &str = "550e8400-e29b-41d4-a716-446655440002";

struct TempDir(PathBuf);
impl TempDir {
    fn new() -> Self {
        let p = std::env::temp_dir().join(format!("maestro-m67-{}", AllocationId::new()));
        std::fs::create_dir(&p).unwrap();
        Self(p)
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[derive(Default)]
struct Recorder {
    events: Mutex<Vec<Value>>,
    replies: Mutex<VecDeque<u16>>,
    duplicate: bool,
    notified: Notify,
    stops: Mutex<VecDeque<Value>>,
    polls: Mutex<usize>,
    poll_notification: Notify,
    stalled_stop: Mutex<Option<Arc<Notify>>>,
}
struct Server {
    state: Arc<Recorder>,
    client: AgentHttpClient,
    stop: oneshot::Sender<()>,
    task: tokio::task::JoinHandle<()>,
}
impl Server {
    async fn new(replies: &[u16]) -> Self {
        Self::with_outcome(replies, false).await
    }
    async fn with_outcome(replies: &[u16], duplicate: bool) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let state = Arc::new(Recorder {
            duplicate,
            ..Default::default()
        });
        state.replies.lock().await.extend(replies);
        let client =
            AgentHttpClient::new(listener.local_addr().unwrap(), Duration::from_millis(150))
                .unwrap();
        let router = Router::new()
            .route("/v1/allocations/{id}/events", post(record))
            .route(
                "/v1/agents/{agent}/allocations/{allocation}/stop",
                get(poll_stop),
            )
            .with_state(state.clone());
        let (stop, rx) = oneshot::channel();
        let task = tokio::spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(async {
                    let _ = rx.await;
                })
                .await
                .unwrap();
        });
        Self {
            state,
            client,
            stop,
            task,
        }
    }
    async fn events(&self, n: usize) -> Vec<Value> {
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let notified = self.state.notified.notified();
                let events = self.state.events.lock().await.clone();
                if events.len() >= n {
                    return events;
                }
                notified.await;
            }
        })
        .await
        .unwrap()
    }
    async fn close(self) {
        self.stop.send(()).unwrap();
        self.task.await.unwrap();
    }
}
async fn poll_stop(State(state): State<Arc<Recorder>>) -> axum::response::Response {
    use axum::response::IntoResponse;
    let reply = state.stops.lock().await.pop_front();
    let stalled = state.stalled_stop.lock().await.clone();
    *state.polls.lock().await += 1;
    state.poll_notification.notify_one();
    if let Some(release) = stalled {
        release.notified().await;
    }
    match reply {
        Some(value) => Json(value).into_response(),
        None => axum::http::StatusCode::NO_CONTENT.into_response(),
    }
}
async fn await_polls(server: &Server, count: usize) {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let notified = server.state.poll_notification.notified();
            if *server.state.polls.lock().await >= count {
                break;
            }
            notified.await;
        }
    })
    .await
    .unwrap();
}
fn stop_command() -> Value {
    json!({"job_id":JOB,"agent_id":AGENT,"allocation_id":ALLOCATION})
}

async fn record(
    State(state): State<Arc<Recorder>>,
    Json(body): Json<Value>,
) -> (axum::http::StatusCode, Json<Value>) {
    state.events.lock().await.push(body);
    state.notified.notify_one();
    let status = state.replies.lock().await.pop_front().unwrap_or(200);
    if status == 0 {
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    (
        axum::http::StatusCode::from_u16(if status == 0 { 200 } else { status }).unwrap(),
        Json(if status == 200 || status == 0 {
            json!({"outcome":if state.duplicate {"duplicate"} else {"applied"}})
        } else {
            json!({"code":"conflict","message":"private-server-error"})
        }),
    )
}
fn assignment(dir: &TempDir, mode: &str, code: i32) -> AssignmentResponse {
    let exe = std::env::current_exe()
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    let args = vec![
        "--exact",
        "worker::lifecycle::tests::process_fixture",
        "--ignored",
        "--nocapture",
    ];
    let env = json!({"MAESTRO_M67_MODE":mode,"MAESTRO_M67_CODE":code.to_string(),"MAESTRO_M67_READY":dir.0.join("ready").to_str().unwrap(),"MAESTRO_M67_RELEASE":dir.0.join("release").to_str().unwrap()});
    serde_json::from_value(json!({
        "job":{"id":JOB,"spec":{"command":exe,"args":args,"env_keys":["MAESTRO_M67_CODE","MAESTRO_M67_MODE","MAESTRO_M67_READY","MAESTRO_M67_RELEASE"],"working_dir":null},"status":"assigned","submitted_at":90,"updated_at":100,"started_at":null,"finished_at":null,"terminal_result":null},
        "allocation":{"id":ALLOCATION,"job_id":JOB,"agent_id":AGENT,"status":"assigned","attempt":1,"assigned_at":100,"started_at":null,"finished_at":null},
        "execution":{"command":exe,"args":args,"env":env,"working_dir":null},"server_time":120
    })).unwrap()
}
#[test]
#[ignore = "child fixture; explicitly executed by lifecycle tests"]
fn process_fixture() {
    let mode = std::env::var("MAESTRO_M67_MODE").unwrap();
    if mode == "wait" || mode == "hold" {
        if mode == "wait" {
            // More than a pipe can buffer: reaching ready proves the parent is
            // driving wait/drain, which happens only after accepting started ack.
            use std::io::Write;
            let chunk = [b'o'; 8192];
            let mut stdout = std::io::stdout().lock();
            for _ in 0..256 {
                stdout.write_all(&chunk).unwrap();
            }
            stdout.flush().unwrap();
            drop(stdout);
        }
        let ready = PathBuf::from(std::env::var_os("MAESTRO_M67_READY").unwrap());
        let staging = ready.with_extension("pid-tmp");
        // Publish the complete PID before a reader can observe readiness.
        std::fs::write(&staging, std::process::id().to_string()).unwrap();
        std::fs::rename(staging, &ready).unwrap();
        let release = PathBuf::from(std::env::var_os("MAESTRO_M67_RELEASE").unwrap());
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        // If teardown removes the directory before we see release, exit anyway.
        while ready.is_file() && !release.exists() {
            assert!(
                std::time::Instant::now() < deadline,
                "fixture release timed out"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    std::process::exit(std::env::var("MAESTRO_M67_CODE").unwrap().parse().unwrap());
}
async fn run(runner: &mut LifecycleRunner, client: &AgentHttpClient, a: AssignmentResponse) {
    tokio::time::timeout(Duration::from_secs(3), runner.handle(client, a))
        .await
        .unwrap()
        .unwrap();
}
#[tokio::test]
async fn reports_started_then_real_zero_or_nonzero_exit_once() {
    for code in [0, 7] {
        let dir = TempDir::new();
        let server = Server::new(&[]).await;
        let mut runner =
            LifecycleRunner::new(Executor::new(&dir.0).unwrap(), Duration::from_millis(5));
        run(&mut runner, &server.client, assignment(&dir, "exit", code)).await;
        runner.shutdown(&server.client).await.unwrap();
        let events = server.events(2).await;
        assert_eq!(events.len(), 2);
        assert_eq!(events[0]["type"], "started");
        assert_eq!(
            events[1]["result"],
            json!({"type":"exited","exit_code":code})
        );
        assert_eq!(events[0]["job_id"], JOB);
        assert_eq!(events[1]["agent_id"], AGENT);
        assert!(
            events[1]["occurred_at"].as_u64().unwrap()
                >= events[0]["occurred_at"].as_u64().unwrap()
        );
        assert!(events[0]["occurred_at"].as_u64().unwrap() >= 120);
        assert!(
            !serde_json::to_string(&events)
                .unwrap()
                .contains("MAESTRO_M67")
        );
        server.close().await;
    }
}
#[tokio::test]
async fn spawn_failure_reports_only_finished_without_started() {
    let dir = TempDir::new();
    let server = Server::new(&[]).await;
    let mut a = assignment(&dir, "exit", 0);
    let missing = dir.0.join("missing").to_str().unwrap().to_owned();
    a.job.spec.command = missing.clone();
    let Some(crate::transport::v1::ExecutionSpec::Legacy(process)) = &mut a.execution else {
        panic!("expected process fixture")
    };
    process.command = missing;
    let mut runner = LifecycleRunner::new(Executor::new(&dir.0).unwrap(), Duration::from_millis(5));
    run(&mut runner, &server.client, a).await;
    runner.shutdown(&server.client).await.unwrap();
    let events = server.events(1).await;
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["type"], "finished");
    assert_eq!(events[0]["result"], json!({"type":"spawn_failed"}));
    server.close().await;
}
#[tokio::test]
async fn shutdown_during_running_child_reaps_and_reports_stopped_once() {
    let dir = TempDir::new();
    let server = Server::new(&[]).await;
    let mut runner = LifecycleRunner::new(Executor::new(&dir.0).unwrap(), Duration::from_millis(5));
    let a = assignment(&dir, "wait", 0);
    {
        let handling = runner.handle(&server.client, a);
        tokio::pin!(handling);
        tokio::select! {r=&mut handling=>panic!("unexpected completion {r:?}"),()=async {server.events(1).await;while !dir.0.join("ready").exists(){tokio::task::yield_now().await;}}=>{}}
    }
    runner.shutdown(&server.client).await.unwrap();
    runner.shutdown(&server.client).await.unwrap();
    assert!(runner.active.is_none());
    let events = server.events(2).await;
    assert_eq!(events.len(), 2);
    assert_eq!(events[1]["type"], "stopped");
    assert_eq!(events[1]["reason"], "agent_shutdown");
    server.close().await;
}
#[tokio::test]
async fn rejected_or_ambiguous_start_reaps_child_and_holds_slot_without_terminal() {
    for status in [409, 0] {
        let dir = TempDir::new();
        let server = Server::new(&[status]).await;
        let mut runner =
            LifecycleRunner::new(Executor::new(&dir.0).unwrap(), Duration::from_millis(5));
        assert!(
            tokio::time::timeout(
                Duration::from_millis(350),
                runner.handle(&server.client, assignment(&dir, "wait", 0))
            )
            .await
            .is_err()
        );
        assert!(runner.active.as_ref().unwrap().runtime.is_none());
        runner.shutdown(&server.client).await.unwrap();
        assert_eq!(server.events(1).await.len(), 1);
        server.close().await;
    }
}
#[tokio::test]
async fn ambiguous_terminal_does_not_free_slot_or_send_competing_stop() {
    let dir = TempDir::new();
    let server = Server::new(&[200, 0]).await;
    let mut runner = LifecycleRunner::new(Executor::new(&dir.0).unwrap(), Duration::from_millis(5));
    assert!(
        tokio::time::timeout(
            Duration::from_millis(350),
            runner.handle(&server.client, assignment(&dir, "exit", 0))
        )
        .await
        .is_err()
    );
    assert!(runner.active.as_ref().unwrap().terminal_attempted);
    runner.shutdown(&server.client).await.unwrap();
    assert_eq!(server.events(2).await.len(), 2);
    server.close().await;
}
#[tokio::test]
async fn missing_or_inconsistent_execution_never_launches_or_reports() {
    for case in 0..3 {
        let dir = TempDir::new();
        let server = Server::new(&[]).await;
        let mut runner =
            LifecycleRunner::new(Executor::new(&dir.0).unwrap(), Duration::from_millis(5));
        let mut a = assignment(&dir, "wait", 0);
        match case {
            0 => a.execution = None,
            1 => a.server_time = None,
            _ => a.job.spec.args.push("private-mismatch".into()),
        }
        assert!(
            tokio::time::timeout(Duration::from_millis(20), runner.handle(&server.client, a))
                .await
                .is_err()
        );
        runner.shutdown(&server.client).await.unwrap();
        assert!(!dir.0.join("ready").exists());
        assert!(server.state.events.lock().await.is_empty());
        server.close().await;
    }
}
#[tokio::test]
async fn event_clock_uses_server_anchor_and_saturates_without_wall_clock() {
    let clock = EventClock::new(Timestamp::from_unix_millis(u64::MAX));
    tokio::task::yield_now().await;
    assert_eq!(clock.now(), Timestamp::from_unix_millis(u64::MAX));
    let clock = EventClock::new(Timestamp::from_unix_millis(500));
    let first = clock.now();
    assert!(first >= Timestamp::from_unix_millis(500));
    assert!(clock.now() >= first);
}
#[cfg(unix)]
#[test]
fn signal_outcome_is_failure_without_fabricated_exit_code() {
    use std::os::unix::process::ExitStatusExt;
    assert_eq!(
        process_result(std::process::ExitStatus::from_raw(9)),
        ProcessResultV1::ExecutionFailed {}
    );
}

#[tokio::test]
async fn cancellation_during_start_or_terminal_http_does_not_emit_second_terminal() {
    for during_start in [true, false] {
        let dir = TempDir::new();
        let replies = if during_start { vec![0] } else { vec![200, 0] };
        let server = Server::new(&replies).await;
        let mut runner =
            LifecycleRunner::new(Executor::new(&dir.0).unwrap(), Duration::from_millis(5));
        let expected = if during_start { 1 } else { 2 };
        {
            let future = runner.handle(
                &server.client,
                assignment(&dir, if during_start { "wait" } else { "exit" }, 0),
            );
            tokio::pin!(future);
            tokio::select! {r=&mut future=>panic!("completed before cancellation: {r:?}"),_=server.events(expected)=>{}}
        }
        runner.shutdown(&server.client).await.unwrap();
        assert!(runner.active.is_none());
        assert_eq!(server.events(expected).await.len(), expected);
        server.close().await;
    }
}

#[tokio::test]
async fn requested_stop_terminates_child_and_reports_only_user_requested() {
    let dir = TempDir::new();
    let server = Server::new(&[]).await;
    server.state.stops.lock().await.push_back(stop_command());
    let mut runner = LifecycleRunner::new(Executor::new(&dir.0).unwrap(), Duration::from_millis(5));
    run(&mut runner, &server.client, assignment(&dir, "wait", 0)).await;
    runner.shutdown(&server.client).await.unwrap();
    let events = server.events(2).await;
    assert_eq!(events.len(), 2);
    assert_eq!(events[1]["type"], "stopped");
    assert_eq!(events[1]["reason"], "user_requested");
    server.close().await;
}
#[tokio::test]
async fn mismatched_stop_ids_are_ignored_and_child_finishes_with_real_result() {
    let dir = TempDir::new();
    let server = Server::new(&[]).await;
    for field in ["job_id", "allocation_id", "agent_id"] {
        let mut value = stop_command();
        value[field] = json!(AllocationId::new());
        server.state.stops.lock().await.push_back(value);
    }
    let mut runner = LifecycleRunner::new(Executor::new(&dir.0).unwrap(), Duration::from_millis(5));
    {
        let handling = runner.handle(&server.client, assignment(&dir, "wait", 0));
        tokio::pin!(handling);
        tokio::select! {result=&mut handling=>panic!("foreign command terminated child: {result:?}"),()=await_polls(&server,3)=>{}}
        std::fs::write(dir.0.join("release"), "release").unwrap();
        tokio::time::timeout(Duration::from_secs(3), &mut handling)
            .await
            .unwrap()
            .unwrap();
    }
    let events = server.events(2).await;
    assert_eq!(events.len(), 2);
    assert_eq!(events[1]["result"], json!({"type":"exited","exit_code":0}));
    server.close().await;
}
#[tokio::test]
async fn shutdown_preserves_user_reason_after_cancelled_stop_cleanup() {
    let dir = TempDir::new();
    let server = Server::new(&[]).await;
    let mut runner = LifecycleRunner::new(Executor::new(&dir.0).unwrap(), Duration::from_millis(5));
    {
        let handling = runner.handle(&server.client, assignment(&dir, "wait", 0));
        tokio::pin!(handling);
        tokio::select! {r=&mut handling=>panic!("unexpected {r:?}"),()=async {while !dir.0.join("ready").exists(){tokio::task::yield_now().await;}}=>{}}
    }
    // Represents the persistent latch immediately before cleanup's first await.
    runner.active.as_mut().unwrap().stop_reason = Some(StopReasonV1::UserRequested);
    runner.shutdown(&server.client).await.unwrap();
    let events = server.events(2).await;
    assert_eq!(events[1]["reason"], "user_requested");
    server.close().await;
}

#[tokio::test]
async fn stalled_stop_http_does_not_block_drain_or_natural_completion() {
    let dir = TempDir::new();
    let server = Server::new(&[]).await;
    let release = Arc::new(Notify::new());
    *server.state.stalled_stop.lock().await = Some(release.clone());
    let mut runner = LifecycleRunner::new(Executor::new(&dir.0).unwrap(), Duration::from_millis(5));
    {
        let handling = runner.handle(&server.client, assignment(&dir, "wait", 0));
        tokio::pin!(handling);
        tokio::select! {r=&mut handling=>panic!("early completion {r:?}"),()=await_polls(&server,1)=>{}}
        std::fs::write(dir.0.join("release"), "release").unwrap();
        let result = tokio::time::timeout(Duration::from_secs(2), &mut handling).await;
        release.notify_one();
        result.unwrap().unwrap();
    }
    assert_eq!(
        server.events(2).await[1]["result"],
        json!({"type":"exited","exit_code":0})
    );
    server.close().await;
}
#[tokio::test]
async fn exited_child_with_held_pipe_keeps_exit_result_when_stop_arrives() {
    use std::process::Stdio;
    let dir = TempDir::new();
    let holder_dir = TempDir::new();
    let server = Server::new(&[]).await;
    server.state.stops.lock().await.push_back(stop_command());
    let executor = Executor::new(&dir.0).unwrap();
    let mut process = executor
        .spawn(
            &assignment(&dir, "exit", 0)
                .execution
                .unwrap()
                .into_job_spec()
                .unwrap(),
        )
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        while process.try_wait().unwrap().is_none() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let spec = assignment(&holder_dir, "hold", 0)
        .execution
        .unwrap()
        .into_job_spec()
        .unwrap();
    let mut holder = tokio::process::Command::new(spec.command().unwrap())
        .args(spec.args())
        .envs(spec.env().unwrap())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    crate::worker::executor::test_support::replace_stdout(
        &mut process,
        holder.stdout.take().unwrap(),
    );
    let result = tokio::time::timeout(
        Duration::from_secs(3),
        wait_or_stop(
            &mut process,
            &server.client,
            JOB.parse().unwrap(),
            ALLOCATION.parse().unwrap(),
            AGENT.parse().unwrap(),
            Duration::from_millis(5),
        ),
    )
    .await;
    std::fs::write(holder_dir.0.join("release"), "release").unwrap();
    holder.wait().await.unwrap();
    assert!(matches!(result.unwrap(),WaitOutcome::Completed(Ok(status)) if status.code()==Some(0)));
    assert!(process.stdout().drain_timed_out());
    assert!(process.id().is_none());
    server.close().await;
}

#[cfg(unix)]
mod containers {
    use super::*;
    use crate::worker::docker::tests::Engine;

    const ERROR: &str = r#"{"message":"private"}"#;

    fn container(dir: &TempDir) -> AssignmentResponse {
        let mut a = assignment(dir, "exit", 0);
        let data: crate::transport::v1::ExecutionSpec =
            serde_json::from_value(json!({"type":"container","image":"demo"})).unwrap();
        a.job.spec = JobSpecResponse::from(&data.clone().into_job_spec().unwrap());
        a.execution = Some(data);
        a
    }

    #[tokio::test]
    async fn shutdown_during_create_recovers_id_and_removes_without_start() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let e = Engine::new();
        let dir = TempDir::new();
        let server = Server::new(&[]).await;
        let creating = Notify::new();
        let resumed = Notify::new();
        let daemon = async {
            e.handshake().await;
            e.reply("/images/demo/json", 200, "{}").await;
            let mut request = e.hold_request().await;
            let mut buf = [0; 4096];
            assert!(request.read(&mut buf).await.unwrap() > 0);
            creating.notify_one();
            resumed.notified().await;
            let body = r#"{"Id":"owned","Warnings":[]}"#;
            request.write_all(format!("HTTP/1.1 201 Created\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
            e.reply("DELETE /v1.43/containers/owned", 204, "").await;
        };
        let agent = async {
            let mut runner =
                LifecycleRunner::new(Executor::new(&dir.0).unwrap(), Duration::from_millis(5))
                    .with_docker(e.client(uuid::Uuid::new_v4()).await);
            tokio::select! {
                result=runner.handle(&server.client,container(&dir))=>panic!("unexpected {result:?}"),
                ()=creating.notified()=>{}
            }
            resumed.notify_one();
            runner.shutdown(&server.client).await.unwrap();
        };
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(agent, daemon);
        })
        .await
        .unwrap();
        assert!(server.state.events.lock().await.is_empty());
        server.close().await;
    }

    #[derive(Clone, Copy, PartialEq)]
    enum Scenario {
        Exit,
        Success,
        Duplicate,
        CreateFailure,
        StartFailure,
        WaitFailure,
        Stop,
        Shutdown,
        RemoveFailure,
    }

    async fn exercise(case: Scenario) {
        let e = Engine::new();
        let dir = TempDir::new();
        let server = Server::with_outcome(&[], case == Scenario::Duplicate).await;
        let waiting = Notify::new();
        let daemon = async {
            e.handshake().await;
            e.reply("/images/demo/json", 200, "{}").await;
            if case == Scenario::CreateFailure {
                e.reply("/containers/create", 500, ERROR).await;
                return;
            }
            e.reply("/containers/create", 201, r#"{"Id":"owned","Warnings":[]}"#)
                .await;
            e.reply("/owned/attach", 101, "").await;
            assert!(server.state.events.lock().await.is_empty());
            if case == Scenario::StartFailure {
                e.reply("/owned/start", 500, ERROR).await;
                e.reply("/owned/stop", 304, "").await;
                e.reply("/owned/wait", 200, "{\"StatusCode\":0}\n").await;
            } else {
                e.reply("/owned/start", 204, "").await;
                match case {
                    Scenario::Stop | Scenario::Shutdown => {
                        let _pending = e.hold_request().await;
                        if case == Scenario::Stop {
                            server.state.stops.lock().await.push_back(stop_command());
                        }
                        waiting.notify_one();
                        e.reply("/owned/stop?t=5", 204, "").await;
                        e.reply("/owned/wait", 200, "{\"StatusCode\":137}\n").await;
                    }
                    Scenario::Success | Scenario::Duplicate => {
                        e.reply("/owned/wait", 200, "{\"StatusCode\":0}\n").await;
                    }
                    Scenario::WaitFailure => {
                        e.reply("/owned/wait", 500, ERROR).await;
                        e.reply("/owned/stop", 204, "").await;
                        e.reply("/owned/wait", 200, "{\"StatusCode\":0}\n").await;
                    }
                    _ => {
                        e.reply("/owned/wait", 200, "{\"StatusCode\":7}\n").await;
                    }
                }
            }
            if case == Scenario::RemoveFailure {
                e.reply("DELETE /v1.43/containers/owned", 500, ERROR).await;
            }
            assert!(
                server
                    .state
                    .events
                    .lock()
                    .await
                    .iter()
                    .all(|v| v["type"] == "started")
            );
            e.reply("DELETE /v1.43/containers/owned", 204, "").await;
        };
        let agent = async {
            let mut runner =
                LifecycleRunner::new(Executor::new(&dir.0).unwrap(), Duration::from_millis(5))
                    .with_docker(e.client(uuid::Uuid::new_v4()).await);
            let a = container(&dir);
            match case {
                Scenario::Shutdown => tokio::select! {
                    result=runner.handle(&server.client,a)=>panic!("unexpected {result:?}"),
                    ()=waiting.notified()=>{}
                },
                Scenario::RemoveFailure => {
                    let err = runner.handle(&server.client, a).await.unwrap_err();
                    assert_eq!(err.code(), "docker_remove_failed");
                    assert_eq!(server.state.events.lock().await.len(), 1);
                }
                _ => run(&mut runner, &server.client, a).await,
            }
            runner.shutdown(&server.client).await.unwrap();
            runner.shutdown(&server.client).await.unwrap();
        };
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(daemon, agent);
        })
        .await
        .unwrap();
        let events = server.state.events.lock().await.clone();
        if matches!(case, Scenario::CreateFailure | Scenario::StartFailure) {
            assert_eq!(events.len(), 1);
            assert_eq!(events[0]["type"], "finished");
            assert_eq!(events[0]["result"]["type"], "spawn_failed");
        } else {
            assert_eq!(events.len(), 2);
            assert_eq!(events[0]["type"], "started");
            match case {
                Scenario::Success | Scenario::Duplicate => {
                    assert_eq!(events[1]["result"], json!({"type":"exited","exit_code":0}))
                }
                Scenario::Stop => assert_eq!(events[1]["reason"], "user_requested"),
                Scenario::Shutdown => assert_eq!(events[1]["reason"], "agent_shutdown"),
                Scenario::WaitFailure => {
                    assert_eq!(events[1]["result"], json!({"type":"execution_failed"}))
                }
                _ => assert_eq!(events[1]["result"], json!({"type":"exited","exit_code":7})),
            }
        }
        server.close().await;
    }

    #[tokio::test]
    async fn successful_exit_reports_zero_after_removal() {
        exercise(Scenario::Success).await;
    }

    #[tokio::test]
    async fn duplicate_acknowledgements_do_not_repeat_execution_or_reports() {
        exercise(Scenario::Duplicate).await;
    }

    #[tokio::test]
    async fn failed_create_only_reports_spawn_failure() {
        exercise(Scenario::CreateFailure).await;
    }

    #[tokio::test]
    async fn report_real_exit_only_after_remove() {
        exercise(Scenario::Exit).await;
    }
    #[tokio::test]
    async fn failed_start_never_reports_started() {
        exercise(Scenario::StartFailure).await;
    }
    #[tokio::test]
    async fn failed_wait_cannot_become_success_during_cleanup() {
        exercise(Scenario::WaitFailure).await;
    }
    #[tokio::test]
    async fn user_stop_cancels_wait_and_removes_before_reporting() {
        exercise(Scenario::Stop).await;
    }
    #[tokio::test]
    async fn shutdown_resumes_cleanup_after_cancelled_wait() {
        exercise(Scenario::Shutdown).await;
    }
    #[tokio::test]
    async fn failed_removal_retains_exit_for_shutdown_retry() {
        exercise(Scenario::RemoveFailure).await;
    }

    // The HTTP recorder supplies stop commands and observes the actual runner's reports.
    #[tokio::test]
    #[ignore = "requires local Docker Engine and busybox:1.36.1 or registry access"]
    async fn docker_engine_e2e() {
        let dir = TempDir::new();
        let (engine, _lease) = ContainerExecutor::startup(
            std::path::Path::new("/var/run/docker.sock"),
            &dir.0.join("state"),
        )
        .await
        .unwrap();
        let mut runner =
            LifecycleRunner::new(Executor::new(&dir.0).unwrap(), Duration::from_millis(50))
                .with_docker(engine);
        for stop in [false, true] {
            let server = Server::new(&[]).await;
            let mut a = assignment(&dir, "exit", 0);
            let mut input = json!({"type":"container","image":"busybox:1.36.1","command":"true"});
            if stop {
                input["command"] = json!("sleep");
                input["args"] = json!(["30"]);
                server.state.stops.lock().await.push_back(stop_command());
            }
            let execution: crate::transport::v1::ExecutionSpec =
                serde_json::from_value(input).unwrap();
            a.job.spec = JobSpecResponse::from(&execution.clone().into_job_spec().unwrap());
            a.execution = Some(execution);
            let result =
                tokio::time::timeout(Duration::from_secs(180), runner.handle(&server.client, a))
                    .await;
            let cleanup =
                tokio::time::timeout(Duration::from_secs(60), runner.shutdown(&server.client))
                    .await;
            let events = server.state.events.lock().await.clone();
            server.close().await;
            cleanup.unwrap().unwrap();
            result.unwrap().unwrap();
            runner
                .docker
                .as_ref()
                .unwrap()
                .assert_no_owned_containers()
                .await;
            assert_eq!(
                events.len(),
                2,
                "expected started and terminal events, received {events:?}"
            );
            assert_eq!(events[0]["type"], "started");
            if stop {
                assert_eq!(events[1]["type"], "stopped");
                assert_eq!(events[1]["reason"], "user_requested");
            } else {
                assert_eq!(events[1]["type"], "finished");
                assert_eq!(events[1]["result"], json!({"type":"exited","exit_code":0}));
            }
        }
    }
}
