use super::*;
use crate::domain::AllocationSnapshot;
use crate::domain::{AgentId, Allocation, AllocationId, JobId, Timestamp};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::UnixListener,
};

pub(crate) struct Engine(UnixListener, std::path::PathBuf);
impl ContainerExecutor {
    pub(crate) async fn assert_no_owned_containers(&self) {
        let options = ListContainersOptions {
            all: true,
            filters: Some(HashMap::from([(
                "label".into(),
                vec![format!("maestro.worker_instance_id={}", self.worker_id)],
            )])),
            ..Default::default()
        };
        let remaining = self
            .engine
            .list_containers(Some(options))
            .await
            .map_err(|error| DockerError::caused("docker_list_failed", error))
            .unwrap();
        assert!(remaining.is_empty(), "test worker still owns containers");
    }

    async fn create(
        &self,
        spec: &JobSpec,
        job: JobId,
        allocation: AllocationId,
        agent: AgentId,
    ) -> Result<RunningContainer, DockerError> {
        self.prepare_create(spec, job, allocation, agent)
            .await?
            .await
    }
}
impl Engine {
    pub(crate) fn socket(&self) -> &Path {
        &self.1
    }
    pub(crate) async fn hold_request(&self) -> tokio::net::UnixStream {
        self.0.accept().await.unwrap().0
    }
    pub(crate) fn new() -> Self {
        let path = std::env::temp_dir().join(format!("maestro-{}.sock", Uuid::new_v4()));
        Self(UnixListener::bind(&path).unwrap(), path)
    }
    pub(crate) async fn reply(&self, path: &str, status: u16, data: &str) -> Value {
        let mut socket = BufReader::new(self.0.accept().await.unwrap().0);
        let mut line = String::new();
        socket.read_line(&mut line).await.unwrap();
        assert!(line.contains(path), "{line} expected {path}");
        if path.starts_with("/containers/json") {
            assert!(
                line.contains("maestro.managed%3Dtrue")
                    && line.contains("maestro.worker_instance_id%3D"),
                "{line}"
            );
        }
        let mut size = 0;
        loop {
            line.clear();
            assert_ne!(socket.read_line(&mut line).await.unwrap(), 0);
            if line == "\r\n" {
                break;
            }
            if let Some(len) = line.to_lowercase().strip_prefix("content-length:") {
                size = len.trim().parse().unwrap();
            }
        }
        let mut body = vec![0; size];
        socket.read_exact(&mut body).await.unwrap();
        if status == 101 {
            socket.write_all(b"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: tcp\r\nContent-Type: application/vnd.docker.multiplexed-stream\r\n\r\n").await.unwrap();
            for channel in [1, 2] {
                socket
                    .write_all(&[channel, 0, 0, 0, 0, 1, 0, 1])
                    .await
                    .unwrap();
                socket.write_all(&vec![channel; 65537]).await.unwrap();
            }
        } else {
            socket.write_all(format!("HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{data}",data.len()).as_bytes()).await.unwrap();
        }
        if body.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&body).unwrap()
        }
    }
    pub(crate) async fn handshake(&self) {
        for _ in 0..2 {
            self.reply(
                "/version",
                200,
                r#"{"ApiVersion":"1.43","MinAPIVersion":"1.41"}"#,
            )
            .await;
        }
        self.reply("/_ping", 200, "OK").await;
    }
    pub(crate) async fn client(&self, id: Uuid) -> ContainerExecutor {
        ContainerExecutor::connect(&self.1, id).await.unwrap()
    }
}
impl Drop for Engine {
    fn drop(&mut self) {
        std::fs::remove_file(&self.1).unwrap();
    }
}

fn allocation() -> AllocationSnapshot {
    AllocationSnapshot::from(&Allocation::new(
        AllocationId::new(),
        JobId::new(),
        AgentId::new(),
        std::num::NonZeroU32::MIN,
        Timestamp::from_unix_millis(10),
    ))
}
fn spec() -> JobSpec {
    serde_json::from_value(json!({"execution":{"type":"container","image":"demo"}})).unwrap()
}
const ERROR: &str = r#"{"message":"private"}"#;
const CREATED: &str = r#"{"Id":"owned","Warnings":[]}"#;

#[tokio::test]
async fn pull_on_miss_create_attach_wait_and_remove() {
    let e = Engine::new();
    let a = allocation();
    let worker = Uuid::new_v4();
    let server = async {
        e.handshake().await;
        e.reply("/images/demo/json", 404, ERROR).await;
        e.reply(
            "images/create?fromImage=demo&tag=latest",
            200,
            "{\"status\":\"ok\"}\n",
        )
        .await;
        e.reply("/images/demo/json", 200, "{}").await;
        let body = e.reply("/containers/create", 201, CREATED).await;
        assert_eq!(
            body["Labels"],
            json!({"maestro.managed":"true","maestro.worker_instance_id":worker,"maestro.job_id":a.job_id.to_string(),"maestro.agent_id":a.agent_id.to_string(),"maestro.allocation_id":a.id.to_string()})
        );
        assert_eq!(body["Cmd"], json!(["echo", "x"]));
        assert_eq!(body["Env"], json!(["KEY=private"]));
        assert_eq!(body["WorkingDir"], "/app");
        assert!(body["Entrypoint"].is_null() && body["HostConfig"].is_null());
        e.reply("/owned/attach", 101, "").await;
        e.reply("/owned/start", 204, "").await;
        e.reply("/owned/wait", 200, "{\"StatusCode\":7}\n").await;
        e.reply("DELETE /v1.43/containers/owned", 500, ERROR).await;
        e.reply("DELETE /v1.43/containers/owned", 204, "").await;
    };
    let client = async {
        let c = e.client(worker).await;
        let job=serde_json::from_value(json!({"execution":{"type":"container","image":"demo","command":"echo","args":["x"],"env":{"KEY":"private"},"working_dir":"/app"}})).unwrap();
        let mut h = c.create(&job, a.job_id, a.id, a.agent_id).await.unwrap();
        h.start().await.unwrap();
        assert!(h.remove().await.is_err());
        assert_eq!(h.wait().await.unwrap(), 7);
        assert_eq!(h.wait().await.unwrap(), 7);
        for (stream, byte) in [(h.stdout(), 1), (h.stderr(), 2)] {
            assert!(stream.is_truncated());
            assert_eq!(stream.bytes(), vec![byte; 65536]);
        }
        assert_eq!(h.remove().await.unwrap_err().code(), "docker_remove_failed");
        h.remove().await.unwrap();
        h.remove().await.unwrap();
    };
    timeout(Duration::from_secs(5), async {
        tokio::join!(server, client);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cached_defaults_stop_and_kill() {
    let e = Engine::new();
    let server = async {
        e.handshake().await;
        e.reply("/images/demo/json", 200, "{}").await;
        let body = e.reply("/containers/create", 201, CREATED).await;
        assert!(body["Cmd"].is_null() && body["Env"].is_null());
        e.reply("/owned/attach", 101, "").await;
        e.reply("/owned/start", 204, "").await;
        e.reply("/owned/stop?t=5", 500, ERROR).await;
        e.reply("/owned/kill", 204, "").await;
        e.reply("/owned/wait", 200, "{\"StatusCode\":137}\n").await;
        e.reply("/containers/owned", 404, ERROR).await;
    };
    let client = async {
        let c = e.client(Uuid::new_v4()).await;
        let mut h = c
            .create(&spec(), JobId::new(), AllocationId::new(), AgentId::new())
            .await
            .unwrap();
        h.start().await.unwrap();
        assert_eq!(h.stop().await.unwrap_err().code(), "docker_stop_failed");
        h.force_kill().await.unwrap();
        assert_eq!(h.wait().await.unwrap(), 137);
        h.remove().await.unwrap();
    };
    timeout(Duration::from_secs(5), async {
        tokio::join!(server, client);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn reject_old_api_and_redact_engine_failure() {
    let e = Engine::new();
    let server = async {
        e.reply("/version", 200, r#"{"ApiVersion":"1.40"}"#).await;
        e.handshake().await;
        e.reply("/images/demo/json", 500, ERROR).await;
    };
    let client = async {
        assert_eq!(
            ContainerExecutor::connect(&e.1, Uuid::new_v4())
                .await
                .err()
                .unwrap()
                .code(),
            "docker_api_version_mismatch"
        );
        let c = e.client(Uuid::new_v4()).await;
        let err = c
            .create(&spec(), JobId::new(), AllocationId::new(), AgentId::new())
            .await
            .err()
            .unwrap();
        assert!(err.source().is_some());
        assert_eq!(
            format!("{err} {err:?}"),
            "docker_image_inspect_failed docker_image_inspect_failed"
        );
    };
    timeout(Duration::from_secs(5), async {
        tokio::join!(server, client);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn unconfirmed_start_can_be_cleaned_up_without_reporting_success() {
    let e = Engine::new();
    let server = async {
        e.handshake().await;
        e.reply("/images/demo/json", 200, "{}").await;
        e.reply("/containers/create", 201, CREATED).await;
        e.reply("/owned/attach", 101, "").await;
        e.reply("/owned/start", 500, ERROR).await;
        e.reply("/owned/stop?t=5", 304, "").await;
        e.reply("/owned/wait", 200, "{\"StatusCode\":0}\n").await;
        e.reply("DELETE /v1.43/containers/owned", 204, "").await;
    };
    let client = async {
        let c = e.client(Uuid::new_v4()).await;
        let mut h = c
            .create(&spec(), JobId::new(), AllocationId::new(), AgentId::new())
            .await
            .unwrap();
        assert_eq!(h.start().await.unwrap_err().code(), "docker_start_failed");
        assert!(h.wait().await.is_err());
        assert!(h.remove().await.is_err());
        assert_eq!(
            h.stop().await.unwrap_err().code(),
            "docker_start_unconfirmed"
        );
        assert!(h.wait().await.is_err());
        h.remove().await.unwrap();
    };
    timeout(Duration::from_secs(5), async {
        tokio::join!(server, client);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn pull_stream_failure_prevents_creation() {
    let e = Engine::new();
    let server = async {
        e.handshake().await;
        e.reply("/images/demo/json", 404, ERROR).await;
        e.reply(
            "/images/create",
            200,
            "{\"errorDetail\":{\"message\":\"private\"}}\n",
        )
        .await;
    };
    let client = async {
        let c = e.client(Uuid::new_v4()).await;
        let err = c
            .create(&spec(), JobId::new(), AllocationId::new(), AgentId::new())
            .await
            .err()
            .unwrap();
        assert_eq!(format!("{err:?}"), "docker_pull_failed");
    };
    timeout(Duration::from_secs(5), async {
        tokio::join!(server, client);
    })
    .await
    .unwrap();
}

struct StateDir(std::path::PathBuf);
impl StateDir {
    fn new() -> Self {
        Self(std::env::temp_dir().join(format!("maestro-state-{}", Uuid::new_v4())))
    }
}
impl Drop for StateDir {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).unwrap();
    }
}

#[test]
fn identity_is_persistent_exclusive_and_never_replaces_invalid_state() {
    use identity::Identity;
    use std::os::unix::fs::PermissionsExt;
    let dir = StateDir::new();
    let path = dir.0.join("worker_instance_id");
    let first = Identity::acquire(&dir.0).unwrap();
    let id = first.id;
    assert_eq!(std::fs::read_to_string(&path).unwrap(), id.to_string());
    assert_eq!(path.metadata().unwrap().permissions().mode() & 0o777, 0o600);
    assert_eq!(
        Identity::acquire(&dir.0).err().unwrap().code(),
        "docker_worker_in_use"
    );
    drop(first);
    assert_eq!(Identity::acquire(&dir.0).unwrap().id, id);
    std::fs::write(&path, b"broken").unwrap();
    assert_eq!(
        Identity::acquire(&dir.0).err().unwrap().code(),
        "docker_worker_id_invalid"
    );
    assert_eq!(std::fs::read(path).unwrap(), b"broken");
}

#[test]
fn identity_rejects_link_to_another_worker() {
    use identity::Identity;
    use std::os::unix::fs::{DirBuilderExt, symlink};
    let dir = StateDir::new();
    let other = StateDir::new();
    let owner = Identity::acquire(&other.0).unwrap();
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&dir.0)
        .unwrap();
    symlink(
        other.0.join("worker_instance_id"),
        dir.0.join("worker_instance_id"),
    )
    .unwrap();
    assert_eq!(
        Identity::acquire(&dir.0).err().unwrap().code(),
        "docker_worker_id_invalid"
    );
    assert_eq!(
        std::fs::read_to_string(other.0.join("worker_instance_id")).unwrap(),
        owner.id.to_string()
    );
}

fn listed(id: &str, worker: Uuid) -> Value {
    json!({"Id":id,"Labels":{"maestro.managed":"true","maestro.worker_instance_id":worker}})
}

#[tokio::test]
async fn restart_reclaims_only_owned_containers_before_returning_executor() {
    let dir = StateDir::new();
    let other = StateDir::new();
    let worker = identity::Identity::acquire(&dir.0).unwrap().id;
    let second = identity::Identity::acquire(&other.0).unwrap();
    assert_ne!(worker, second.id);
    let e = Engine::new();
    let daemon = async {
        e.handshake().await;
        let id = "a".repeat(64);
        let exited = "b".repeat(64);
        let body = json!([listed(&"c".repeat(64),second.id),{"Id":"untagged"},
            {"Id":"unmanaged","Labels":{"maestro.worker_instance_id":worker}},
            listed(&id,worker),listed(&exited,worker)]);
        e.reply("/containers/json?all=true", 200, &body.to_string())
            .await;
        for (target, status) in [(&id, 204), (&exited, 304)] {
            e.reply(&format!("/{target}/stop?t=5"), status, "").await;
            e.reply(&format!("/{target}/wait"), 200, "{\"StatusCode\":137}\n")
                .await;
            e.reply(&format!("DELETE /v1.43/containers/{target}"), 204, "")
                .await;
        }
    };
    let agent = async {
        let (executor, _lease) = ContainerExecutor::startup(&e.1, &dir.0).await.unwrap();
        assert_eq!(executor.worker_id, worker);
        assert_eq!(
            ContainerExecutor::startup(&e.1, &dir.0)
                .await
                .err()
                .unwrap()
                .code(),
            "docker_worker_in_use"
        );
    };
    timeout(Duration::from_secs(5), async {
        tokio::join!(agent, daemon);
    })
    .await
    .unwrap();
    assert_eq!(identity::Identity::acquire(&dir.0).unwrap().id, worker);
}

#[tokio::test]
async fn cleanup_failure_aborts_startup_and_releases_lease() {
    let dir = StateDir::new();
    let worker = identity::Identity::acquire(&dir.0).unwrap().id;
    for (id, expected) in [
        ("invalid".to_owned(), "docker_orphan_id_invalid"),
        ("d".repeat(64), "docker_stop_failed"),
    ] {
        let e = Engine::new();
        let daemon = async {
            e.handshake().await;
            e.reply(
                "/containers/json?all=true",
                200,
                &json!([listed(&id, worker)]).to_string(),
            )
            .await;
            if id.len() == 64 {
                e.reply("/stop?t=5", 500, ERROR).await;
            }
        };
        let agent = async {
            let error = ContainerExecutor::startup(&e.1, &dir.0)
                .await
                .err()
                .unwrap();
            assert_eq!(format!("{error:?}"), expected);
        };
        timeout(Duration::from_secs(5), async {
            tokio::join!(agent, daemon);
        })
        .await
        .unwrap();
        assert_eq!(identity::Identity::acquire(&dir.0).unwrap().id, worker);
    }
}

#[tokio::test]
async fn legacy_invalid_image_never_reaches_engine() {
    let e = Engine::new();
    let input: crate::domain::JobSpecInput = serde_json::from_value(json!({
        "execution":{"type":"container","image":"demo/../app"}
    }))
    .unwrap();
    let spec = input.into_stored_spec().unwrap();
    let (_, client) = tokio::join!(e.handshake(), e.client(Uuid::new_v4()));
    let result = tokio::select! {
        _ = e.hold_request() => panic!("invalid image reached Docker"),
        result = client.create(&spec,JobId::new(),AllocationId::new(),AgentId::new()) => result,
    };
    assert_eq!(
        result.err().unwrap().code(),
        "docker_container_spec_required"
    );
}
