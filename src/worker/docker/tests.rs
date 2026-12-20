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
