//! Unix Docker Engine adapter. Only the owner of the returned handle may stop or remove it.
mod identity;
use super::executor::CapturedOutput;
use crate::domain::{AgentId, AllocationId, JobId, JobSpec};
use bollard::{
    API_DEFAULT_VERSION, Docker,
    container::{AttachContainerResults, LogOutput},
    errors::Error as EngineError,
    models::ContainerCreateBody,
    query_parameters::{
        AttachContainerOptions, CreateImageOptions, InspectImageOptions, ListContainersOptions,
        RemoveContainerOptions, StopContainerOptions,
    },
};
use futures_util::StreamExt;
use std::{collections::HashMap, error::Error, fmt, path::Path, time::Duration};
use tokio::time::{Instant, timeout, timeout_at};
use uuid::Uuid;

const STARTUP: Duration = Duration::from_secs(5);
const PULL: Duration = Duration::from_secs(120);
const STOP_GRACE: i32 = 5;
const DRAIN: Duration = Duration::from_secs(1);

pub(crate) struct DockerError {
    code: &'static str,
    source: Option<Box<dyn Error + Send + Sync>>,
}

impl DockerError {
    fn new(code: &'static str) -> Self {
        Self { code, source: None }
    }
    fn caused(code: &'static str, source: impl Error + Send + Sync + 'static) -> Self {
        Self {
            code,
            source: Some(Box::new(source)),
        }
    }
    pub(crate) fn code(&self) -> &'static str {
        self.code
    }
}

impl fmt::Display for DockerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.code())
    }
}

impl fmt::Debug for DockerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

impl Error for DockerError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.source.as_deref().map(|e| e as _)
    }
}

fn startup_error(error: EngineError) -> DockerError {
    let code = match error {
        EngineError::APIVersionParseError {}
        | EngineError::DockerResponseServerError {
            status_code: 400, ..
        } => "docker_api_version_mismatch",
        EngineError::RequestTimeoutError => "docker_startup_timeout",
        _ => "docker_daemon_unavailable",
    };
    DockerError::caused(code, error)
}

fn api_version(value: &str) -> Result<(usize, usize), DockerError> {
    let invalid = || DockerError::new("docker_api_version_mismatch");
    let (major, minor) = value.split_once('.').ok_or_else(invalid)?;
    Ok((
        major.parse().map_err(|_| invalid())?,
        minor.parse().map_err(|_| invalid())?,
    ))
}

pub(crate) struct ContainerExecutor {
    engine: Docker,
    worker_id: Uuid,
}

impl ContainerExecutor {
    pub(crate) async fn startup(
        socket: &Path,
        state_dir: &Path,
    ) -> Result<(Self, impl Send + use<>), DockerError> {
        let dir = state_dir.to_owned();
        let lease = tokio::task::spawn_blocking(move || identity::Identity::acquire(&dir))
            .await
            .map_err(|e| DockerError::caused("docker_state_unavailable", e))??;
        let executor = Self::connect(socket, lease.id).await?;
        let count = executor.cleanup_orphans().await?;
        tracing::info!(event = "agent_container_cleanup_complete", removed = count);
        Ok((executor, lease))
    }

    // Only called before registration, under the exclusive worker lease.
    async fn cleanup_orphans(&self) -> Result<usize, DockerError> {
        let worker = self.worker_id.to_string();
        let opts = ListContainersOptions {
            all: true,
            filters: Some(HashMap::from([(
                "label".into(),
                vec![
                    "maestro.managed=true".into(),
                    format!("maestro.worker_instance_id={worker}"),
                ],
            )])),
            ..Default::default()
        };
        let containers = self
            .engine
            .list_containers(Some(opts))
            .await
            .map_err(|e| DockerError::caused("docker_list_failed", e))?;
        let mut removed = 0;
        for item in containers {
            let Some(labels) = item.labels else { continue };
            if labels.get("maestro.managed").map(String::as_str) != Some("true")
                || labels.get("maestro.worker_instance_id") != Some(&worker)
            {
                continue;
            }
            // Never let a name, shortened ID or path select a different container.
            let id = item
                .id
                .filter(|id| id.len() == 64 && id.bytes().all(|b| b.is_ascii_hexdigit()))
                .ok_or_else(|| DockerError::new("docker_orphan_id_invalid"))?;
            let mut orphan = RunningContainer::new(self.engine.clone(), id, Phase::Running);
            timeout(Duration::from_secs(60), orphan.cleanup())
                .await
                .map_err(|e| DockerError::caused("docker_cleanup_timeout", e))??;
            removed += 1;
        }
        Ok(removed)
    }

    async fn connect(socket: &Path, worker_id: Uuid) -> Result<Self, DockerError> {
        let path = socket
            .to_str()
            .filter(|p| socket.is_absolute() && !p.contains('\0') && !p.contains("://"))
            .ok_or_else(|| DockerError::new("docker_endpoint_invalid"))?;
        let engine = timeout(STARTUP, async {
            let engine = Docker::connect_with_unix(path, 30, API_DEFAULT_VERSION)
                .map_err(startup_error)?
                .negotiate_version()
                .await
                .map_err(startup_error)?;
            let v = engine.client_version();
            let chosen = (v.major_version, v.minor_version);
            if chosen < (1, 41) {
                return Err(DockerError::new("docker_api_version_mismatch"));
            }
            let info = engine.version().await.map_err(startup_error)?;
            if let Some(min) = info.min_api_version
                && api_version(&min)? > chosen
            {
                return Err(DockerError::new("docker_api_version_mismatch"));
            }
            if engine.ping().await.map_err(startup_error)?.trim() != "OK" {
                return Err(DockerError::new("docker_daemon_unavailable"));
            }
            Ok(engine)
        })
        .await
        .map_err(|e| DockerError::caused("docker_startup_timeout", e))??;
        Ok(Self { engine, worker_id })
    }

    async fn ensure_image(&self, image: &str) -> Result<(), DockerError> {
        match self
            .engine
            .inspect_image(image, None::<InspectImageOptions>)
            .await
        {
            Ok(_) => return Ok(()),
            Err(EngineError::DockerResponseServerError {
                status_code: 404, ..
            }) => {}
            Err(e) => return Err(DockerError::caused("docker_image_inspect_failed", e)),
        }
        // Explicit latest avoids Docker's all-tags pull for an unqualified name.
        let (name, tag) = image
            .split_once('@')
            .or_else(|| image.rsplit_once(':').filter(|(_, tag)| !tag.contains('/')))
            .unwrap_or((image, "latest"));
        let opts = CreateImageOptions {
            from_image: Some(name.into()),
            tag: Some(tag.into()),
            ..Default::default()
        };
        timeout(PULL, async {
            let mut stream = self.engine.create_image(Some(opts), None, None);
            while let Some(item) = stream.next().await {
                let progress = item.map_err(|e| DockerError::caused("docker_pull_failed", e))?;
                if progress.error_detail.is_some() {
                    return Err(DockerError::new("docker_pull_failed"));
                }
            }
            self.engine
                .inspect_image(image, None::<InspectImageOptions>)
                .await
                .map_err(|e| DockerError::caused("docker_pull_failed", e))?;
            Ok(())
        })
        .await
        .map_err(|e| DockerError::caused("docker_pull_timeout", e))?
    }

    pub(crate) async fn prepare_create(
        &self,
        spec: &JobSpec,
        job_id: JobId,
        allocation_id: AllocationId,
        agent_id: AgentId,
    ) -> Result<
        impl Future<Output = Result<RunningContainer, DockerError>> + Send + use<>,
        DockerError,
    > {
        let image = spec
            .image()
            .ok_or_else(|| DockerError::new("docker_container_spec_required"))?;
        self.ensure_image(image).await?;
        let config = ContainerCreateBody {
            image: Some(image.to_owned()),
            cmd: spec.command().map(|cmd| {
                std::iter::once(cmd.to_owned())
                    .chain(spec.args().iter().cloned())
                    .collect()
            }),
            env: spec
                .env()
                .map(|env| env.iter().map(|(k, v)| format!("{k}={v}")).collect()),
            working_dir: spec.working_dir().map(str::to_owned),
            tty: Some(false),
            attach_stdout: Some(true),
            attach_stderr: Some(true),
            labels: Some(HashMap::from([
                ("maestro.managed".into(), "true".into()),
                ("maestro.job_id".into(), job_id.to_string()),
                ("maestro.allocation_id".into(), allocation_id.to_string()),
                ("maestro.agent_id".into(), agent_id.to_string()),
                (
                    "maestro.worker_instance_id".into(),
                    self.worker_id.to_string(),
                ),
            ])),
            ..Default::default()
        };
        let engine = self.engine.clone();
        Ok(async move {
            let id = engine
                .create_container(None, config)
                .await
                .map_err(|e| DockerError::caused("docker_create_failed", e))?
                .id;
            if id.is_empty() {
                return Err(DockerError::new("docker_create_failed"));
            }
            Ok(RunningContainer::new(engine, id, Phase::Created))
        })
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Phase {
    Created,
    UnconfirmedExit,
    Starting,
    Running,
    Exited(i32),
    Removed,
}

#[must_use = "the owner must explicitly terminate and remove its container"]
pub(crate) struct RunningContainer {
    engine: Docker,
    id: String,
    phase: Phase,
    attachment: Option<AttachContainerResults>,
    stdout: CapturedOutput,
    stderr: CapturedOutput,
    drain_deadline: Option<Instant>,
}

impl RunningContainer {
    fn new(engine: Docker, id: String, phase: Phase) -> Self {
        Self {
            engine,
            id,
            phase,
            attachment: None,
            stdout: CapturedOutput::default(),
            stderr: CapturedOutput::default(),
            drain_deadline: None,
        }
    }

    pub(crate) fn stdout(&self) -> &CapturedOutput {
        &self.stdout
    }
    pub(crate) fn stderr(&self) -> &CapturedOutput {
        &self.stderr
    }

    pub(crate) async fn start(&mut self) -> Result<(), DockerError> {
        if self.phase != Phase::Created {
            return Err(DockerError::new("docker_invalid_state"));
        }
        let opts = AttachContainerOptions {
            stream: true,
            stdout: true,
            stderr: true,
            ..Default::default()
        };
        self.attachment = Some(
            self.engine
                .attach_container(&self.id, Some(opts))
                .await
                .map_err(|e| DockerError::caused("docker_attach_failed", e))?,
        );
        // Cancellation or a lost response leaves the owner responsible for reconciliation.
        self.phase = Phase::Starting;
        self.engine
            .start_container(&self.id, None)
            .await
            .map_err(|e| DockerError::caused("docker_start_failed", e))?;
        self.phase = Phase::Running;
        Ok(())
    }

    async fn drain(&mut self) -> Result<(), DockerError> {
        while let Some(stream) = &mut self.attachment {
            match stream.output.next().await {
                Some(Ok(LogOutput::StdOut { message })) => self.stdout.append(&message),
                Some(Ok(LogOutput::StdErr { message })) => self.stderr.append(&message),
                Some(Ok(_)) => return Err(DockerError::new("docker_invalid_output")),
                Some(Err(e)) => return Err(DockerError::caused("docker_output_failed", e)),
                None => self.attachment = None,
            }
        }
        Ok(())
    }

    pub(crate) async fn wait(&mut self) -> Result<i32, DockerError> {
        let code = match self.phase {
            Phase::Exited(code) => code,
            Phase::Running => {
                let engine = self.engine.clone();
                let id = self.id.clone();
                let exit = observe_exit(&engine, &id);
                tokio::pin!(exit);
                let code = tokio::select! {
                    status=&mut exit=>status?,
                    result=self.drain()=>{result?;exit.await?}
                };
                self.phase = Phase::Exited(code);
                code
            }
            _ => return Err(DockerError::new("docker_invalid_state")),
        };
        let deadline = *self
            .drain_deadline
            .get_or_insert_with(|| Instant::now() + DRAIN);
        match timeout_at(deadline, self.drain()).await {
            Ok(result) => result?,
            Err(_) => {
                self.stdout.mark_timeout();
                self.stderr.mark_timeout();
                self.attachment = None;
            }
        }
        Ok(code)
    }

    pub(crate) async fn stop(&mut self) -> Result<i32, DockerError> {
        if matches!(self.phase, Phase::Running | Phase::Starting) {
            let opts = StopContainerOptions {
                t: Some(STOP_GRACE),
                ..Default::default()
            };
            match timeout(
                Duration::from_secs(STOP_GRACE as u64 + 2),
                self.engine.stop_container(&self.id, Some(opts)),
            )
            .await
            {
                Ok(Ok(_)) => {}
                Ok(Err(e)) => return Err(DockerError::caused("docker_stop_failed", e)),
                Err(_) => self.force_kill().await?,
            }
        }
        if self.phase == Phase::Starting {
            // A lost start response cannot prove the command ever ran.
            observe_exit(&self.engine, &self.id).await?;
            self.phase = Phase::UnconfirmedExit;
            self.attachment = None;
            return Err(DockerError::new("docker_start_unconfirmed"));
        }
        self.wait().await
    }

    pub(crate) async fn force_kill(&mut self) -> Result<(), DockerError> {
        if !matches!(self.phase, Phase::Running | Phase::Starting) {
            return Err(DockerError::new("docker_invalid_state"));
        }
        match self.engine.kill_container(&self.id, None).await {
            Ok(())
            | Err(EngineError::DockerResponseServerError {
                status_code: 409, ..
            }) => Ok(()),
            Err(e) => Err(DockerError::caused("docker_kill_failed", e)),
        }
    }

    pub(crate) fn exited(&self) -> bool {
        matches!(self.phase, Phase::Exited(_))
    }

    pub(crate) async fn cleanup(&mut self) -> Result<(), DockerError> {
        if matches!(self.phase, Phase::Running | Phase::Starting)
            && let Err(error) = self.stop().await
            && self.phase != Phase::UnconfirmedExit
        {
            return Err(error);
        }
        self.remove().await
    }

    pub(crate) async fn remove(&mut self) -> Result<(), DockerError> {
        match self.phase {
            Phase::Removed => return Ok(()),
            Phase::Created | Phase::UnconfirmedExit | Phase::Exited(_) => {}
            _ => return Err(DockerError::new("docker_invalid_state")),
        }
        let opts = RemoveContainerOptions {
            v: true,
            ..Default::default()
        };
        match self.engine.remove_container(&self.id, Some(opts)).await {
            Ok(())
            | Err(EngineError::DockerResponseServerError {
                status_code: 404, ..
            }) => {
                self.phase = Phase::Removed;
                self.attachment = None;
                Ok(())
            }
            Err(e) => Err(DockerError::caused("docker_remove_failed", e)),
        }
    }
}

async fn observe_exit(engine: &Docker, id: &str) -> Result<i32, DockerError> {
    let mut stream = engine.wait_container(id, None);
    let code = match stream.next().await {
        Some(Ok(response)) if response.error.is_none() => response.status_code,
        Some(Err(EngineError::DockerContainerWaitError { code, error })) if error.is_empty() => {
            code
        }
        Some(Err(e)) => return Err(DockerError::caused("docker_wait_failed", e)),
        _ => return Err(DockerError::new("docker_wait_failed")),
    };
    i32::try_from(code)
        .ok()
        .filter(|code| *code >= 0)
        .ok_or_else(|| DockerError::new("docker_invalid_exit_code"))
}

#[cfg(test)]
pub(super) mod tests;
