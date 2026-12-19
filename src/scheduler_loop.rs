use crate::scheduler::SchedulerError;
use std::{error::Error, fmt, time::Duration};
use tokio::{sync::oneshot, task::JoinHandle};
pub(crate) struct SchedulerLoop {
    interval: Duration,
    worker: Option<(oneshot::Sender<()>, JoinHandle<()>)>,
}
#[derive(Debug)]
pub(crate) enum SchedulerLoopError {
    ZeroInterval,
    AlreadyRunning,
    WorkerPanicked,
}
impl SchedulerLoop {
    pub(crate) fn new(interval: Duration) -> Result<Self, SchedulerLoopError> {
        if interval.is_zero() {
            return Err(SchedulerLoopError::ZeroInterval);
        }
        Ok(Self {
            interval,
            worker: None,
        })
    }
    pub(crate) fn start<F: Future<Output = Result<(), SchedulerError>> + Send + 'static>(
        &mut self,
        mut tick: impl FnMut() -> F + Send + 'static,
        mut on_error: impl FnMut(SchedulerError) + Send + 'static,
    ) -> Result<(), SchedulerLoopError> {
        if self.worker.is_some() {
            return Err(SchedulerLoopError::AlreadyRunning);
        }
        let interval = self.interval;
        let (stop, mut shutdown) = oneshot::channel();
        let worker = tokio::spawn(async move {
            while matches!(
                shutdown.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ) {
                // Finish a tick before stopping so storage writes are never interrupted.
                if let Err(error) = tick().await {
                    on_error(error);
                }
                tokio::select! { _=&mut shutdown=>break, _=tokio::time::sleep(interval)=>{} }
            }
        });
        self.worker = Some((stop, worker));
        Ok(())
    }
    pub(crate) async fn stop(&mut self) -> Result<(), SchedulerLoopError> {
        if let Some((stop, worker)) = self.worker.take() {
            let _ = stop.send(());
            worker
                .await
                .map_err(|_| SchedulerLoopError::WorkerPanicked)?;
        }
        Ok(())
    }
}
impl fmt::Display for SchedulerLoopError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ZeroInterval => formatter.write_str("scheduler interval must be positive"),
            Self::AlreadyRunning => formatter.write_str("scheduler loop is already running"),

            Self::WorkerPanicked => formatter.write_str("scheduler loop worker panicked"),
        }
    }
}

impl Error for SchedulerLoopError {}
#[cfg(test)]
mod tests {
    use super::{SchedulerLoop, SchedulerLoopError};
    use crate::scheduler::SchedulerError;
    use std::time::Duration;
    #[tokio::test]
    async fn zero_interval_is_rejected() {
        assert!(matches!(
            SchedulerLoop::new(Duration::ZERO),
            Err(SchedulerLoopError::ZeroInterval)
        ));
    }

    #[tokio::test]
    async fn second_start_on_one_controller_is_rejected() {
        let mut scheduler_loop = SchedulerLoop::new(Duration::from_secs(1)).unwrap();
        scheduler_loop.start(|| async { Ok(()) }, |_| {}).unwrap();

        assert!(matches!(
            scheduler_loop.start(|| async { Ok(()) }, |_| {}),
            Err(SchedulerLoopError::AlreadyRunning)
        ));
        scheduler_loop.stop().await.unwrap();
    }

    #[tokio::test]
    async fn tick_error_is_reported_and_later_tick_still_runs() {
        let mut controller = SchedulerLoop::new(Duration::from_millis(1)).unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let success = tx.clone();
        let mut first = true;
        controller
            .start(
                move || {
                    let initial = std::mem::take(&mut first);
                    let success = success.clone();
                    async move {
                        if initial {
                            Err(SchedulerError::ZeroAssignmentTimeout)
                        } else {
                            success.send(true).unwrap();
                            Ok(())
                        }
                    }
                },
                move |_| tx.send(false).unwrap(),
            )
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            assert_eq!(rx.recv().await, Some(false));
            assert_eq!(rx.recv().await, Some(true));
        })
        .await
        .unwrap();
        controller.stop().await.unwrap();
    }
    #[tokio::test]
    async fn stop_wakes_interval_wait_and_joins_worker() {
        let mut controller = SchedulerLoop::new(Duration::from_secs(60)).unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        controller
            .start(
                move || {
                    tx.send(()).unwrap();
                    async { Ok(()) }
                },
                |_| {},
            )
            .unwrap();
        rx.recv().await.unwrap();
        tokio::time::timeout(Duration::from_secs(2), controller.stop())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(rx.recv().await, None);
    }
}
