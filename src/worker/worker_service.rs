use crate::protocol::LocalWorkerContext;
use crate::worker::{SingleWriteMultiRead, WorkerSessionBuilder};
use crate::{DefaultSessionBuilder, TaskData, TaskKey};
use datafusion::common::{DataFusionError, Result, exec_datafusion_err, exec_err};
use datafusion::execution::runtime_env::RuntimeEnv;
use moka::future::Cache;
use std::borrow::Cow;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Notify;
use url::Url;

const TASK_CACHE_TTI: Duration = Duration::from_mins(10);

pub(crate) type ResultTaskData = Result<TaskData, Arc<DataFusionError>>;
pub(crate) type TaskDataEntries = Cache<TaskKey, Arc<SingleWriteMultiRead<ResultTaskData>>>;

#[derive(Clone)]
pub struct Worker {
    pub(super) runtime: Arc<RuntimeEnv>,
    /// TTL-based cache for task execution data. Entries are automatically evicted after
    /// TASK_CACHE_TTI seconds. This prevents memory leaks from abandoned or incomplete queries
    /// while allowing concurrent access to task results across multiple partition requests.
    ///
    /// Only the coordinator channel inserts entries, already holding the task's setup, so a request
    /// that is cancelled or arrives after its task ended never leaves an entry behind.
    pub(crate) task_data_entries: Arc<TaskDataEntries>,
    /// Wakes the requests waiting in [Worker::registered_task] whenever a task is registered.
    task_registered: Arc<Notify>,
    pub(super) session_builder: Arc<dyn WorkerSessionBuilder + Send + Sync>,
    pub(crate) max_message_size: Option<usize>,
    pub(super) version: Cow<'static, str>,
}

impl Default for Worker {
    fn default() -> Self {
        let cache = Cache::builder().time_to_idle(TASK_CACHE_TTI).build();
        Self {
            runtime: Arc::new(RuntimeEnv::default()),
            task_data_entries: Arc::new(cache),
            task_registered: Arc::new(Notify::new()),
            session_builder: Arc::new(DefaultSessionBuilder),
            max_message_size: Some(usize::MAX),
            version: Cow::Borrowed(""),
        }
    }
}

impl Worker {
    /// Publishes the setup of the task `key` in the task cache and wakes every request waiting for
    /// it in [Worker::registered_task].
    ///
    /// # Errors
    ///
    /// Fails if `key` already has an entry, as a task is set up exactly once.
    pub(crate) async fn register_task(
        &self,
        key: TaskKey,
        task_data: ResultTaskData,
    ) -> Result<Arc<SingleWriteMultiRead<ResultTaskData>>> {
        let slot = Arc::new(SingleWriteMultiRead::new());
        slot.write(task_data)
            .map_err(|e| exec_datafusion_err!("{e}"))?;
        let entry = self
            .task_data_entries
            .entry(key)
            .or_insert_with(async { Arc::clone(&slot) })
            .await;
        if !entry.is_fresh() {
            return exec_err!("task {key:?} is already registered");
        }
        self.task_registered.notify_waiters();
        Ok(slot)
    }

    /// Returns the cache entry of the task `key`, waiting up to `timeout` for the coordinator to
    /// register it. Waiting does not create an entry, so a request that gives up, is cancelled or
    /// arrives after its task ended leaves the cache untouched.
    ///
    /// # Errors
    ///
    /// Fails if `key` is not registered within `timeout`.
    pub(crate) async fn registered_task(
        &self,
        key: TaskKey,
        timeout: Duration,
    ) -> Result<Arc<SingleWriteMultiRead<ResultTaskData>>> {
        // ponytail: one Notify wakes every waiting request on each registration; per-key waiters
        // if many requests routinely wait at once.
        let wait = async {
            loop {
                // Enabled before the lookup, so a registration between both is not missed.
                let registered = self.task_registered.notified();
                let mut registered = std::pin::pin!(registered);
                registered.as_mut().enable();
                if let Some(entry) = self.task_data_entries.get(&key).await {
                    return entry;
                }
                registered.await;
            }
        };
        tokio::time::timeout(timeout, wait).await.map_err(|_| {
            exec_datafusion_err!(
                "Worker::execute_task timed-out while waiting for the plan to be set by the coordinator"
            )
        })
    }

    /// Builds a [Worker] with a custom [WorkerSessionBuilder]. Use this
    /// method whenever you need to add custom stuff to the `SessionContext` that executes the query.
    pub fn from_session_builder(
        session_builder: impl WorkerSessionBuilder + Send + Sync + 'static,
    ) -> Self {
        Self {
            session_builder: Arc::new(session_builder),
            ..Default::default()
        }
    }

    /// Sets a [RuntimeEnv] to be used in all the queries this [Worker] will handle during
    /// its lifetime.
    pub fn with_runtime_env(mut self, runtime_env: Arc<RuntimeEnv>) -> Self {
        self.runtime = runtime_env;
        self
    }

    /// Set the maximum message size for FlightData chunks.
    ///
    /// Defaults to `usize::MAX` to minimize chunking overhead for internal communication.
    /// See [`FlightDataEncoderBuilder::with_max_flight_data_size`] for details.
    ///
    /// If you change this to a lower value, ensure you configure the server's
    /// max_encoding_message_size and max_decoding_message_size to at least 2x this value
    /// to allow for overhead. For most use cases, the default of `usize::MAX` is appropriate.
    ///
    /// [`FlightDataEncoderBuilder::with_max_flight_data_size`]: https://arrow.apache.org/rust/arrow_flight/encode/struct.FlightDataEncoderBuilder.html#structfield.max_flight_data_size
    pub fn with_max_message_size(mut self, size: usize) -> Self {
        self.max_message_size = Some(size);
        self
    }

    /// Sets a version string reported by the `GetWorkerInfo` gRPC endpoint.
    pub fn with_version(mut self, version: impl Into<Cow<'static, str>>) -> Self {
        self.version = version.into();
        self
    }

    /// Returns the version set by [Self::with_version].
    pub fn version(&self) -> &str {
        &self.version
    }

    /// Builds a [LocalWorkerContext] suitable to be injecting into a coordinating [SessionContext].
    /// Having a [LocalWorkerContext] present in the coordinating [SessionContext] is not strictly
    /// necessary, but it allows the planner to better colocate small stages near it, avoiding
    /// unnecessary network hops.
    pub fn to_local_worker_context(&self, self_url: Url) -> LocalWorkerContext {
        LocalWorkerContext {
            local_worker: self.clone(),
            self_url,
        }
    }

    /// Returns the number of cached task entries currently held by this worker.
    #[cfg(any(test, feature = "integration"))]
    pub async fn tasks_running(&self) -> usize {
        // Use `run_pending_tasks()` to migigate inaccuracy from potential stale
        // `entry_count()` task data.
        self.task_data_entries.run_pending_tasks().await;
        self.task_data_entries.entry_count() as usize
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    fn task_key() -> TaskKey {
        TaskKey {
            query_id: Uuid::new_v4(),
            stage_id: 0,
            task_number: 0,
        }
    }

    /// A request for a task that is never registered, or that is registered only after the
    /// request was cancelled, as when its query aborted or the task already ended, must not leave
    /// a cache entry behind.
    #[tokio::test]
    async fn waiting_for_an_unregistered_task_leaves_no_entry() {
        let worker = Worker::default();
        let key = task_key();

        let timed_out = worker.registered_task(key, Duration::from_millis(20)).await;
        assert!(timed_out.is_err());

        let cancelled = worker.registered_task(key, Duration::from_secs(10));
        assert!(
            tokio::time::timeout(Duration::from_millis(20), cancelled)
                .await
                .is_err()
        );

        assert_eq!(worker.tasks_running().await, 0);
    }

    /// A request that arrives before the coordinator registers the task resolves to the
    /// registered entry, and a second registration of the same task is refused.
    #[tokio::test]
    async fn a_waiting_request_resolves_to_the_registered_task() -> Result<()> {
        let worker = Worker::default();
        let key = task_key();
        let failed_setup = || Err(Arc::new(exec_datafusion_err!("setup failed")));

        let (waited, registered) = tokio::join!(
            worker.registered_task(key, Duration::from_secs(10)),
            async {
                tokio::task::yield_now().await;
                worker.register_task(key, failed_setup()).await
            }
        );

        registered?;
        let setup = waited?.read(Duration::from_secs(1)).await;
        let Ok(Err(err)) = setup else {
            panic!("the waiting request did not observe the registered setup");
        };
        assert!(err.to_string().contains("setup failed"));
        assert!(worker.register_task(key, failed_setup()).await.is_err());
        assert_eq!(worker.tasks_running().await, 1);
        Ok(())
    }
}
