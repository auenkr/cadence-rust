//! Real `QueueExecProvider` (Go `historyEngineFactory.CreateEngine` queue part plus the
//! handler-level `task.NewProcessor` / `task.NewRateLimitedProcessor`).
//!
//! * One shared task processor per service: priority assigner -> weighted round robin scheduler
//!   -> parallel task processor, wrapped by the task rate limiter (Go `handler.Start`).
//! * Per shard: queue shard context, task allocator, redispatcher factory and the active and
//!   per-remote-cluster standby executors of the transfer and timer categories.
//!
//! Known deviations / gaps (see memory/history-queueexec-assembly-20261111.md):
//! * The scheduler is selected like Go `NewProcessor`: hierarchical weighted round robin when
//!   `EnableHierarchicalWeightedRoundRobinTaskScheduler` is set (default), flat otherwise.
//! * The shard `TaskReinjector` is bound to `ShardTaskReinjector`; on SQL it fails with Go's
//!   "create history tasks not implemented for SQL" after the closed/domain checks.
//! * Timer standby workflow loading is real (`EngineTimerWorkflow` as `StandbyTimerWorkflow`).
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock, Weak};

use async_trait::async_trait;
use futures_util::FutureExt;

use super::controller::ShardRegistry;
use super::env::ShardBuildCtx;
use super::queue_allocator_adapters::{
    new_history_task_allocator, HistoryQueueActiveClusterManager, HistoryQueueDomainCache,
};
use super::queue_deps::{CleanupDepsImpl, TransferDepsImpl};
use super::queue_deps_standby::{TimerStandbyDepsImpl, TransferStandbyDepsImpl};
use super::queue_deps_timer_active::TimerActiveDepsImpl;
use super::queue_deps_transfer_active::TransferActiveDepsImpl;
use super::queue_exec::{CategoryExecutors, QueueExecCommon, TaskRedispatcherFactory};
use super::queue_factory::QueueExecProvider;
use super::queue_policy::{processor_config, queue_config};
use super::queue_v2_adapters::{V2ProcessorAdapter, V2QueueEnv};
use super::queue_v2_wiring::{queue_v2_config, QueueV2Exec, TracingV2Logger};
use super::queues::QueueExec;
use super::resender::HistoryResenderImpl;
use super::shard_adapters::{RealQueueShardContext, RealQueueV2ShardContext};
use super::shard_factory::{ShardClusterInfo, TaskShardContext};
use crate::config::Config;
use crate::queue::deps as q;
use crate::queue::processor_base::convert_dynamic_config_map_property_to_int_map;
use crate::queue::shard_deps::QueueShardContext;
use crate::replication::deps::{
    ClientBean, DomainCache as ReplDomainCache, HistoryClient, HistoryResender,
};
use crate::task::deps as t;
use crate::task::hierarchical_wrr::{
    HierarchicalWeightedRoundRobinTaskPoolOptions, HierarchicalWeightedRoundRobinTaskScheduler,
    WeightedKey as HierarchicalWeightedKey,
};
use crate::task::interface as ti;
use crate::task::parallel_processor::{
    CommonProcessor, CommonTask, ParallelTaskProcessor, ParallelTaskProcessorOptions, TaskRef,
    WeightedRoundRobinTaskScheduler, WeightedRoundRobinTaskSchedulerOptions,
};
use crate::task::priority_assigner::new_priority_assigner;
use crate::task::processor::{
    get_domain_priority_weight, new_processor, task_to_weighted_keys, DomainPriorityKey,
    SchedulerConfig, SchedulerKey,
};
use crate::task::rate_limited_processor::new_rate_limited_processor;
use crate::task::redispatcher::{new_redispatcher, RedispatcherOptions};
use crate::task::task_rate_limiter::new_rate_limiter;
use crate::wiring::persistence::queues::SqlExecutionManager;
use crate::wiring::persistence::queues::SqlQueueShardContext;
use crate::wiring::resources::metrics::Scope;
use crate::wiring::resources::replication_clients::ReplicationClientBean;

/// Go `config.Config` task scheduler properties used by `task.NewProcessor`.
pub struct SchedulerCfg(pub Arc<Config>);

impl SchedulerConfig for SchedulerCfg {
    fn enable_task_list_aware_task_scheduler_by_domain(&self, domain: &str) -> bool {
        (self.0.enable_task_list_aware_task_scheduler_by_domain)(domain)
    }
    fn task_list_nice_value(&self, domain: &str, task_list: &str) -> i32 {
        (self.0.task_list_nice_value)(domain, task_list) as i32
    }
    fn task_scheduler_domain_round_robin_weights(
        &self,
        domain: &str,
    ) -> t::Result<HashMap<i32, i32>> {
        let raw: HashMap<String, serde_json::Value> =
            (self.0.task_scheduler_domain_round_robin_weights)(domain)
                .into_iter()
                .collect();
        convert_dynamic_config_map_property_to_int_map(&raw)
            .map(|m| m.into_iter().map(|(k, v)| (k, v as i32)).collect())
            .map_err(t::TaskError::Other)
    }
}

/// `common/task.Task` over a history `task::Task`.
pub struct SchedTask(Arc<dyn ti::Task>);

impl SchedTask {
    pub fn wrap(task: Arc<dyn ti::Task>) -> TaskRef {
        Arc::new(Self(task))
    }
}

impl CommonTask for SchedTask {
    fn execute(&self) -> futures_util::future::BoxFuture<'_, Result<(), t::TaskError>> {
        async move { self.0.execute().await }.boxed()
    }
    fn handle_err(&self, err: t::TaskError) -> Option<t::TaskError> {
        self.0.handle_err(Some(err))
    }
    fn retry_err(&self, err: &t::TaskError) -> bool {
        self.0.retry_err(err)
    }
    fn ack(&self) {
        self.0.ack()
    }
    fn nack(&self, err: Option<t::TaskError>) {
        // task::Task::nack is async (redispatch / DLQ path); run it detached.
        let task = self.0.clone();
        tokio::spawn(async move { task.nack(err).await });
    }
    fn as_any(&self) -> Option<&dyn std::any::Any> {
        Some(self)
    }
}

/// Selected `task.Scheduler[Task]` (Go `NewProcessor`: hierarchical or flat weighted round robin).
enum SchedulerImpl {
    Flat(WeightedRoundRobinTaskScheduler<DomainPriorityKey>),
    Hierarchical(HierarchicalWeightedRoundRobinTaskScheduler<SchedulerKey>),
}

/// The scheduler as a history `task::Processor`.
pub struct SchedulerProcessor {
    scheduler: SchedulerImpl,
}

#[async_trait]
impl t::Daemon for SchedulerProcessor {
    async fn start(&self) {
        match &self.scheduler {
            SchedulerImpl::Flat(s) => t::Daemon::start(s).await,
            SchedulerImpl::Hierarchical(s) => t::Daemon::start(s).await,
        }
    }
    async fn stop(&self) {
        match &self.scheduler {
            SchedulerImpl::Flat(s) => t::Daemon::stop(s).await,
            SchedulerImpl::Hierarchical(s) => t::Daemon::stop(s).await,
        }
    }
}

#[async_trait]
impl ti::Processor for SchedulerProcessor {
    async fn submit(&self, task: Arc<dyn ti::Task>) -> t::Result<()> {
        let task = SchedTask::wrap(task);
        match &self.scheduler {
            SchedulerImpl::Flat(s) => s
                .submit(task)
                .await
                .map_err(|e| t::TaskError::Other(e.to_string())),
            SchedulerImpl::Hierarchical(s) => s
                .submit(task)
                .await
                .map_err(|e| t::TaskError::Other(e.to_string())),
        }
    }
    async fn try_submit(&self, task: Arc<dyn ti::Task>) -> t::Result<bool> {
        let task = SchedTask::wrap(task);
        match &self.scheduler {
            SchedulerImpl::Flat(s) => s
                .try_submit(task)
                .map_err(|e| t::TaskError::Other(e.to_string())),
            SchedulerImpl::Hierarchical(s) => s
                .try_submit(task)
                .await
                .map_err(|e| t::TaskError::Other(e.to_string())),
        }
    }
}

fn domain_priority_key(task: &TaskRef) -> DomainPriorityKey {
    match task.as_any().and_then(|a| a.downcast_ref::<SchedTask>()) {
        Some(s) => DomainPriorityKey {
            domain_id: s.0.get_domain_id().to_string(),
            priority: s.0.priority(),
        },
        None => DomainPriorityKey {
            domain_id: String::new(),
            priority: 0,
        },
    }
}

/// Builds scheduler + parallel processor (Go `NewParallelTaskProcessor` and
/// `NewWeightedRoundRobinTaskScheduler`) and returns `(task_processor, scheduler)`.
pub fn build_scheduler(
    config: Arc<Config>,
    domains: Arc<dyn t::DomainCache>,
    logger: t::Logger,
    time_source: Arc<dyn t::TimeSource>,
    workers: crate::config_collection::Prop<i64>,
) -> (Arc<ParallelTaskProcessor>, Arc<SchedulerProcessor>) {
    let task_processor = Arc::new(ParallelTaskProcessor::new(ParallelTaskProcessorOptions {
        queue_size: 1,
        worker_count: Arc::new(move || workers().max(0) as usize),
        retry_policy: t::create_task_processing_retry_policy(),
    }));
    let cfg = Arc::new(SchedulerCfg(config.clone()));
    let scheduler = if (config.enable_hierarchical_weighted_round_robin_task_scheduler)() {
        let key_logger = logger;
        let key_domains = domains;
        SchedulerImpl::Hierarchical(HierarchicalWeightedRoundRobinTaskScheduler::new(
            time_source,
            task_processor.clone() as Arc<dyn CommonProcessor>,
            HierarchicalWeightedRoundRobinTaskPoolOptions {
                buffer_size: (config.task_scheduler_queue_size)().max(0) as usize,
                task_to_weighted_keys_fn: Arc::new(move |task: &TaskRef| {
                    match task.as_any().and_then(|a| a.downcast_ref::<SchedTask>()) {
                        Some(s) => task_to_weighted_keys(
                            s.0.as_ref(),
                            cfg.as_ref(),
                            key_domains.as_ref(),
                            &key_logger,
                        )
                        .into_iter()
                        .map(|k| HierarchicalWeightedKey {
                            key: k.key,
                            weight: k.weight as i64,
                        })
                        .collect(),
                        None => Vec::new(),
                    }
                }),
            },
        ))
    } else {
        let weight_logger = logger;
        SchedulerImpl::Flat(WeightedRoundRobinTaskScheduler::new(
            task_processor.clone() as Arc<dyn CommonProcessor>,
            WeightedRoundRobinTaskSchedulerOptions {
                queue_size: (config.task_scheduler_queue_size)().max(1) as usize,
                dispatcher_count: (config.task_scheduler_dispatcher_count)().max(1) as usize,
                task_to_channel_key_fn: Arc::new(domain_priority_key),
                channel_key_to_weight_fn: Arc::new(move |k: &DomainPriorityKey| {
                    get_domain_priority_weight(&weight_logger, cfg.as_ref(), domains.as_ref(), k)
                        .max(0) as usize
                }),
            },
        ))
    };
    (task_processor, Arc::new(SchedulerProcessor { scheduler }))
}

/// `shard.Controller` view used by the task rate limiter: number of owned shards.
pub struct RegistryShardController(Arc<OnceLock<Weak<ShardRegistry>>>);

impl t::ShardController for RegistryShardController {
    fn num_shards(&self) -> usize {
        self.0
            .get()
            .and_then(Weak::upgrade)
            .map(|r| r.owned_shard_ids().len())
            .unwrap_or(0)
    }
}

struct Shared {
    processor: Arc<dyn ti::Processor>,
    /// Dedicated processor of the visibility queue (Go `handler.visibilityTaskProcessor`).
    visibility_processor: Arc<dyn ti::Processor>,
    resender: Arc<dyn HistoryResender>,
}

/// `QueueExecProvider` wiring the real task processor and executors.
pub struct HistoryQueueExecProvider {
    history: Arc<dyn HistoryClient>,
    registry: Arc<OnceLock<Weak<ShardRegistry>>>,
    shared: Mutex<Option<Arc<Shared>>>,
}

impl HistoryQueueExecProvider {
    pub fn new(history: Arc<dyn HistoryClient>) -> Arc<Self> {
        Arc::new(Self {
            history,
            registry: Arc::new(OnceLock::new()),
            shared: Mutex::new(None),
        })
    }

    /// Must be called once after the `ShardRegistry` has been built (history client calls).
    pub fn bind(&self, registry: &Arc<ShardRegistry>) {
        let _ = self.registry.set(Arc::downgrade(registry));
    }

    /// Stops the service level task processor (Go `handler.Stop`).
    pub async fn stop(&self) {
        let shared = self.shared.lock().unwrap().take();
        if let Some(s) = shared {
            s.processor.stop().await;
            s.visibility_processor.stop().await;
        }
    }

    fn shared(&self, ctx: &ShardBuildCtx) -> anyhow::Result<Arc<Shared>> {
        let mut guard = self.shared.lock().unwrap();
        if let Some(s) = guard.as_ref() {
            return Ok(s.clone());
        }
        let env = &ctx.env;
        let handle = tokio::runtime::Handle::try_current().map_err(|e| {
            anyhow::anyhow!("starting the history task processor needs a tokio runtime: {e}")
        })?;
        let logger = t::Logger::new();
        let domains: Arc<dyn t::DomainCache> = env.domain_cache.clone();
        let (task_processor, scheduler) = build_scheduler(
            env.config.clone(),
            domains.clone(),
            logger.clone(),
            env.clock.clone() as Arc<dyn t::TimeSource>,
            env.config.task_scheduler_worker_count.clone(),
        );
        let assigner = new_priority_assigner(
            env.cluster.metadata().current_cluster_name.clone(),
            domains.clone(),
            env.active_cluster_manager.clone(),
            logger.clone(),
            env.metrics.clone(),
            env.config_adapter.clone(),
        );
        let base = new_processor(assigner, task_processor, scheduler, logger.clone());
        let limiter = new_rate_limiter(
            logger,
            env.metrics.clone(),
            domains,
            env.config_adapter.clone(),
            Arc::new(RegistryShardController(self.registry.clone())),
        );
        let processor = new_rate_limited_processor(base, limiter.clone());
        handle.block_on(processor.start());

        // Go `newVisibilityTaskProcessor`: the visibility queue has its own workers and priority
        // assigner, so a visibility backlog doesn't take workers from transfer and timer tasks or
        // use up the per-domain priority budget of the shared processor. It shares the rate
        // limiter, so visibility tasks still count against the domain's task scheduling budget.
        let visibility_logger = t::Logger::new();
        let (visibility_task_processor, visibility_scheduler) = build_scheduler(
            env.config.clone(),
            env.domain_cache.clone() as Arc<dyn t::DomainCache>,
            visibility_logger.clone(),
            env.clock.clone() as Arc<dyn t::TimeSource>,
            env.config.visibility_task_scheduler_worker_count.clone(),
        );
        let visibility_assigner = new_priority_assigner(
            env.cluster.metadata().current_cluster_name.clone(),
            env.domain_cache.clone() as Arc<dyn t::DomainCache>,
            env.active_cluster_manager.clone(),
            visibility_logger.clone(),
            env.metrics.clone(),
            env.config_adapter.clone(),
        );
        let visibility_base = new_processor(
            visibility_assigner,
            visibility_task_processor,
            visibility_scheduler,
            visibility_logger,
        );
        let visibility_processor = new_rate_limited_processor(visibility_base, limiter);
        handle.block_on(visibility_processor.start());

        let bean: Arc<dyn ClientBean> = Arc::new(ReplicationClientBean::new(
            self.history.clone(),
            env.cluster.metadata().clone(),
            "cadence-history",
        ));
        let repl_domains: Arc<dyn ReplDomainCache> = env.domain_cache.clone();
        let resender: Arc<dyn HistoryResender> = Arc::new(HistoryResenderImpl::new(
            repl_domains,
            bean,
            self.history.clone(),
        ));
        let shared = Arc::new(Shared {
            processor,
            visibility_processor,
            resender,
        });
        *guard = Some(shared.clone());
        Ok(shared)
    }
}

impl QueueExecProvider for HistoryQueueExecProvider {
    fn queue_exec(&self, ctx: &ShardBuildCtx) -> anyhow::Result<Option<QueueExec>> {
        let shared = self.shared(ctx)?;
        let env = ctx.env.clone();
        let config = env.config.clone();
        let logger = t::Logger::new();
        let registry = self.registry.get().and_then(Weak::upgrade);

        let task_shard = TaskShardContext::new(env.clone(), ctx.shard.clone());
        task_shard.reinjector.bind(
            crate::wiring::assembly::shard_factory::ShardTaskReinjector::new(
                ctx.shard.clone(),
                env.clone(),
            ),
        );
        let task_shard_dyn: Arc<dyn t::ShardContext> = task_shard;
        let tasks = Arc::new(SqlQueueShardContext::new(
            env.persistence.executions.clone(),
            ctx.shard.shard_id(),
            config.range_size_bits,
            config.enable_debug_mode,
        ));
        let queue_shard = RealQueueShardContext::new(
            ctx.shard.clone(),
            tasks,
            Arc::new(ShardClusterInfo::from_env(&env)),
            processor_config(&config),
            queue_config(&config),
            Arc::new(HistoryQueueDomainCache::new(env.domain_cache.clone())),
            Arc::new(HistoryQueueActiveClusterManager::new(
                env.active_cluster_manager.clone(),
            )),
        );
        let allocator_factory: Arc<
            dyn Fn() -> Arc<dyn crate::queue::task_allocator::TaskAllocator> + Send + Sync,
        > = {
            let cluster = env.cluster.metadata().current_cluster_name.clone();
            let domains = env.domain_cache.clone();
            let manager = env.active_cluster_manager.clone();
            Arc::new(move || {
                new_history_task_allocator(cluster.clone(), domains.clone(), manager.clone())
                    as Arc<dyn crate::queue::task_allocator::TaskAllocator>
            })
        };

        let redispatcher_factory: TaskRedispatcherFactory = {
            let processor = shared.processor.clone();
            let clock = env.clock.clone();
            let registry = env.metrics_registry.clone();
            let config = config.clone();
            let logger = logger.clone();
            Arc::new(move |queue_type: ti::QueueType| {
                let interval = match queue_type {
                    ti::QueueType::ActiveTransfer | ti::QueueType::ActiveTimer => {
                        config.active_task_redispatch_interval.clone()
                    }
                    _ => config.standby_task_redispatch_interval.clone(),
                };
                new_redispatcher(
                    processor.clone(),
                    clock.clone() as Arc<dyn t::TimeSource>,
                    &RedispatcherOptions {
                        task_redispatch_interval: interval,
                    },
                    logger.clone(),
                    Arc::new(Scope::new(
                        registry.clone(),
                        "HistoryTaskRedispatcher",
                        Vec::new(),
                    )) as Arc<dyn t::MetricsScope>,
                )
            })
        };
        let critical = config.task_critical_retry_count.clone();
        let critical_retry_count: t::IntPropertyFn = Arc::new(move || critical() as i32);

        let remote_clusters = queue_shard.remote_cluster_names();

        // Transfer executors.
        let dlq_writer = Arc::new(
            crate::wiring::persistence::task_dlq::ShardedTaskDlqWriter::new(
                env.persistence.task_dlq_writer.clone(),
            ),
        );
        let transfer_deps = TransferDepsImpl::new(env.clone(), dlq_writer.clone());
        let active_deps = TransferActiveDepsImpl::new(env.clone(), ctx.cache.clone());
        if let Some(r) = &registry {
            active_deps.bind(r);
        }
        let transfer_active =
            crate::task::transfer_active_task_executor::new_transfer_active_task_executor(
                crate::task::transfer_task_executor_base::new_transfer_task_executor_base(
                    task_shard_dyn.clone(),
                    transfer_deps.clone(),
                    logger.clone(),
                ),
                active_deps,
            );
        let mut transfer_standby = HashMap::new();
        for cluster in &remote_clusters {
            transfer_standby.insert(
                cluster.clone(),
                crate::task::transfer_standby_task_executor::new_transfer_standby_task_executor(
                    crate::task::transfer_task_executor_base::new_transfer_task_executor_base(
                        task_shard_dyn.clone(),
                        transfer_deps.clone(),
                        logger.clone(),
                    ),
                    cluster.clone(),
                    TransferStandbyDepsImpl::new(
                        env.clone(),
                        ctx.shard.clone(),
                        ctx.cache.clone(),
                        shared.resender.clone(),
                        dlq_writer.clone(),
                    ),
                ),
            );
        }

        // Timer executors.
        let cleanup = CleanupDepsImpl::new(env.clone(), ctx.cache.clone());
        let timer_base = || {
            crate::task::timer_task_executor_base::new_timer_task_executor_base(
                task_shard_dyn.clone(),
                cleanup.clone(),
                logger.clone(),
                env.metrics.clone(),
            )
        };
        let timer_active = crate::task::timer_active_task_executor::new_timer_active_task_executor(
            timer_base(),
            TimerActiveDepsImpl::new(env.clone(), ctx.cache.clone(), transfer_deps.clone()),
        );
        let mut timer_standby = HashMap::new();
        for cluster in &remote_clusters {
            timer_standby.insert(
                cluster.clone(),
                crate::task::timer_standby_task_executor::new_timer_standby_task_executor(
                    timer_base(),
                    cluster.clone(),
                    TimerStandbyDepsImpl::new(
                        env.clone(),
                        ctx.shard.clone(),
                        ctx.cache.clone(),
                        shared.resender.clone(),
                        dlq_writer.clone(),
                    ),
                ),
            );
        }

        // Queue v2 (Go `queuev2.New{Transfer,Timer}QueueFactory`): executor wrapper over the active
        // executor and a standby executor for the current cluster, as Go `createQueuev2` builds.
        let current_cluster = env.cluster.metadata().current_cluster_name.clone();
        let transfer_wrapper = crate::task::executor_wrapper::new_executor_wrapper(
            current_cluster.clone(),
            task_shard_dyn.get_active_cluster_manager(),
            transfer_active.clone(),
            crate::task::transfer_standby_task_executor::new_transfer_standby_task_executor(
                crate::task::transfer_task_executor_base::new_transfer_task_executor_base(
                    task_shard_dyn.clone(),
                    transfer_deps.clone(),
                    logger.clone(),
                ),
                current_cluster.clone(),
                TransferStandbyDepsImpl::new(
                    env.clone(),
                    ctx.shard.clone(),
                    ctx.cache.clone(),
                    shared.resender.clone(),
                    dlq_writer.clone(),
                ),
            ),
            logger.clone(),
        );
        let timer_wrapper = crate::task::executor_wrapper::new_executor_wrapper(
            current_cluster.clone(),
            task_shard_dyn.get_active_cluster_manager(),
            timer_active.clone(),
            crate::task::timer_standby_task_executor::new_timer_standby_task_executor(
                timer_base(),
                current_cluster.clone(),
                TimerStandbyDepsImpl::new(
                    env.clone(),
                    ctx.shard.clone(),
                    ctx.cache.clone(),
                    shared.resender.clone(),
                    dlq_writer.clone(),
                ),
            ),
            logger.clone(),
        );
        let v2_shard = RealQueueV2ShardContext::new(
            ctx.shard.clone(),
            Arc::new(SqlExecutionManager::new(
                env.persistence.executions.clone(),
                ctx.shard.shard_id(),
            )),
            env.clock.clone() as Arc<dyn crate::queuev2::deps::TimeSource>,
            Arc::new(queue_v2_config(&config)),
            TracingV2Logger::new(),
            env.metrics.clone() as Arc<dyn crate::queuev2::deps::MetricsClient>,
            Arc::new(ShardClusterInfo::from_env(&env)),
        );
        let v2_env = Arc::new(V2QueueEnv {
            task_shard: task_shard_dyn.clone(),
            task_processor: shared.processor.clone(),
            logger: logger.clone(),
            critical_retry_count: critical_retry_count.clone(),
            rescheduler_scope: Arc::new(Scope::new(
                env.metrics_registry.clone(),
                "TaskRescheduler",
                Vec::new(),
            )) as Arc<dyn t::MetricsScope>,
        });
        // Visibility queue executor (Go `task.NewVisibilityTaskExecutor`): serves active and
        // standby domains alike, so it is not wrapped in an executor wrapper.
        let visibility_active_deps = TransferActiveDepsImpl::new(env.clone(), ctx.cache.clone());
        if let Some(r) = &registry {
            visibility_active_deps.bind(r);
        }
        let visibility_executor =
            crate::task::visibility_task_executor::new_visibility_task_executor(
                crate::task::transfer_task_executor_base::new_transfer_task_executor_base(
                    task_shard_dyn.clone(),
                    transfer_deps.clone(),
                    logger.clone(),
                ),
                visibility_active_deps,
            );
        let v2 = QueueV2Exec {
            shard: v2_shard,
            env: v2_env,
            processor: V2ProcessorAdapter::new(shared.processor.clone()),
            transfer_executor: transfer_wrapper,
            timer_executor: timer_wrapper,
            visibility_processor: V2ProcessorAdapter::new(shared.visibility_processor.clone()),
            visibility_executor,
        };

        let common = QueueExecCommon {
            queue_shard,
            task_shard: task_shard_dyn,
            task_processor: shared.processor.clone(),
            task_allocator_factory: allocator_factory,
            metrics: Arc::new(Scope::new(
                env.metrics_registry.clone(),
                "HistoryQueueProcessor",
                Vec::new(),
            )) as Arc<dyn q::MetricsScope>,
            redispatcher_factory,
            critical_retry_count,
            logger,
        };
        Ok(Some(QueueExec {
            common,
            transfer: CategoryExecutors {
                active: transfer_active,
                standby: transfer_standby,
            },
            timer: CategoryExecutors {
                active: timer_active,
                standby: timer_standby,
            },
            v2: Some(v2),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config_collection::{Collection, InMemoryClient};
    use serde_json::json;

    fn config(client: &Arc<InMemoryClient>) -> Arc<Config> {
        Arc::new(Config::new(
            &Collection::new(client.clone()),
            4,
            4 << 20,
            false,
            "host",
        ))
    }

    #[test]
    fn scheduler_config_tracks_dynamic_domain_weights() {
        let client = Arc::new(InMemoryClient::new());
        let cfg = SchedulerCfg(config(&client));
        let weights = cfg.task_scheduler_domain_round_robin_weights("d").unwrap();
        assert_eq!(weights.get(&1), Some(&500));
        client.update_value(
            "history.taskSchedulerDomainRoundRobinWeight",
            json!({"1": 7}),
        );
        let weights = cfg.task_scheduler_domain_round_robin_weights("d").unwrap();
        assert_eq!(weights.get(&1), Some(&7));
        assert!(!weights.contains_key(&9));
        client.update_value(
            "history.taskSchedulerDomainRoundRobinWeight",
            json!({"x": 7}),
        );
        assert!(cfg.task_scheduler_domain_round_robin_weights("d").is_err());
    }

    #[test]
    fn unbound_registry_has_no_shards() {
        let ctl = RegistryShardController(Arc::new(OnceLock::new()));
        assert_eq!(t::ShardController::num_shards(&ctl), 0);
    }

    struct NoDomains;
    impl t::DomainCache for NoDomains {
        fn get_domain_by_id(&self, _id: &str) -> t::Result<Arc<t::DomainCacheEntry>> {
            Err(t::TaskError::EntityNotExists("none".into()))
        }
        fn get_domain(&self, _name: &str) -> t::Result<Arc<t::DomainCacheEntry>> {
            Err(t::TaskError::EntityNotExists("none".into()))
        }
        fn get_domain_name(&self, _id: &str) -> t::Result<String> {
            Err(t::TaskError::EntityNotExists("none".into()))
        }
    }

    #[tokio::test]
    async fn scheduler_constructs_and_start_stop_is_idempotent() {
        let client = Arc::new(InMemoryClient::new());
        let (processor, scheduler) = build_scheduler(
            config(&client),
            Arc::new(NoDomains),
            t::Logger::new(),
            Arc::new(t::RealTimeSource),
            config(&client).task_scheduler_worker_count.clone(),
        );
        t::Daemon::start(processor.as_ref()).await;
        t::Daemon::start(scheduler.as_ref()).await;
        t::Daemon::start(scheduler.as_ref()).await;
        t::Daemon::stop(scheduler.as_ref()).await;
        t::Daemon::stop(scheduler.as_ref()).await;
        t::Daemon::stop(processor.as_ref()).await;
    }
}
