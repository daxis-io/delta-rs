use super::*;
use datafusion::execution::{
    config::SessionConfig,
    memory_pool::{GreedyMemoryPool, MemoryPool},
    runtime_env::RuntimeEnvBuilder,
};
use datafusion_datasource_parquet::DefaultParquetFileReaderFactory;
use datafusion_executor::qualification_fixture::{FixtureStore, LogVariant};
use std::{
    cell::Cell,
    sync::atomic::{AtomicBool, Ordering},
};

fn caller(store: Arc<FixtureStore>) -> (SessionContext, Arc<GreedyMemoryPool>) {
    let pool = Arc::new(GreedyMemoryPool::new(64 << 20));
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(pool.clone())
        .build_arc()
        .unwrap();
    let config = datafusion_executor::qualification_fixture::register(
        store.clone(),
        SessionConfig::new(),
        runtime.as_ref(),
    )
    .with_extension(Arc::new(ParquetFileReaderFactoryResolver::new(Arc::new(
        DefaultParquetFileReaderFactory::new(store),
    ))));
    (SessionContext::new_with_config_rt(config, runtime), pool)
}

fn assert_cancelled(result: Result<Arc<DeltaTableProvider>>) {
    let error = result.unwrap_err();
    assert!(
        matches!(error, DataFusionError::External(ref source)
        if matches!(source.downcast_ref::<delta_kernel::Error>(), Some(delta_kernel::Error::Cancelled))),
        "{error:?}"
    );
}

#[test]
fn cancellation_at_every_observed_handoff_releases_leases() {
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let root = url::Url::parse("memory:///table/").unwrap();
        let (session, pool) = caller(Arc::new(FixtureStore::new(LogVariant::Valid)));
        let checks = Cell::new(0);
        let provider =
            open_with_cancellation(&root, None, &session, TaskLimits::qualification(), || {
                checks.set(checks.get() + 1);
                false
            })
            .await
            .unwrap();
        assert_eq!(provider.version(), 1);
        drop(provider);
        assert_eq!(pool.reserved(), 0);
        // Enumerate the complete open, including snapshot, scan and final conversion checks.
        for stop in 1..=checks.get() {
            let store = Arc::new(FixtureStore::new(LogVariant::Valid));
            let (session, pool) = caller(store.clone());
            let current = Cell::new(0);
            let result =
                open_with_cancellation(&root, None, &session, TaskLimits::qualification(), || {
                    current.set(current.get() + 1);
                    current.get() == stop
                })
                .await;
            assert_cancelled(result);
            assert_eq!(current.get(), stop);
            assert_eq!(pool.reserved(), 0, "cancel at check {stop}");
            assert_eq!(store.pending.load(Ordering::SeqCst), 0);
            assert_eq!(store.ordinary_gets.load(Ordering::SeqCst), 0);
            if stop == 1 {
                assert_eq!(store.lists.load(Ordering::SeqCst), 0);
            }
            let recovered = open(
                &url::Url::parse("memory:///table/").unwrap(),
                None,
                &session,
                TaskLimits::qualification(),
            )
            .await
            .unwrap();
            assert_eq!(recovered.version(), 1);
            drop(recovered);
            assert_eq!(pool.reserved(), 0);
        }
    });
}

#[test]
fn cancellation_with_a_pending_host_effect_stops_before_reading_logs() {
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let store = Arc::new(FixtureStore::new(LogVariant::Valid));
        let (session, pool) = caller(store.clone());
        let cancelled = AtomicBool::new(false);
        let root = url::Url::parse("memory:///table/").unwrap();
        let opening =
            open_with_cancellation(&root, None, &session, TaskLimits::qualification(), || {
                cancelled.load(Ordering::SeqCst)
            });
        futures::pin_mut!(opening);
        assert!(futures::poll!(opening.as_mut()).is_pending());
        assert!(store.pending.load(Ordering::SeqCst) > 0);
        cancelled.store(true, Ordering::SeqCst);
        assert_cancelled(opening.await);
        assert_eq!(store.pending.load(Ordering::SeqCst), 0);
        assert_eq!(store.reads[0].load(Ordering::SeqCst), 0);
        assert_eq!(store.reads[1].load(Ordering::SeqCst), 0);
        assert_eq!(pool.reserved(), 0);
    });
}
