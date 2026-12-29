//! [`GkThreadPool`] through [`BlockingExecutor`], by the public API.

use std::{sync::Arc, time::Duration};

use adaptif_gatotkaca_threadpool::{BlockingExecutor, GkThreadPool, JoinError};

async fn double<E: BlockingExecutor>(executor: &E, n: u32) -> Option<u32> {
    executor.spawn(move || n * 2).await.ok()
}

async fn run(executor: impl BlockingExecutor) -> Option<u32> {
    executor.spawn(|| 5).await.ok()
}

fn state(executor: impl BlockingExecutor) -> (bool, bool) {
    (executor.is_my_pool(), executor.is_shutdown())
}

// The re-export is the interface crate's trait, not a second one.
const _: fn() = || {
    fn takes<E: adaptif_gatotkaca_threadpool_interface::BlockingExecutor>() {}
    takes::<GkThreadPool>();
};

#[test]
fn the_pool_implements_the_interface() {
    fn same_error<E: BlockingExecutor<Error = JoinError>>(_: &E) {}

    let pool = GkThreadPool::new(2);
    same_error(&pool);
    assert_eq!(futures::executor::block_on(double(&pool, 21)), Some(42));
    let mandatory = futures::executor::block_on(BlockingExecutor::spawn_mandatory(&pool, || 7));
    assert_eq!(mandatory.unwrap(), 7);
}

#[test]
fn impl_parameter_takes_the_pool() {
    let pool = GkThreadPool::new(2);
    futures::executor::block_on(async {
        assert_eq!(run(&pool).await, Some(5));
        assert_eq!(run(pool.clone()).await, Some(5));
        assert_eq!(run(Arc::new(pool.clone())).await, Some(5));
        assert_eq!(run(pool).await, Some(5));
    });
}

#[test]
fn pool_ownership_and_shutdown_through_the_interface() {
    let pool = GkThreadPool::new(1);
    let clone = pool.clone();
    assert_eq!(state(&pool), (true, false));
    assert_eq!(state(&clone), (false, false));
    assert_eq!(state(Arc::new(clone.clone())), (false, false));
    assert!(pool.shutdown_timeout(Duration::from_secs(5)));
    assert_eq!(state(&pool), (true, true));
    assert_eq!(state(clone), (false, true));
}
