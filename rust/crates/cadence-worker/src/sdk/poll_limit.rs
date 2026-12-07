use std::future::Future;

use tokio::sync::Semaphore;

/// Hold the poll permit only for the RPC. The calling slot stays occupied
/// through task processing, so it can start another poll only when free.
pub(super) async fn poll_with_limit<T>(
    limit: Option<&Semaphore>,
    request: impl Future<Output = Result<T, tonic::Status>>,
) -> anyhow::Result<T> {
    let _permit = match limit {
        Some(limit) => Some(limit.acquire().await?),
        None => None,
    };
    Ok(request.await?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;
    use std::task::{Context, Waker};

    #[tokio::test]
    async fn scanner_poll_permits_are_reused_while_tasks_are_processing() {
        use crate::service::{SCANNER_POLLERS_PER_TASK_TYPE, SCANNER_TASK_SLOTS_PER_TASK_TYPE};

        let limit = Semaphore::new(SCANNER_POLLERS_PER_TASK_TYPE);
        let responses = Semaphore::new(0);
        let polls_started = Cell::new(0);
        let tasks_processing = Cell::new(0);
        let mut slots: Vec<_> = (0..SCANNER_TASK_SLOTS_PER_TASK_TYPE)
            .map(|_| {
                Box::pin(async {
                    poll_with_limit(Some(&limit), async {
                        polls_started.set(polls_started.get() + 1);
                        responses.acquire().await.unwrap().forget();
                        Ok(())
                    })
                    .await
                    .unwrap();
                    tasks_processing.set(tasks_processing.get() + 1);
                    std::future::pending::<()>().await;
                })
            })
            .collect();
        let mut cx = Context::from_waker(Waker::noop());

        // Manually drive all slots to each blocking point so the assertions
        // do not depend on scheduler timing or an RPC deadline.
        for completed in (0..SCANNER_TASK_SLOTS_PER_TASK_TYPE)
            .step_by(SCANNER_POLLERS_PER_TASK_TYPE)
        {
            for slot in &mut slots {
                assert!(slot.as_mut().poll(&mut cx).is_pending());
            }
            assert_eq!(polls_started.get() - tasks_processing.get(), 2);
            assert_eq!(tasks_processing.get(), completed);
            responses.add_permits(SCANNER_POLLERS_PER_TASK_TYPE);
        }
        for slot in &mut slots {
            assert!(slot.as_mut().poll(&mut cx).is_pending());
        }
        assert_eq!(polls_started.get(), 10);
        assert_eq!(tasks_processing.get(), 10);
    }
}
