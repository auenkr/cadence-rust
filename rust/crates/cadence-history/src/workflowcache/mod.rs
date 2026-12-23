//! Per-workflow external and internal rate limiter cache.
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
pub const ERR_DOMAIN_NAME: &str = "failed to get domain name from domainID";
pub const ERR_CACHE_INSERT: &str = "Failed to insert new value into cache";
/// Domain lookup errors intentionally fail open, matching Go WFCache.
pub trait DomainNames: Send + Sync {
    fn domain_name(&self, domain_id: &str) -> Result<String, String>;
}
pub trait Limiter: Send + Sync {
    fn allow(&self) -> bool;
}
pub trait LimiterFactory: Send + Sync {
    fn limiter(&self, domain_name: &str) -> Arc<dyn Limiter>;
}
pub trait WorkflowCacheObserver: Send + Sync {
    fn cache_size(&self, _size: usize) {}
    fn per_workflow_request_count(&self, _domain_name: &str, _kind: RequestKind, _count: i32) {}
    fn rate_limited(
        &self,
        _domain_id: &str,
        _workflow_id: &str,
        _domain_name: &str,
        _kind: RequestKind,
    ) {
    }
    fn unexpected_error(&self, _domain_id: &str, _workflow_id: &str, _message: &str) {}
}
struct NoopObserver;
impl WorkflowCacheObserver for NoopObserver {}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestKind {
    External,
    Internal,
}
struct Item {
    external: Arc<dyn Limiter>,
    internal: Arc<dyn Limiter>,
    last_access: Instant,
    created: Instant,
    external_count: WorkflowIdCountMetric,
    internal_count: WorkflowIdCountMetric,
}
pub struct WorkflowCache {
    domains: Arc<dyn DomainNames>,
    external_factory: Arc<dyn LimiterFactory>,
    internal_factory: Arc<dyn LimiterFactory>,
    items: Mutex<CacheState>,
    ttl: Duration,
    max_count: usize,
    observer: Arc<dyn WorkflowCacheObserver>,
}
struct CacheState {
    items: HashMap<(String, String), Item>,
    next_expiration_sweep: Instant,
}
fn sweep_expired_if_due(cache: &mut CacheState, now: Instant, ttl: Duration) {
    if now >= cache.next_expiration_sweep {
        cache
            .items
            .retain(|_, item| ttl.is_zero() || now.duration_since(item.created) <= ttl);
        cache.next_expiration_sweep = now + Duration::from_secs(1);
    }
}
impl WorkflowCache {
    pub fn new(
        domains: Arc<dyn DomainNames>,
        external_factory: Arc<dyn LimiterFactory>,
        internal_factory: Arc<dyn LimiterFactory>,
        ttl: Duration,
        max_count: usize,
    ) -> Self {
        Self {
            domains,
            external_factory,
            internal_factory,
            items: Mutex::new(CacheState {
                items: HashMap::new(),
                next_expiration_sweep: Instant::now(),
            }),
            ttl,
            max_count,
            observer: Arc::new(NoopObserver),
        }
    }
    pub fn with_observer(mut self, observer: Arc<dyn WorkflowCacheObserver>) -> Self {
        self.observer = observer;
        self
    }
    pub fn allow_external(&self, domain_id: &str, workflow_id: &str) -> bool {
        self.allow(domain_id, workflow_id, RequestKind::External)
    }
    pub fn allow_internal(&self, domain_id: &str, workflow_id: &str) -> bool {
        self.allow(domain_id, workflow_id, RequestKind::Internal)
    }
    pub fn allow(&self, domain_id: &str, workflow_id: &str, kind: RequestKind) -> bool {
        let domain_name = match self.domains.domain_name(domain_id) {
            Ok(name) => name,
            Err(_) => {
                self.observer
                    .unexpected_error(domain_id, workflow_id, ERR_DOMAIN_NAME);
                return true;
            }
        };
        self.observer.cache_size(self.size());
        let key = (domain_name.clone(), workflow_id.to_owned());
        let now = Instant::now();
        let mut cache = self.items.lock().unwrap();
        // A full retain on every RPC made the common cache-hit path O(number of
        // cached workflows). Sweep periodically; requested entries are still
        // checked below, and expired entries are removed before capacity eviction.
        sweep_expired_if_due(&mut cache, now, self.ttl);
        if cache
            .items
            .get(&key)
            .is_some_and(|v| !self.ttl.is_zero() && now.duration_since(v.created) > self.ttl)
        {
            cache.items.remove(&key);
        }
        if let Some(v) = cache.items.get_mut(&key) {
            v.last_access = now;
            return match kind {
                RequestKind::External => {
                    let count = v.external_count.update(now);
                    self.observer
                        .per_workflow_request_count(&domain_name, kind, count);
                    let allowed = v.external.allow();
                    if !allowed {
                        self.observer
                            .rate_limited(domain_id, workflow_id, &domain_name, kind);
                    }
                    allowed
                }
                RequestKind::Internal => {
                    let count = v.internal_count.update(now);
                    self.observer
                        .per_workflow_request_count(&domain_name, kind, count);
                    let allowed = v.internal.allow();
                    if !allowed {
                        self.observer
                            .rate_limited(domain_id, workflow_id, &domain_name, kind);
                    }
                    allowed
                }
            };
        }
        let mut value = Item {
            external: self.external_factory.limiter(&domain_name),
            internal: self.internal_factory.limiter(&domain_name),
            last_access: now,
            created: now,
            external_count: WorkflowIdCountMetric::default(),
            internal_count: WorkflowIdCountMetric::default(),
        };
        if self.max_count > 0 && cache.items.len() >= self.max_count {
            cache
                .items
                .retain(|_, v| self.ttl.is_zero() || now.duration_since(v.created) <= self.ttl);
            if cache.items.len() >= self.max_count {
                if let Some(old) = cache
                    .items
                    .iter()
                    .min_by_key(|(_, v)| v.last_access)
                    .map(|(k, _)| k.clone())
                {
                    cache.items.remove(&old);
                }
            }
        }
        let allowed = match kind {
            RequestKind::External => {
                let count = value.external_count.update(now);
                self.observer
                    .per_workflow_request_count(&domain_name, kind, count);
                let allowed = value.external.allow();
                if !allowed {
                    self.observer
                        .rate_limited(domain_id, workflow_id, &domain_name, kind);
                }
                allowed
            }
            RequestKind::Internal => {
                let count = value.internal_count.update(now);
                self.observer
                    .per_workflow_request_count(&domain_name, kind, count);
                let allowed = value.internal.allow();
                if !allowed {
                    self.observer
                        .rate_limited(domain_id, workflow_id, &domain_name, kind);
                }
                allowed
            }
        };
        cache.items.insert(key, value);
        allowed
    }
    pub fn size(&self) -> usize {
        self.items.lock().unwrap().items.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expiration_sweep_is_bounded_to_once_per_second() {
        let created = Instant::now();
        let mut cache = CacheState {
            items: HashMap::new(),
            next_expiration_sweep: created,
        };
        let item = || Item {
            external: Arc::new(Allow),
            internal: Arc::new(Allow),
            last_access: created,
            created,
            external_count: WorkflowIdCountMetric::default(),
            internal_count: WorkflowIdCountMetric::default(),
        };
        cache.items.insert(("d".into(), "old".into()), item());
        let ttl = Duration::from_millis(10);

        sweep_expired_if_due(&mut cache, created, ttl);
        assert_eq!(cache.items.len(), 1);
        // An RPC a few milliseconds later must not scan the entire map again.
        sweep_expired_if_due(&mut cache, created + Duration::from_millis(20), ttl);
        assert_eq!(cache.items.len(), 1);
        // The next scheduled sweep removes it.
        sweep_expired_if_due(&mut cache, created + Duration::from_secs(1), ttl);
        assert!(cache.items.is_empty());
    }

    struct Allow;
    impl Limiter for Allow {
        fn allow(&self) -> bool {
            true
        }
    }
}
#[derive(Debug, Default)]
pub struct WorkflowIdCountMetric {
    starting_second: Option<Instant>,
    count: i32,
}
impl WorkflowIdCountMetric {
    pub fn reset(&mut self) {
        self.reset_at(Instant::now())
    }
    pub fn reset_at(&mut self, now: Instant) {
        self.starting_second = Some(now);
        self.count = 0
    }
    pub fn update(&mut self, now: Instant) -> i32 {
        if self
            .starting_second
            .is_none_or(|start| now.duration_since(start) > Duration::from_secs(1))
        {
            self.reset_at(now)
        }
        self.count += 1;
        self.count
    }
    pub fn count(&self) -> i32 {
        self.count
    }
}
