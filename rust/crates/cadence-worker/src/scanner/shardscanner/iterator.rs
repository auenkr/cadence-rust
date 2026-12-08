//! Go `common/pagination.Iterator` for the persistence fetchers: the first page
//! is fetched on creation with a nil token, empty pages are skipped, and
//! `has_next` is `nextError == nil`, so a fetch error or the end of the pages
//! ends iteration silently.
use std::collections::VecDeque;

use crate::reconciliation::fetcher::Page;
use crate::reconciliation::invariant::BoxFut;

pub type FetchFn<E> =
    Box<dyn FnMut(Option<Vec<u8>>) -> BoxFut<'static, Result<Page<E>, String>> + Send>;

pub struct PageIterator<E> {
    fetch: FetchFn<E>,
    entities: VecDeque<E>,
    next_token: Option<Vec<u8>>,
    next: Option<E>,
    next_error: Option<String>,
}

impl<E: Send> PageIterator<E> {
    /// Go `NewIterator(ctx, nil, fetchFn)`.
    pub async fn new(fetch: FetchFn<E>) -> Self {
        let mut it = Self {
            fetch,
            entities: VecDeque::new(),
            next_token: None,
            next: None,
            next_error: None,
        };
        it.advance(true).await;
        it
    }

    pub fn has_next(&self) -> bool {
        self.next_error.is_none()
    }

    /// Go `Next`: returns the current entity/error, then advances.
    pub async fn next(&mut self) -> Result<E, String> {
        let entity = self.next.take();
        let err = self.next_error.clone();
        self.advance(false).await;
        match (err, entity) {
            (Some(e), _) => Err(e),
            (None, Some(e)) => Ok(e),
            (None, None) => Err("pagination iterator: nil entity".into()),
        }
    }

    async fn advance(&mut self, first_page: bool) {
        if !self.has_next() && !first_page {
            return;
        }
        if let Some(e) = self.entities.pop_front() {
            self.next = Some(e);
            self.next_error = None;
            return;
        }
        let mut first = first_page;
        loop {
            if self.next_token.is_none() && !first {
                self.terminate("iterator has reached end".into());
                return;
            }
            first = false;
            match (self.fetch)(self.next_token.take()).await {
                Err(e) => {
                    self.terminate(e);
                    return;
                }
                Ok((entities, token)) => {
                    self.next_token = token;
                    self.entities = entities.into();
                    if let Some(e) = self.entities.pop_front() {
                        self.next = Some(e);
                        self.next_error = None;
                        return;
                    }
                }
            }
        }
    }

    fn terminate(&mut self, err: String) {
        self.next = None;
        self.next_error = Some(err);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn skips_empty_pages_and_stops_on_error() {
        let mut calls = 0;
        let fetch: FetchFn<i32> = Box::new(move |tok| {
            calls += 1;
            let c = calls;
            Box::pin(async move {
                match c {
                    1 => {
                        assert!(tok.is_none());
                        Ok((vec![1, 2], Some(vec![1])))
                    }
                    2 => Ok((vec![], Some(vec![2]))),
                    3 => Ok((vec![3], Some(vec![3]))),
                    _ => Err("boom".into()),
                }
            })
        });
        let mut it = PageIterator::new(fetch).await;
        let mut got = vec![];
        while it.has_next() {
            got.push(it.next().await.unwrap());
        }
        assert_eq!(got, vec![1, 2, 3]);
        assert_eq!(it.next().await, Err("boom".into()));
    }

    #[tokio::test]
    async fn only_absent_token_ends_pagination() {
        let fetch: FetchFn<i32> = Box::new(|token| {
            Box::pin(async move {
                match token {
                    None => Ok((vec![], Some(vec![]))),
                    Some(token) if token.is_empty() => Ok((vec![1], None)),
                    Some(token) => panic!("unexpected token {token:?}"),
                }
            })
        });
        let mut it = PageIterator::new(fetch).await;
        assert!(it.has_next());
        assert_eq!(it.next().await, Ok(1));
        assert!(!it.has_next());
        assert_eq!(it.next().await, Err("iterator has reached end".into()));
    }
}
