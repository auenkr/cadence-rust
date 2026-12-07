//! Matching shard-distributor placement, shared by request routing and queue ownership.

use crate::membership::fingerprint64;
use std::{borrow::Cow, num::NonZeroU32};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum TaskListShardMode {
    #[default]
    TaskListName,
    Fixed {
        count: NonZeroU32,
        hash_domain_id: bool,
    },
}

impl TaskListShardMode {
    /// A missing key routes through Ringpop using the original task-list name.
    pub fn onboarded_key<'a>(
        self,
        domain_id: &[u8],
        name: &'a [u8],
        percentage: i64,
        exclude_short_lived: bool,
    ) -> Option<Cow<'a, [u8]>> {
        if percentage <= 0 || (exclude_short_lived && contains_uuid(name)) {
            return None;
        }
        let percentage = percentage as u64;
        match self {
            Self::TaskListName => {
                (fingerprint64(name) % 100 < percentage).then_some(Cow::Borrowed(name))
            }
            Self::Fixed {
                count,
                hash_domain_id,
            } => {
                let count = u64::from(count.get());
                let index = if hash_domain_id {
                    let mut key = Vec::with_capacity(domain_id.len() + 1 + name.len());
                    key.extend_from_slice(domain_id);
                    key.push(b'/');
                    key.extend_from_slice(name);
                    fingerprint64(&key)
                } else {
                    fingerprint64(name)
                } % count;
                // Go onboards the lowest shard indexes first, using integer division.
                (index * 100 / count < percentage)
                    .then(|| Cow::Owned(index.to_string().into_bytes()))
            }
        }
    }
}

fn contains_uuid(bytes: &[u8]) -> bool {
    bytes.windows(36).any(|candidate| {
        [8, 13, 18, 23]
            .iter()
            .all(|index| candidate[*index] == b'-')
            && candidate
                .iter()
                .enumerate()
                .all(|(index, byte)| [8, 13, 18, 23].contains(&index) || byte.is_ascii_hexdigit())
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fixed_keys_match_go_vectors_with_and_without_domain_hashing() {
        let first = b"e58e058d-5156-40ab-9a48-eca5ba55d0c5";
        let second = b"291f4b66-2a7f-4289-8583-0355cae40a06";
        let count = NonZeroU32::new(1000).unwrap();
        let by_domain = TaskListShardMode::Fixed {
            count,
            hash_domain_id: true,
        };
        let by_name = TaskListShardMode::Fixed {
            count,
            hash_domain_id: false,
        };
        for (mode, domain, expected) in [
            (by_domain, first.as_slice(), b"127".as_slice()),
            (by_domain, second.as_slice(), b"208".as_slice()),
            (by_domain, b"".as_slice(), b"469".as_slice()),
            (by_name, first.as_slice(), b"639".as_slice()),
            (by_name, second.as_slice(), b"639".as_slice()),
        ] {
            assert_eq!(
                mode.onboarded_key(domain, b"orders", 100, true).as_deref(),
                Some(expected)
            );
        }
        assert!(by_domain.onboarded_key(first, b"orders", 12, true).is_none());
        assert!(by_domain.onboarded_key(first, b"orders", 13, true).is_some());
        assert!(by_domain.onboarded_key(first, b"orders", -1, true).is_none());
        assert!(by_domain.onboarded_key(first, first, 100, true).is_none());
    }
}
