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
                let domain = hash_domain_id.then_some(domain_id);
                let index = fixed_shard_index(count, domain, name);
                // Go onboards the lowest shard indexes first, using integer division.
                (u64::from(index) * 100 / u64::from(count.get()) < percentage)
                    .then(|| Cow::Owned(index.to_string().into_bytes()))
            }
        }
    }
}

/// Compute an index even for a queue that is currently owned by Ringpop.
pub fn fixed_shard_index(count: NonZeroU32, domain: Option<&[u8]>, name: &[u8]) -> u32 {
    let fingerprint = if let Some(domain) = domain {
        let mut key = Vec::with_capacity(domain.len() + 1 + name.len());
        key.extend_from_slice(domain);
        key.push(b'/');
        key.extend_from_slice(name);
        fingerprint64(&key)
    } else {
        fingerprint64(name)
    };
    (fingerprint % u64::from(count.get())) as u32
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
        assert!(by_domain
            .onboarded_key(first, b"orders", 12, true)
            .is_none());
        assert!(by_domain
            .onboarded_key(first, b"orders", 13, true)
            .is_some());
        assert!(by_domain
            .onboarded_key(first, b"orders", -1, true)
            .is_none());
        assert!(by_domain.onboarded_key(first, first, 100, true).is_none());
    }
}
