//! Port of Go `common/messaging/ackManager.go` (continuous ack manager).

use std::collections::HashMap;

#[derive(Debug)]
pub struct AckManager {
    outstanding: HashMap<i64, bool>,
    read_level: i64,
    ack_level: i64,
    log_incontinuous_err: bool,
}

impl AckManager {
    /// Go `NewContinuousAckManager`.
    pub fn new_continuous() -> Self {
        Self {
            outstanding: HashMap::new(),
            read_level: -1,
            ack_level: -1,
            log_incontinuous_err: true,
        }
    }

    /// Go `ReadItem`.
    pub fn read_item(&mut self, item_id: i64) -> Result<(), String> {
        if self.read_level >= item_id {
            return Err(format!(
                "next item ID is less than or equal to current read level. itemID {item_id}, readLevel {}",
                self.read_level
            ));
        }
        if self.outstanding.contains_key(&item_id) {
            return Err(format!(
                "already present in outstanding items but hasn't added itemID:{item_id}"
            ));
        }
        self.read_level = item_id;
        if self.ack_level == -1 {
            self.ack_level = item_id - 1;
            eprintln!(
                "this is the very first itemID being read in this ackManager taskID={item_id}"
            );
        }
        self.outstanding.insert(item_id, false);
        Ok(())
    }

    /// Go `AckItem`: returns the new contiguous ack level.
    pub fn ack_item(&mut self, item_id: i64) -> i64 {
        match self.outstanding.get_mut(&item_id) {
            Some(done) if !*done => *done = true,
            _ => eprintln!("Duplicated completion for item taskID={item_id}"),
        }
        let mut current = self.ack_level + 1;
        while current <= self.read_level {
            match self.outstanding.get(&current) {
                Some(true) => {
                    self.ack_level = current;
                    self.outstanding.remove(&current);
                }
                Some(false) => return self.ack_level,
                None => {
                    if self.log_incontinuous_err {
                        eprintln!("potential bug, an item is probably skipped when adding taskID={current}");
                    }
                }
            }
            current += 1;
        }
        self.ack_level
    }

    pub fn read_level(&self) -> i64 {
        self.read_level
    }

    pub fn ack_level(&self) -> i64 {
        self.ack_level
    }
}

/// Go `kafka/partition_ack_manager.go`.
#[derive(Debug, Default)]
pub struct PartitionAckManager {
    managers: HashMap<i32, AckManager>,
}

impl PartitionAckManager {
    pub fn add_message(&mut self, partition: i32, offset: i64) {
        let am = self
            .managers
            .entry(partition)
            .or_insert_with(AckManager::new_continuous);
        if let Err(e) = am.read_item(offset) {
            eprintln!("potential bug when adding message to ackManager partition={partition} taskID={offset}: {e}");
        }
    }

    pub fn complete_message(&mut self, partition: i32, offset: i64) -> Result<i64, String> {
        match self.managers.get_mut(&partition) {
            Some(am) => Ok(am.ack_item(offset)),
            None => {
                Err("Failed to complete an message that hasn't been added to the partition".into())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ack_level_advances_only_contiguously() {
        let mut m = AckManager::new_continuous();
        for i in 10..15 {
            m.read_item(i).unwrap();
        }
        assert_eq!(m.ack_level(), 9);
        assert_eq!(m.ack_item(11), 9);
        assert_eq!(m.ack_item(10), 11);
        assert_eq!(m.ack_item(14), 11);
        assert_eq!(m.ack_item(12), 12);
        assert_eq!(m.ack_item(13), 14);
        assert!(m.read_item(14).is_err());
    }

    #[test]
    fn gaps_are_skipped() {
        let mut m = AckManager::new_continuous();
        m.read_item(1).unwrap();
        m.read_item(3).unwrap();
        assert_eq!(m.ack_item(3), 0);
        assert_eq!(m.ack_item(1), 3);
    }

    #[test]
    fn partition_manager_rejects_unknown_partition() {
        let mut p = PartitionAckManager::default();
        assert!(p.complete_message(1, 5).is_err());
        p.add_message(1, 5);
        assert_eq!(p.complete_message(1, 5).unwrap(), 5);
    }
}
