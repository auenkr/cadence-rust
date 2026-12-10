//! Go persistence's version-0 ThriftRW history-batch format.

use cadence_api::enums::EncodingType;
use cadence_api::service_types::{History, HistoryEvent};
use cadence_api::types::DataBlob;

use crate::convert::write_history_event;
use crate::value::read_struct;
use crate::{Error, FromThrift, Reader, Result, Writer};

/// `HistoryEvent.timestamp` is Unix nanoseconds in memory and on the wire (Go parity).
pub fn encode(events: Vec<HistoryEvent>) -> DataBlob {
    encode_slice(&events)
}

/// Borrowed-batch variant of [`encode`]; produces identical bytes without taking ownership.
pub fn encode_slice(events: &[HistoryEvent]) -> DataBlob {
    let mut writer = Writer::new();
    writer.write_u8(0x59);
    // Preserve the element type even for an empty batch. Generic empty lists
    // otherwise have no element from which to infer their Thrift type.
    writer.write_field_begin(crate::TType::List, 10);
    writer.write_list_begin(crate::TType::Struct, events.len());
    for event in events {
        write_history_event(event, &mut writer);
    }
    writer.write_field_stop();
    DataBlob {
        checksum: Vec::new(),
        encoding_type: Some(EncodingType::ThriftRW),
        data: writer.into_bytes(),
    }
}

pub fn decode(blob: &DataBlob) -> Result<Vec<HistoryEvent>> {
    if blob.encoding_type != Some(EncodingType::ThriftRW) {
        return Err(Error::Invalid("expected ThriftRW history encoding".into()));
    }
    let mut reader = Reader::new(&blob.data);
    if reader.read_u8()? != 0x59 {
        return Err(Error::Invalid("invalid ThriftRW history version".into()));
    }
    let history = History::from_thrift(&read_struct(&mut reader)?)?;
    if reader.remaining() != 0 {
        return Err(Error::Invalid("trailing history blob bytes".into()));
    }
    Ok(history.events)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{value::write_struct, ToThrift};
    use cadence_api::enums::EventType;
    use cadence_api::service_types::{
        ActivityTaskCompletedEventAttributes, DecisionTaskTimedOutEventAttributes,
    };

    #[test]
    fn borrowed_encode_matches_owned_encode() {
        let events: Vec<HistoryEvent> = (1..4)
            .map(|i| HistoryEvent {
                event_id: i,
                timestamp: Some(1_000 * i),
                version: 7,
                task_id: i,
                ..Default::default()
            })
            .collect();
        let owned = encode(events.clone());
        let borrowed = encode_slice(&events);
        assert_eq!(owned.data, borrowed.data);
        assert_eq!(owned.encoding_type, borrowed.encoding_type);
        assert_eq!(encode(vec![]).data, encode_slice(&[]).data);
        assert_eq!(decode(&borrowed).unwrap().len(), 3);
    }

    #[test]
    fn streaming_batch_matches_generic_writer() {
        let history = History {
            events: vec![
                HistoryEvent::default(),
                HistoryEvent {
                    event_id: 17,
                    timestamp: Some(0),
                    event_type: Some(EventType::ActivityTaskCompleted),
                    version: -24,
                    task_id: 19,
                    activity_task_completed_event_attributes: Some(
                        ActivityTaskCompletedEventAttributes {
                            result: vec![0, 255, 42],
                            ..Default::default()
                        },
                    ),
                    decision_task_timed_out_event_attributes: Some(
                        DecisionTaskTimedOutEventAttributes::default(),
                    ),
                    ..Default::default()
                },
            ],
        };
        let mut writer = Writer::new();
        writer.write_u8(0x59);
        write_struct(&mut writer, &history.to_thrift());
        let blob = encode_slice(&history.events);
        assert_eq!(blob.data, writer.into_bytes());
        assert_eq!(decode(&blob).unwrap(), history.events);
    }
}
