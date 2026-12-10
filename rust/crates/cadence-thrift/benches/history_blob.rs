//! Hosted Linux measurement of the old and new persistence encoders.

use std::{fs, hint::black_box, time::Instant};

use cadence_api::enums::{EncodingType, EventType};
use cadence_api::service_types::HistoryEvent;
use cadence_api::tasks::{
    ActivityTaskCompletedEventAttributes, DecisionTaskCompletedEventAttributes,
    WorkflowExecutionCompletedEventAttributes,
};
use cadence_api::types::DataBlob;
use cadence_thrift::{history_blob, value::write_struct, TType, ToThrift, Writer};

const ITERATIONS: u64 = 50_000;

fn original_encode(events: &[HistoryEvent]) -> DataBlob {
    let mut writer = Writer::new();
    writer.write_u8(0x59);
    writer.write_field_begin(TType::List, 10);
    writer.write_list_begin(TType::Struct, events.len());
    for event in events {
        write_struct(&mut writer, &event.to_thrift());
    }
    writer.write_field_stop();
    DataBlob {
        checksum: Vec::new(),
        encoding_type: Some(EncodingType::ThriftRW),
        data: writer.into_bytes(),
    }
}

fn completion_batch(activity_count: usize) -> Vec<HistoryEvent> {
    let mut events = vec![HistoryEvent {
        event_type: Some(EventType::DecisionTaskCompleted),
        decision_task_completed_event_attributes: Some(DecisionTaskCompletedEventAttributes {
            scheduled_event_id: 2,
            started_event_id: 3,
            identity: "cadence-sdk-worker".into(),
            ..Default::default()
        }),
        ..Default::default()
    }];
    for activity in 0..activity_count as i64 {
        events.push(HistoryEvent {
            event_type: Some(EventType::ActivityTaskCompleted),
            activity_task_completed_event_attributes: Some(ActivityTaskCompletedEventAttributes {
                result: vec![42; 1024],
                scheduled_event_id: 4 + 2 * activity,
                started_event_id: 5 + 2 * activity,
                identity: "cadence-sdk-worker".into(),
            }),
            ..Default::default()
        });
    }
    events.push(HistoryEvent {
        event_type: Some(EventType::WorkflowExecutionCompleted),
        workflow_execution_completed_event_attributes: Some(
            WorkflowExecutionCompletedEventAttributes {
                result: vec![42; 1024],
                decision_task_completed_event_id: 21,
            },
        ),
        ..Default::default()
    });
    for (index, event) in events.iter_mut().enumerate() {
        event.event_id = 21 + index as i64;
        event.timestamp = Some(1_700_000_000_000_000_000 + index as i64);
        event.version = -24;
        event.task_id = 500 + index as i64;
    }
    events
}

fn thread_cpu_nanos() -> u64 {
    fs::read_to_string("/proc/thread-self/schedstat")
        .expect("read thread CPU statistics")
        .split_whitespace()
        .next()
        .expect("thread CPU time is present")
        .parse()
        .expect("thread CPU time is in nanoseconds")
}

fn measure<T>(label: &str, operation: impl Fn() -> T) {
    let start_cpu = thread_cpu_nanos();
    let start_wall = Instant::now();
    for _ in 0..ITERATIONS {
        drop(black_box(operation()));
    }
    let wall = start_wall.elapsed().as_nanos() as f64 / ITERATIONS as f64;
    let cpu = (thread_cpu_nanos() - start_cpu) as f64 / ITERATIONS as f64;
    assert!(cpu > 0.0, "thread CPU accounting is unavailable");
    println!("{label:8} {cpu:9.1} {wall:9.1}");
}

fn main() {
    for (shape, activities) in [("echo-sized", 1), ("activity-sized", 5)] {
        let events = completion_batch(activities);
        let blob = history_blob::encode_slice(&events);
        assert_eq!(blob, original_encode(&events));
        assert_eq!(history_blob::decode(&blob).unwrap(), events);
        println!(
            "{shape} {} events, {} bytes, {ITERATIONS} batches per cell",
            events.len(),
            blob.data.len()
        );
        println!("arm      CPU ns/b  wall ns/b");
        let original = || measure("original", || original_encode(black_box(&events)));
        let streaming = || measure("stream", || history_blob::encode_slice(black_box(&events)));
        let decode = || measure("decode", || history_blob::decode(black_box(&blob)).unwrap());
        for pair in 0..4 {
            if pair % 2 == 0 {
                original();
                streaming();
            } else {
                streaming();
                original();
            }
            decode();
        }
    }
}
