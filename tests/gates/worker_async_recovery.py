"""Kafka broker oracle for the async Worker process-restart gate."""

from collections import Counter
import json
import time

from confluent_kafka import Consumer, OFFSET_INVALID, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic


def require(condition, detail):
    if not condition:
        raise RuntimeError(detail)


def verify_recovery(*, broker, topic, work, start_worker, stop_worker, sdk, record):
    config = {"bootstrap.servers": broker}
    group = f"{topic}-asyncwf-consumer"
    dlq = f"{topic}-dlq"
    source = TopicPartition(topic, 0)
    dead_letters = TopicPartition(dlq, 0, 0)
    admin = AdminClient(config)
    admin.create_topics([NewTopic(dlq, 1, 1)], request_timeout=20)[dlq].result()
    producer = Producer({**config, "acks": "all", "message.timeout.ms": 15000})
    offsets = Consumer({**config, "group.id": group, "enable.auto.commit": False})
    reader = Consumer({**config, "group.id": f"{topic}-test-reader", "enable.auto.commit": False})
    evidence = []
    records = []
    first = (b"before-crash", b"invalid-thrift-before-crash")
    second = (b"while-stopped", b"invalid-thrift-while-stopped")

    def snapshot(phase):
        committed = offsets.committed([source], timeout=10)[0]
        require(committed.error is None, str(committed.error))
        _, source_end = offsets.get_watermark_offsets(source, timeout=10)
        _, dlq_end = offsets.get_watermark_offsets(dead_letters, timeout=10)
        while len(records) < dlq_end:
            message = reader.poll(10)
            require(message is not None, f"timed out reading DLQ offset {len(records)}")
            require(message.error() is None, str(message.error()))
            require(message.offset() == len(records), f"unexpected DLQ offset {message.offset()}")
            records.append((message.key(), message.value()))
        state = {
            "phase": phase, "group": group, "partition": 0,
            "committed": None if committed.offset == OFFSET_INVALID else committed.offset,
            "sourceEnd": source_end,
            "dlq": [{"offset": i, "keyHex": None if key is None else key.hex(),
                     "valueHex": None if value is None else value.hex()}
                    for i, (key, value) in enumerate(records)],
        }
        if not evidence or evidence[-1] != state:
            evidence.append(state)
            (work / "kafka-offsets-and-dlq.json").write_text(json.dumps(evidence, indent=2) + "\n")
        return state

    def wait_for(phase, predicate):
        deadline = time.monotonic() + 120
        while True:
            state = snapshot(phase)
            require(state["committed"] is None, f"{phase}: unexpected commit {state}")
            if predicate(state):
                # Observe the broker again after two normal auto-commit intervals.
                time.sleep(2)
                state = snapshot(phase)
                require(state["committed"] is None and predicate(state),
                        f"{phase}: broker state changed {state}")
                record(phase, True, json.dumps(state))
                return
            require(time.monotonic() < deadline, f"{phase}: last broker state {state}")
            time.sleep(2)

    def publish_invalid(record_data, expected_offset):
        deliveries = []
        key, value = record_data
        producer.produce(topic, partition=0, key=key, value=value,
                         on_delivery=lambda err, msg: deliveries.append((err, msg.offset())))
        require(producer.flush(20) == 0, "timed out publishing malformed record")
        require(deliveries == [(None, expected_offset)], f"unexpected Kafka delivery: {deliveries}")

    try:
        reader.assign([dead_letters])
        require(snapshot("fresh-broker")["sourceEnd"] == 0, "source topic must be empty")
        publish_invalid(first, 0)
        start_worker()
        wait_for("before-crash", lambda state: records == [first] and state["sourceEnd"] == 1)

        stop_worker()
        publish_invalid(second, 1)
        sdk("submit")
        sdk("absent")
        stopped = snapshot("worker-stopped")
        require(stopped["sourceEnd"] == 3 and records == [first]
                and stopped["committed"] is None, f"unexpected stopped state: {stopped}")
        record("source-advanced-with-worker-stopped", True, json.dumps(stopped))

        start_worker()
        sdk("complete")
        expected = Counter([first, first, second])
        wait_for("after-restart", lambda state: Counter(records) == expected
                 and state["sourceEnd"] == 3)
    finally:
        reader.close()
        offsets.close()
