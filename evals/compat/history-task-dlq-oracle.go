// Runs against the pinned Go schema and codec in the Cassandra History task DLQ gate.
package main

import (
	"fmt"
	"os"
	"time"

	"github.com/gocql/gocql"

	"github.com/uber/cadence/common/constants"
	"github.com/uber/cadence/common/persistence"
	"github.com/uber/cadence/common/persistence/serialization"
)

const (
	domain = "10000000-0000-4000-8000-000000000001"
	run    = "10000000-0000-4000-8000-000000000002"
	shard  = 1
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func main() {
	cluster := gocql.NewCluster("127.0.0.1")
	cluster.Keyspace = "cadence"
	cluster.Consistency = gocql.LocalQuorum
	session, err := cluster.CreateSession()
	must(err)
	defer session.Close()

	parser, err := serialization.NewParser(persistence.NewDefaultDynamicConfiguration())
	must(err)
	codec := serialization.NewTaskSerializer(parser)
	if len(os.Args) != 2 {
		panic("expected seed or verify")
	}
	switch os.Args[1] {
	case "seed":
		task := &persistence.CloseExecutionTask{
			WorkflowIdentifier: persistence.WorkflowIdentifier{DomainID: domain, WorkflowID: "workflow", RunID: run},
			TaskData:           persistence.TaskData{Version: 7, TaskID: 40, VisibilityTimestamp: time.Now()},
			TaskList:           "from-go",
		}
		payload, err := codec.SerializeTask(task.GetTaskCategory(), task)
		must(err)
		key := task.GetTaskKey()
		must(session.Query("INSERT INTO history_task_dlq (shard_id, domain_id, cluster_attribute_scope, cluster_attribute_name, task_category, visibility_ts, task_id, workflow_id, run_id, version, task_payload, task_payload_encoding, created_at) VALUES (?, ?, '', '', 1, ?, ?, ?, ?, ?, ?, ?, ?)", shard, domain, key.GetScheduledTime(), key.GetTaskID(), task.GetWorkflowID(), task.GetRunID(), task.GetVersion(), payload.Data, string(payload.Encoding), time.Now()).Exec())
		must(session.Query("INSERT INTO history_task_dlq_ack_level (shard_id, domain_id, cluster_attribute_scope, cluster_attribute_name, task_category, ack_level_visibility_ts, ack_level_task_id, last_updated_at) VALUES (?, ?, '', '', 1, ?, 0, ?)", shard, domain, time.Time{}, time.Now()).Exec())
		fmt.Println("Go wrote the transfer payload and empty ack timestamp")
	case "verify":
		var timestamp time.Time
		var id int64
		must(session.Query("SELECT ack_level_visibility_ts, ack_level_task_id FROM history_task_dlq_ack_level WHERE shard_id = ? AND domain_id = ? AND cluster_attribute_scope = '' AND cluster_attribute_name = '' AND task_category = 1", shard, domain).Scan(&timestamp, &id))
		if !timestamp.Equal(time.Unix(0, 0)) || id != 40 {
			panic(fmt.Sprintf("expected epoch and ack 40, got %v and %d", timestamp, id))
		}
		var data []byte
		var encoding string
		must(session.Query("SELECT task_payload, task_payload_encoding FROM history_task_dlq WHERE shard_id = ? AND domain_id = ? AND cluster_attribute_scope = '' AND cluster_attribute_name = '' AND task_category = 1 AND visibility_ts = ? AND task_id = 41", shard, domain, time.Unix(0, 0)).Scan(&data, &encoding))
		transfer, err := codec.DeserializeTask(persistence.HistoryTaskCategoryTransfer, &persistence.DataBlob{Data: data, Encoding: constants.EncodingType(encoding)})
		must(err)
		if _, ok := transfer.(*persistence.CloseExecutionTask); !ok || transfer.GetVersion() != 8 || transfer.GetRunID() != run {
			panic(fmt.Sprintf("unexpected transfer from Rust: %#v", transfer))
		}
		must(session.Query("SELECT task_payload, task_payload_encoding FROM history_task_dlq WHERE shard_id = ? AND domain_id = ? AND cluster_attribute_scope = 'region' AND cluster_attribute_name = 'west' AND task_category = 2 AND visibility_ts = ? AND task_id = 18", shard, domain, time.UnixMilli(1700000000001)).Scan(&data, &encoding))
		timer, err := codec.DeserializeTask(persistence.HistoryTaskCategoryTimer, &persistence.DataBlob{Data: data, Encoding: constants.EncodingType(encoding)})
		must(err)
		if task, ok := timer.(*persistence.UserTimerTask); !ok || task.EventID != 9 || task.GetRunID() != run {
			panic(fmt.Sprintf("unexpected timer from Rust: %#v", timer))
		}
		fmt.Println("Go read Rust's persisted ack and decoded both Rust task categories")
	default:
		panic("expected seed or verify")
	}
}
