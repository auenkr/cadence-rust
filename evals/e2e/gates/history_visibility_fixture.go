// The mixed gate builds this command from the pinned Go module.
package main

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/uber/cadence/common/constants"
	"github.com/uber/cadence/common/dynamicconfig/dynamicproperties"
	"github.com/uber/cadence/common/persistence"
	"github.com/uber/cadence/common/persistence/serialization"
)

type request struct {
	Kind, Domain, Workflow, Run, Encoding string
	TaskID, Version                       int64
	Data                                  []byte
}

func main() {
	var input request
	if err := json.NewDecoder(os.Stdin).Decode(&input); err != nil {
		log.Fatal(err)
	}
	parser, err := serialization.NewParser(&persistence.DynamicConfiguration{
		SerializationEncoding: dynamicproperties.GetStringPropertyFn(string(constants.EncodingTypeThriftRW)),
	})
	if err != nil {
		log.Fatal(err)
	}
	output, err := fixture(parser, input)
	if err != nil {
		log.Fatal(err)
	}
	if err := json.NewEncoder(os.Stdout).Encode(output); err != nil {
		log.Fatal(err)
	}
}

func fixture(parser serialization.Parser, input request) (any, error) {
	category := persistence.HistoryTaskCategoryVisibility
	if input.Kind == "ack" {
		info, err := parser.ShardInfoFromBlob(input.Data, input.Encoding)
		if err != nil {
			return nil, err
		}
		state := info.QueueStates[int32(category.ID())]
		if state == nil {
			return nil, nil
		}
		ack := state.ExclusiveMaxReadLevel.TaskID
		for _, queue := range state.VirtualQueueStates {
			for _, slice := range queue.VirtualSliceStates {
				ack = min(ack, slice.TaskRange.InclusiveMin.TaskID)
			}
		}
		return ack, nil
	}

	key := persistence.WorkflowIdentifier{DomainID: input.Domain, WorkflowID: input.Workflow, RunID: input.Run}
	data := persistence.TaskData{TaskID: input.TaskID, Version: input.Version, VisibilityTimestamp: time.Now().UTC()}
	var task persistence.Task
	switch input.Kind {
	case "start":
		task = &persistence.RecordWorkflowStartedTask{WorkflowIdentifier: key, TaskData: data, TaskList: input.Workflow}
	case "upsert":
		task = &persistence.UpsertWorkflowSearchAttributesTask{WorkflowIdentifier: key, TaskData: data, TaskList: input.Workflow}
	case "close":
		task = &persistence.RecordWorkflowClosedTask{WorkflowIdentifier: key, TaskData: data, TaskList: input.Workflow}
	default:
		return nil, fmt.Errorf("unknown fixture kind %q", input.Kind)
	}
	blob, err := serialization.NewTaskSerializer(parser).SerializeTask(category, task)
	if err != nil {
		return nil, err
	}
	return request{Encoding: string(blob.Encoding), Data: blob.Data}, nil
}
