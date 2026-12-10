package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/google/uuid"
	"go.uber.org/cadence/client"
	"go.uber.org/cadence/workflow"
)

const echoActivityName = "sqlite-backlog-echo"

type backlogWorkflow struct {
	ID      string `json:"id"`
	RunID   string `json:"run_id"`
	Payload string `json:"payload"`
}

type durableBacklog struct {
	TaskList  string            `json:"task_list"`
	Workflows []backlogWorkflow `json:"workflows"`
	mu        sync.Mutex
	calls     map[string]int
}

func (b *durableBacklog) echo(_ context.Context, payload string) (string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.calls[payload]++
	return payload, nil
}

func backlogEchoFlow(ctx workflow.Context, payload string) (string, error) {
	return backlogFlow(ctx, payload, 1)
}

func backlogActivitiesFlow(ctx workflow.Context, payload string) (string, error) {
	return backlogFlow(ctx, payload, 10)
}

func backlogFlow(ctx workflow.Context, payload string, activities int) (string, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		ScheduleToStartTimeout: 5 * time.Minute, StartToCloseTimeout: time.Minute,
	})
	futures := make([]workflow.Future, 0, activities)
	for i := 0; i < activities; i++ {
		futures = append(futures, workflow.ExecuteActivity(ctx, echoActivityName, payload))
	}
	var result string
	for _, f := range futures {
		if err := f.Get(ctx, &result); err != nil {
			return "", err
		}
	}
	return result, nil
}

func seedDurableBacklog(c client.Client, path string, count int, shape, payload string) error {
	b := durableBacklog{TaskList: "durable-backlog-" + uuid.NewString()}
	fn := backlogEchoFlow
	if shape == "activities" {
		fn = backlogActivitiesFlow
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	for i := 0; i < count; i++ {
		id := uuid.NewString()
		input := id + ":" + payload
		r, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
			ID: id, TaskList: b.TaskList, ExecutionStartToCloseTimeout: 10 * time.Minute,
			DecisionTaskStartToCloseTimeout: 30 * time.Second,
		}, fn, input)
		if err != nil {
			return fmt.Errorf("seed workflow %d: %w", i, err)
		}
		b.Workflows = append(b.Workflows, backlogWorkflow{ID: id, RunID: r.GetRunID(), Payload: input})
	}
	data, err := json.Marshal(&b)
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0o644)
}

func loadDurableBacklog(path string, count int) (*durableBacklog, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	b := &durableBacklog{calls: make(map[string]int)}
	if err = json.Unmarshal(data, b); err != nil {
		return nil, err
	}
	if count != len(b.Workflows) || b.TaskList == "" {
		return nil, fmt.Errorf("invalid durable backlog fixture")
	}
	return b, nil
}

type backlogVerification struct {
	Missing    int `json:"missing"`
	Duplicates int `json:"duplicates"`
	Unexpected int `json:"unexpected"`
}

func (b *durableBacklog) verify(shape string) backlogVerification {
	want := 1
	if shape == "activities" {
		want = 10
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	result := backlogVerification{}
	seen := 0
	for _, wf := range b.Workflows {
		have := b.calls[wf.Payload]
		if have > 0 {
			seen++
		}
		if have < want {
			result.Missing += want - have
		}
		if have > want {
			result.Duplicates += have - want
		}
	}
	result.Unexpected = len(b.calls) - seen
	return result
}
