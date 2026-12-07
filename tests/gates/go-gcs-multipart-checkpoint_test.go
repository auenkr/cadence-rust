// Overlaid into common/archiver/gcloud in the pinned Go checkout on CI.
package gcloud

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"cloud.google.com/go/storage"
	"github.com/stretchr/testify/require"
	"go.uber.org/cadence/encoded"
	"google.golang.org/api/googleapi"

	"github.com/uber/cadence/common/archiver"
	"github.com/uber/cadence/common/archiver/gcloud/connector"
	"github.com/uber/cadence/common/log"
	"github.com/uber/cadence/common/metrics"
	"github.com/uber/cadence/common/persistence"
	"github.com/uber/cadence/common/types"
)

type checkpointHistory struct {
	persistence.HistoryManager
	batches []*types.History
}

func (h checkpointHistory) ReadHistoryBranchByBatch(_ context.Context, req *persistence.ReadHistoryBranchRequest) (*persistence.ReadHistoryBranchByBatchResponse, error) {
	if req.MinEventID > int64(len(h.batches)) {
		return nil, &types.EntityNotExistsError{Message: "end of fixture history"}
	}
	return &persistence.ReadHistoryBranchByBatchResponse{History: h.batches[req.MinEventID-1:]}, nil
}

type captureCheckpoint struct {
	archiver.ProgressManager
	payloads [][]byte
}

func (*captureCheckpoint) HasProgress(context.Context) bool { return false }

func (c *captureCheckpoint) RecordProgress(_ context.Context, value interface{}) error {
	payload, err := encoded.GetDefaultDataConverter().ToData(value)
	if err == nil {
		c.payloads = append(c.payloads, payload)
	}
	return err
}

type failSecondHistoryPart struct {
	connector.Client
	filenames []string
}

var secondPartFailure = &googleapi.Error{Code: 503, Message: "injected second-part failure"}

func (s *failSecondHistoryPart) Upload(ctx context.Context, uri archiver.URI, filename string, data []byte) error {
	s.filenames = append(s.filenames, filename)
	if len(s.filenames) == 2 {
		return secondPartFailure
	}
	return s.Client.Upload(ctx, uri, filename, data)
}

func TestWorkerMultipartCheckpointSeed(t *testing.T) {
	dir, bucket := os.Getenv("CADENCE_MULTIPART_DIR"), os.Getenv("CADENCE_GCS_BUCKET")
	require.NotEmpty(t, os.Getenv("STORAGE_EMULATOR_HOST"))
	require.NotEmpty(t, dir)
	require.NotEmpty(t, bucket)
	ctx := context.Background()
	client, err := storage.NewClient(ctx)
	require.NoError(t, err)
	defer client.Close()
	require.NoError(t, client.Bucket(bucket).Create(ctx, "cadence-gate", nil))

	started, completed := types.EventTypeWorkflowExecutionStarted, types.EventTypeWorkflowExecutionCompleted
	batches := []*types.History{
		{Events: []*types.HistoryEvent{{
			ID: 1, Version: 7, EventType: &started,
			WorkflowExecutionStartedEventAttributes: &types.WorkflowExecutionStartedEventAttributes{Input: bytes.Repeat([]byte("x"), targetHistoryBlobSize)},
		}}},
		{Events: []*types.HistoryEvent{{
			ID: 2, Version: 7, EventType: &completed,
			WorkflowExecutionCompletedEventAttributes: &types.WorkflowExecutionCompletedEventAttributes{Result: []byte("exact result")},
		}}},
	}
	cloud, err := connector.NewClient(ctx, connector.Config{})
	require.NoError(t, err)
	fault := &failSecondHistoryPart{Client: cloud}
	writer := newHistoryArchiver(&archiver.HistoryBootstrapContainer{
		HistoryV2Manager: checkpointHistory{batches: batches},
		Logger:           log.NewNoop(),
		MetricsClient:    metrics.NewNoopMetricsClient(),
	}, nil, fault)
	uri, err := archiver.NewURI("gs://" + bucket + "/checkpoint")
	require.NoError(t, err)
	request := &archiver.ArchiveHistoryRequest{
		DomainID: "domain", DomainName: "domain-name", WorkflowID: "workflow", RunID: "run",
		NextEventID: 3, CloseFailoverVersion: 7,
	}
	checkpoints := &captureCheckpoint{}
	err = writer.Archive(ctx, uri, request, func(c *archiver.ArchiveFeatureCatalog) {
		c.ProgressManager = checkpoints
	}, archiver.GetNonRetriableErrorOption(errUploadNonRetriable))
	require.ErrorIs(t, err, secondPartFailure)
	require.True(t, isRetryableError(err))
	require.Equal(t, []string{
		constructHistoryFilenameMultipart(request.DomainID, request.WorkflowID, request.RunID, request.CloseFailoverVersion, 0),
		constructHistoryFilenameMultipart(request.DomainID, request.WorkflowID, request.RunID, request.CloseFailoverVersion, 1),
	}, fault.filenames)
	require.Len(t, checkpoints.payloads, 1)
	var checkpoint progress
	require.NoError(t, encoded.GetDefaultDataConverter().FromData(checkpoints.payloads[0], &checkpoint))
	require.Equal(t, 1, checkpoint.CurrentPageNumber)
	require.JSONEq(t, `{"NextEventID":2,"FinishedIteration":false}`, string(checkpoint.IteratorState))

	expected, err := json.Marshal(batches)
	require.NoError(t, err)
	keys, err := json.Marshal([]string{"checkpoint/" + fault.filenames[0], "checkpoint/" + fault.filenames[1]})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "gcs-object-keys.json"), keys, 0600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "expected-history.json"), expected, 0600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "go-checkpoint.json"), checkpoints.payloads[0], 0600))
	t.Logf("part 0 written, part 1 rejected as retryable, checkpoint %s", checkpoints.payloads[0])
}
