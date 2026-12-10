// Overlaid into common/archiver/s3store in the pinned Go checkout on CI.
package s3store

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/awserr"
	"github.com/aws/aws-sdk-go/aws/request"
	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/aws/aws-sdk-go/service/s3/s3iface"
	"github.com/stretchr/testify/require"
	"go.uber.org/cadence/encoded"

	"github.com/uber/cadence/common/archiver"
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
	s3iface.S3API
	keys []string
}

func (s *failSecondHistoryPart) PutObjectWithContext(ctx aws.Context, input *s3.PutObjectInput, opts ...request.Option) (*s3.PutObjectOutput, error) {
	s.keys = append(s.keys, aws.StringValue(input.Key))
	if len(s.keys) == 2 {
		return nil, awserr.NewRequestFailure(awserr.New("ServiceUnavailable", "injected second-part failure", nil), 503, "multipart-gate")
	}
	return s.S3API.PutObjectWithContext(ctx, input, opts...)
}

func TestWorkerMultipartCheckpointSeed(t *testing.T) {
	endpoint, dir, bucket := os.Getenv("CADENCE_MULTIPART_S3_ENDPOINT"), os.Getenv("CADENCE_MULTIPART_DIR"), os.Getenv("CADENCE_S3_BUCKET")
	require.NotEmpty(t, endpoint)
	require.NotEmpty(t, dir)
	require.NotEmpty(t, bucket)
	ctx := context.Background()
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

	h, err := newHistoryArchiver(&archiver.HistoryBootstrapContainer{
		HistoryV2Manager: checkpointHistory{batches: batches},
		Logger:           log.NewNoop(),
		MetricsClient:    metrics.NewNoopMetricsClient(),
	}, &Config{Region: "us-east-1", Endpoint: &endpoint, S3ForcePathStyle: true}, nil)
	require.NoError(t, err)
	_, err = h.s3cli.CreateBucketWithContext(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)})
	require.NoError(t, err)
	fault := &failSecondHistoryPart{S3API: h.s3cli}
	h.s3cli = fault
	uri, err := archiver.NewURI("s3://" + bucket + "/checkpoint")
	require.NoError(t, err)

	progress := &captureCheckpoint{}
	err = h.Archive(ctx, uri, &archiver.ArchiveHistoryRequest{
		DomainID: "domain", DomainName: "domain-name", WorkflowID: "workflow", RunID: "run",
		NextEventID: 3, CloseFailoverVersion: 7,
	}, func(c *archiver.ArchiveFeatureCatalog) {
		c.ProgressManager = progress
	}, archiver.GetNonRetriableErrorOption(awserr.New("NonRetriable", "unexpected non-retryable error", nil)))
	require.ErrorContains(t, err, "injected second-part failure")
	require.True(t, isRetryableError(err))
	require.Equal(t, []string{"checkpoint/domain/history/workflow/run/7/0", "checkpoint/domain/history/workflow/run/7/1"}, fault.keys)
	require.Len(t, progress.payloads, 1)

	var checkpoint uploadProgress
	require.NoError(t, encoded.GetDefaultDataConverter().FromData(progress.payloads[0], &checkpoint))
	require.Equal(t, 1, checkpoint.BatchIdx)
	require.JSONEq(t, `{"NextEventID":2,"FinishedIteration":false}`, string(checkpoint.IteratorState))
	expected, err := json.Marshal(batches)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "expected-history.json"), expected, 0600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "go-checkpoint.json"), progress.payloads[0], 0600))
	t.Logf("part 0 written, part 1 rejected as retryable, checkpoint %s", progress.payloads[0])
}
