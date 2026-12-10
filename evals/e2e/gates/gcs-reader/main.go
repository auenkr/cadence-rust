// Command gcs-reader prints archived history via the pinned Go GCS archiver.
// It is built inside that archiver's Go module by the live Worker gate.
package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/uber/cadence/common/archiver"
	"github.com/uber/cadence/common/archiver/gcloud"
	"github.com/uber/cadence/common/archiver/gcloud/connector"
	"github.com/uber/cadence/common/log"
)

func main() {
	if len(os.Args) != 5 {
		fmt.Fprintln(os.Stderr, "usage: gcs-reader URI DOMAIN_ID WORKFLOW_ID RUN_ID")
		os.Exit(2)
	}
	if err := readHistory(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func readHistory(args []string) error {
	uri, err := archiver.NewURI(args[0])
	if err != nil {
		return err
	}
	reader, err := gcloud.NewHistoryArchiver(&archiver.HistoryBootstrapContainer{Logger: log.NewNoop()}, connector.Config{})
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	request := &archiver.GetHistoryRequest{
		DomainID:   args[1],
		WorkflowID: args[2],
		RunID:      args[3],
		PageSize:   3,
	}
	total := 0
	for {
		response, err := reader.Get(ctx, uri, request)
		if err != nil {
			return err
		}
		for _, batch := range response.HistoryBatches {
			for _, event := range batch.Events {
				fmt.Println("EVENT", event.ID, event.EventType.String())
				total++
			}
		}
		request.NextPageToken = response.NextPageToken
		if len(request.NextPageToken) == 0 {
			break
		}
	}
	fmt.Println("TOTAL", total)
	return nil
}
