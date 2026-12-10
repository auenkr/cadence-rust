// Compare queue and DLQ tasks after the pinned Go Admin RPC conversion.
package main

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"

	"github.com/gogo/protobuf/proto"
	adminv1 "github.com/uber/cadence-idl/go/proto/admin/v1"
	"github.com/uber/cadence/.gen/go/replicator"
	"github.com/uber/cadence/common/codec"
	protomapper "github.com/uber/cadence/common/types/mapper/proto"
	thriftmapper "github.com/uber/cadence/common/types/mapper/thrift"
)

func decodeTask(encoded string) (*adminv1.ReplicationTask, error) {
	payload, err := hex.DecodeString(encoded)
	if err != nil {
		return nil, err
	}
	var task replicator.ReplicationTask
	if err := codec.NewThriftRWEncoder().Decode(payload, &task); err != nil {
		return nil, err
	}
	return protomapper.FromReplicationTask(thriftmapper.ToReplicationTask(&task)), nil
}

func compare() error {
	var evidence struct {
		SourcePayload string `json:"sourcePayload"`
		DLQPayload    string `json:"dlqPayload"`
	}
	if err := json.NewDecoder(os.Stdin).Decode(&evidence); err != nil {
		return err
	}
	source, err := decodeTask(evidence.SourcePayload)
	if err != nil {
		return fmt.Errorf("decode source task: %w", err)
	}
	dlq, err := decodeTask(evidence.DLQPayload)
	if err != nil {
		return fmt.Errorf("decode DLQ task: %w", err)
	}
	if !proto.Equal(source, dlq) {
		return fmt.Errorf("replication task differs after Admin RPC conversion\nsource: %s\nDLQ: %s", source, dlq)
	}
	return nil
}

func main() {
	if err := compare(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
