// Exercise the pinned MongoDB plugin directly. Its upstream host suite is commented out.
package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/uber/cadence/common/config"
	"github.com/uber/cadence/common/constants"
	"github.com/uber/cadence/common/log"
	"github.com/uber/cadence/common/metrics"
	"github.com/uber/cadence/common/persistence"
	"github.com/uber/cadence/common/persistence/nosql"
	"github.com/uber/cadence/common/persistence/nosql/nosqlplugin"
	"github.com/uber/cadence/common/persistence/nosql/nosqlplugin/mongodb"
)

type testDatabase interface {
	SetupTestDatabase(string, int) error
	TeardownTestDatabase() error
}

func require(ok bool, message string) {
	if !ok {
		panic(message)
	}
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func entry(rowType int, version int64) *persistence.InternalConfigStoreEntry {
	return &persistence.InternalConfigStoreEntry{
		RowType: rowType, Version: version, Timestamp: time.Unix(-100+version, 666000000),
		Values: persistence.NewDataBlob([]byte{0x59, byte(version), 0xff}, constants.EncodingTypeThriftRW),
	}
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cfg := config.NoSQL{PluginName: mongodb.PluginName, Hosts: "127.0.0.1", Port: 27017,
		User: "root", Password: "cadence", Keyspace: os.Args[2]}
	logger := log.NewNoop()
	db, err := nosql.NewNoSQLDB(&cfg, logger, nil)
	must(err)
	defer db.Close()
	admin := db.(testDatabase)

	switch os.Args[1] {
	case "verify-rust":
		defer func() { must(admin.TeardownTestDatabase()) }()
		rust, err := db.SelectLatestConfig(ctx, 4)
		must(err)
		require(rust.Version == 3 && rust.Timestamp.Unix() == -97 &&
			fmt.Sprintf("%x", rust.Values.Data) == "5903ff" &&
			rust.Values.GetEncodingString() == "thriftrw", "Go cannot read the Rust row")
		return
	case "seed":
		must(admin.SetupTestDatabase("schema/mongodb/", 1))
	default:
		panic("unsupported oracle action")
	}

	store, err := nosql.NewNoSQLConfigStore(*cfg.ConvertToShardedNoSQLConfig(), logger, metrics.NewNoopMetricsClient(), nil)
	must(err)
	defer store.Close()
	empty, err := store.FetchConfig(ctx, 0)
	must(err)
	require(empty == nil, "expected no config row")
	_, err = db.SelectLatestConfig(ctx, 0)
	require(db.IsNotFoundError(err), "expected raw no-documents error")

	must(store.UpdateConfig(ctx, entry(1, 1)))
	simple, err := store.FetchConfig(ctx, 1)
	must(err)
	require(simple.Version == 1 && string(simple.Values.Data) == string(entry(1, 1).Values.Data), "incorrect simple read")
	must(store.UpdateConfig(ctx, entry(2, 1)))
	collision := store.UpdateConfig(ctx, entry(2, 1))
	var condition *persistence.ConditionFailedError
	require(errors.As(collision, &condition), "expected duplicate version condition failure")
	rawCollision := db.InsertConfig(ctx, entry(2, 1))
	var rawCondition *nosqlplugin.ConditionFailure
	require(errors.As(rawCollision, &rawCondition), "expected raw duplicate version condition failure")
	must(store.UpdateConfig(ctx, entry(3, 2)))
	must(store.UpdateConfig(ctx, entry(3, 3)))
	must(store.UpdateConfig(ctx, entry(4, 3)))
	must(store.UpdateConfig(ctx, entry(4, 2)))
	latest, err := store.FetchConfig(ctx, 4)
	must(err)
	require(latest.Version == 3 && latest.RowType == 4, "wrong latest version or row type")

	require(db.InsertShard(ctx, nil) == nil, "expected no-op shard insert")
	require(db.InsertQueueMetadata(ctx, nosqlplugin.QueueMetadataRow{}) == nil, "expected no-op queue metadata insert")
	metadata, err := db.SelectQueueMetadata(ctx, 1)
	must(err)
	require(metadata == nil, "expected empty queue metadata")
	_, err = db.SelectSemaphoreMetadata(ctx, "", "")
	require(err.Error() == "SelectSemaphoreMetadata is not implemented", "wrong semaphore error")

	must(json.NewEncoder(os.Stdout).Encode(map[string]interface{}{
		"empty": empty, "simple": simple.Version, "collision": collision.Error(), "rawCollision": rawCollision.Error(),
		"latest": latest.Version, "rowType": latest.RowType, "timestamp": latest.Timestamp.Unix(),
		"data": hex.EncodeToString(latest.Values.Data), "encoding": latest.Values.GetEncodingString(),
	}))
}
