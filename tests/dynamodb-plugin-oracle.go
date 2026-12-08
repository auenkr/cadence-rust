// This file is copied alongside db.go as a test on the GitHub Actions runner.
package dynamodb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"testing"

	uconfig "go.uber.org/config"

	"github.com/uber/cadence/common/config"
	"github.com/uber/cadence/common/log"
	"github.com/uber/cadence/common/persistence/nosql"
	_ "github.com/uber/cadence/common/persistence/nosql/nosqlplugin/cassandra"
)

func TestDynamoDBPluginOracle(t *testing.T) {
	cfgFile := os.Getenv("DYNAMODB_ORACLE_CONFIG")
	provider, err := uconfig.NewYAML(uconfig.File(cfgFile))
	if err != nil {
		t.Fatal(err)
	}
	var cfg config.Config
	if err := provider.Get(uconfig.Root).Populate(&cfg); err != nil {
		t.Fatal(err)
	}
	if err := cfg.Persistence.Validate(); err != nil {
		t.Fatal(err)
	}
	noSQL := cfg.Persistence.DataStores[cfg.Persistence.DefaultStore].NoSQL
	logger := log.NewNoop()
	db, err := NewDynamoDB(*noSQL, logger)
	if db != nil || err == nil {
		t.Fatalf("expected constructor failure, got %v, %v", db, err)
	}
	zero := &ddb{}
	outcomes := map[string]string{
		"NewDynamoDB":                        "error: " + err.Error(),
		"PluginName":                         zero.PluginName(),
		"IsConditionFailedError/nil":         fmt.Sprint(zero.IsConditionFailedError(nil)),
		"IsConditionFailedError/sentinel":    fmt.Sprint(zero.IsConditionFailedError(errConditionFailed)),
		"IsConditionFailedError/same-message": fmt.Sprint(zero.IsConditionFailedError(errors.New(errConditionFailed.Error()))),
	}
	handle := reflect.ValueOf(zero)
	for i := 0; i < handle.NumMethod(); i++ {
		method := handle.Type().Method(i).Name
		switch method {
		case "PluginName", "IsConditionFailedError":
			continue
		}
		outcomes[method] = dynamoDBMethodOutcome(t, handle.Method(i))
	}
	data, err := json.Marshal(outcomes)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(os.Getenv("DYNAMODB_GO_OUTCOMES"), data, 0600); err != nil {
		t.Fatal(err)
	}
	if nosql.PluginRegistered(noSQL.PluginName) {
		t.Fatalf("unexpected plugin registration: %s", noSQL.PluginName)
	}
	if db, err := nosql.NewNoSQLDB(noSQL, logger, nil); db != nil || err == nil {
		t.Fatalf("expected unregistered plugin error, got %v, %v", db, err)
	} else if err := os.WriteFile(os.Getenv("DYNAMODB_GO_REGISTRY"), []byte(err.Error()), 0600); err != nil {
		t.Fatal(err)
	}
}

func dynamoDBMethodOutcome(t *testing.T, method reflect.Value) (outcome string) {
	t.Helper()
	defer func() {
		if payload := recover(); payload != nil {
			outcome = fmt.Sprintf("panic: %v", payload)
		}
	}()
	ctx := reflect.ValueOf(context.Background())
	args := make([]reflect.Value, method.Type().NumIn())
	for i := range args {
		typ := method.Type().In(i)
		args[i] = reflect.Zero(typ)
		if typ == reflect.TypeFor[context.Context]() {
			args[i] = ctx
		}
	}
	returns := method.Call(args)
	if n := len(returns); n > 0 {
		if err, ok := returns[n-1].Interface().(error); ok {
			for _, result := range returns[:n-1] {
				if !result.IsZero() {
					t.Fatalf("unexpected result alongside error: %v", result)
				}
			}
			return "error: " + err.Error()
		}
	}
	t.Fatal("stub unexpectedly succeeded")
	return ""
}
