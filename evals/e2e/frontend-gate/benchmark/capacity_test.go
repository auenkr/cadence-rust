//go:build sdkcapacity

package main

import (
	"reflect"
	"testing"
	"time"
)

func TestCapacitySchedulePartitionsTargetRate(t *testing.T) {
	// Check timing math only. This deliberately performs no SDK or server work.
	const rate, duration, shards = 3899, 20, 5
	begin := time.Unix(77, 0)
	counts := make([]int, duration)
	for shard := range shards {
		for seq := shard; seq < rate*duration; seq += shards {
			second := int(capacityDeadline(begin, seq, rate).Sub(begin) / time.Second)
			counts[second]++
		}
	}
	for sec, count := range counts {
		if count != rate {
			t.Fatalf("second %d has %d offers, want %d", sec, count, rate)
		}
	}
}

func TestCapacityClosedReturnsEverySequence(t *testing.T) {
	rows := capacityClosed(200, 32, func(row *capacitySample, _ time.Time) {
		row.Started = int64(row.Sequence) + 7
	})
	for index, row := range rows {
		if row.Sequence != index || row.Started != int64(index)+7 {
			t.Fatalf("row %d was not processed exactly once: %+v", index, row)
		}
	}
	if got := capacityClosed(0, 32, nil); !reflect.DeepEqual(got, []capacitySample{}) {
		t.Fatalf("zero jobs returned %+v", got)
	}
}
