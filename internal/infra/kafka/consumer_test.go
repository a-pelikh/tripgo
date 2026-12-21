package kafka

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

type handleFunc func(context.Context, *kgo.Record) error

func (f handleFunc) Handle(ctx context.Context, r *kgo.Record) error {
	return f(ctx, r)
}

func batch(partitions int32) kgo.Fetches {
	parts := make([]kgo.FetchPartition, partitions)
	for p := range partitions {
		parts[p] = kgo.FetchPartition{Partition: p, Records: []*kgo.Record{
			{Partition: p, Offset: 10},
			{Partition: p, Offset: 11},
			{Partition: p, Offset: 12},
		}}
	}
	return kgo.Fetches{{Topics: []kgo.FetchTopic{{Topic: "commands", Partitions: parts}}}}
}

func TestPartitionsRunInParallelAndCommitOnlyProcessedOffsets(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	started := make(chan struct{})
	var next [2]atomic.Int64
	handle := func(ctx context.Context, r *kgo.Record) error {
		if want := next[r.Partition].Add(1) + 9; r.Offset != want {
			t.Errorf("partition %d processed offset %d, expected %d", r.Partition, r.Offset, want)
		}
		switch {
		case r.Partition == 0 && r.Offset == 10:
			select {
			case <-started:
			case <-ctx.Done():
				t.Error("partition 0 blocked partition 1")
			}
		case r.Partition == 1 && r.Offset == 10:
			close(started)
		case r.Partition == 0 && r.Offset == 11:
			return errors.New("DLQ unavailable")
		}
		return nil
	}
	commits, failed := processBatch(ctx, ctx, batch(2), handleFunc(handle))
	if len(failed) != 1 || failed[0].Partition != 0 || failed[0].Offset != 11 || len(commits) != 2 {
		t.Fatalf("unexpected commits or failures: %v, %v", commits, failed)
	}
	for _, r := range commits {
		if r.Offset != []int64{10, 12}[r.Partition] {
			t.Errorf("partition %d would commit past a failure or miss records: %d", r.Partition, r.Offset)
		}
	}
}

func TestShutdownFinishesOnlyCurrentRecord(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	handle := func(work context.Context, _ *kgo.Record) error {
		cancel()
		return work.Err()
	}
	commits, failed := processBatch(ctx, t.Context(), batch(1), handleFunc(handle))
	if len(failed) != 0 || len(commits) != 1 || commits[0].Offset != 10 {
		t.Fatalf("unexpected shutdown offsets: %v, %v", commits, failed)
	}
}
