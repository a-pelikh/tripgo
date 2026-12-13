package kafka

import (
	"context"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	batchSize          = 16
	parallelPartitions = 4
)

type Handler interface {
	Handle(ctx context.Context, record *kgo.Record) error
}

// Run stops fetching on shutdown. workCtx gives in-flight commands time to finish.
func (c *Client) Run(ctx, workCtx context.Context, h Handler) {
	for ctx.Err() == nil {
		fetches := c.broker.PollRecords(ctx, batchSize)
		if fetches.IsClientClosed() {
			return
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			if ctx.Err() == nil {
				c.log.ErrorContext(ctx, "fetch commands", "topic", topic, "partition", partition, "error", err)
			}
		})
		commits, failed := processBatch(ctx, workCtx, fetches, h)
		if len(commits) > 0 {
			commitCtx, cancel := context.WithTimeout(workCtx, 3*time.Second)
			if err := c.broker.CommitRecords(commitCtx, commits...); err != nil {
				c.log.ErrorContext(workCtx, "commit command offsets", "error", err)
			}
			cancel()
		}
		// PollRecords уже передвинул локальную позицию. Если DLQ не подтвердила
		// запись, нельзя пропустить её коммитом следующего сообщения.
		for _, r := range failed {
			c.broker.SetOffsets(map[string]map[int32]kgo.EpochOffset{
				r.Topic: {r.Partition: {Epoch: r.LeaderEpoch, Offset: r.Offset}},
			})
		}
		c.broker.AllowRebalance()
	}
}

type partitionBatch struct {
	records []*kgo.Record
	last    *kgo.Record
	failed  *kgo.Record
}

func processBatch(ctx, workCtx context.Context, fetches kgo.Fetches, h Handler) (commits, failed []*kgo.Record) {
	// Подписка на один топик. Даже при нескольких fetch одного раздела
	// только одна горутина последовательно обрабатывает его сообщения.
	partitions := make(map[int32]*partitionBatch)
	fetches.EachRecord(func(r *kgo.Record) {
		if partitions[r.Partition] == nil {
			partitions[r.Partition] = &partitionBatch{}
		}
		b := partitions[r.Partition]
		b.records = append(b.records, r)
	})

	var wg sync.WaitGroup
	slots := make(chan struct{}, parallelPartitions)
	for _, b := range partitions {
		slots <- struct{}{}
		wg.Go(func() {
			defer func() { <-slots }()
			for _, r := range b.records {
				if ctx.Err() != nil {
					return
				}
				if err := h.Handle(workCtx, r); err != nil {
					b.failed = r
					return
				}
				b.last = r
			}
		})
	}
	wg.Wait()
	for _, b := range partitions {
		if b.last != nil {
			commits = append(commits, b.last)
		}
		if b.failed != nil {
			failed = append(failed, b.failed)
		}
	}
	return commits, failed
}
