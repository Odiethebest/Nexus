package kworker

import (
	"context"
	"log/slog"
	"slices"
	"sync"

	"github.com/twmb/franz-go/pkg/kgo"
)

// offsetTracker knows which records of each partition are still being worked
// on, and commits a partition only up to the oldest of them.
//
// Committing an offset tells Kafka that everything before it is done, but the
// pool finishes records in any order. If every record committed itself, a
// fast one would also commit the slow one in front of it, and after a restart
// the slow one would never be fetched again.
type offsetTracker struct {
	committer recordCommitter
	log       *slog.Logger

	mu         sync.Mutex
	partitions map[int32]*progress
	committing bool // a commit is on its way to the broker
}

// progress is where one partition stands. It only remembers what is in the
// pool right now, so a record that takes forever does not make it grow.
type progress struct {
	unfinished []*kgo.Record // oldest first
	newest     *kgo.Record   // the last one handed to the pool
	advanced   bool          // the oldest one finished since the last commit
}

func newOffsetTracker(c recordCommitter, log *slog.Logger) *offsetTracker {
	return &offsetTracker{committer: c, log: log, partitions: map[int32]*progress{}}
}

// begin has to be called in the order the records were polled, and before the
// record reaches the pool: one that is not known yet holds nothing back.
func (o *offsetTracker) begin(rec *kgo.Record) {
	o.mu.Lock()
	defer o.mu.Unlock()
	p := o.partitions[rec.Partition]
	if p == nil {
		p = &progress{}
		o.partitions[rec.Partition] = p
	}
	p.unfinished = append(p.unfinished, rec)
	p.newest = rec
}

// finish crosses rec off and commits what that makes committable, which is
// nothing as long as an older record is unfinished.
//
// There is only one commit at a time, because two could arrive in the wrong
// order and move an offset back. Whoever finishes in the meantime does not
// wait: the one already committing goes another round and takes it along.
func (o *offsetTracker) finish(ctx context.Context, rec *kgo.Record) {
	o.mu.Lock()
	defer o.mu.Unlock()
	p := o.partitions[rec.Partition]
	i := slices.Index(p.unfinished, rec)
	p.unfinished = slices.Delete(p.unfinished, i, i+1)
	p.advanced = p.advanced || i == 0

	if o.committing {
		return
	}
	o.committing = true
	defer func() { o.committing = false }()
	for upTo := o.committable(); len(upTo) > 0; upTo = o.committable() {
		o.mu.Unlock()
		err := o.committer.CommitRecords(ctx, upTo...)
		o.mu.Lock()
		if err != nil {
			// The next record of the partition commits past this one. Until
			// then a restart only repeats work that is already done.
			o.log.Warn("commit offsets", "err", err)
		}
	}
}

// committable returns the record to commit for each partition that moved.
func (o *offsetTracker) committable() (upTo []*kgo.Record) {
	for _, p := range o.partitions {
		if !p.advanced {
			continue
		}
		p.advanced = false
		rec := p.newest
		if len(p.unfinished) > 0 {
			before := *p.unfinished[0]
			before.Offset-- // CommitRecords commits the offset after the record it is given
			rec = &before
		}
		upTo = append(upTo, rec)
	}
	return upTo
}
