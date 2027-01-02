package kworker

import (
	"context"
	"log/slog"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

func newTestTracker(com *fakeCommitter) *offsetTracker {
	return newOffsetTracker(com, slog.New(slog.DiscardHandler))
}

func beginAll(o *offsetTracker, partition int32, offsets ...int64) []*kgo.Record {
	recs := make([]*kgo.Record, 0, len(offsets))
	for _, offset := range offsets {
		rec := &kgo.Record{Topic: "t", Partition: partition, Offset: offset}
		o.begin(rec)
		recs = append(recs, rec)
	}
	return recs
}

// Regression: every record used to commit itself, so a fast one also
// committed the slow one in front of it.
func TestOffsetsStopAtTheOldestUnfinishedRecord(t *testing.T) {
	com := &fakeCommitter{}
	o := newTestTracker(com)
	// The gap is deliberate: a compacted topic does not number its records
	// one after another.
	r := beginAll(o, 0, 10, 11, 15, 16)

	o.finish(context.Background(), r[2])
	o.finish(context.Background(), r[3])
	if got := com.positions[0]; len(got) != 0 {
		t.Fatalf("committed %v while 10 and 11 were unfinished", got)
	}

	o.finish(context.Background(), r[0])
	if got := com.positions[0]; !slices.Equal(got, []int64{11}) {
		t.Fatalf("committed %v after 10 finished, want [11]: 11 is still unfinished", got)
	}

	o.finish(context.Background(), r[1])
	if got := com.positions[0]; !slices.Equal(got, []int64{11, 17}) {
		t.Fatalf("committed %v once everything finished, want [11 17]", got)
	}
}

// A stuck record must not hold back the other partitions of the lane.
func TestOffsetsKeepPartitionsApart(t *testing.T) {
	com := &fakeCommitter{}
	o := newTestTracker(com)
	beginAll(o, 0, 5) // never finishes
	r := beginAll(o, 1, 7, 8)

	o.finish(context.Background(), r[0])
	o.finish(context.Background(), r[1])

	if got := com.positions[0]; len(got) != 0 {
		t.Errorf("partition 0 committed %v, its only record is unfinished", got)
	}
	if got := com.positions[1]; !slices.Equal(got, []int64{8, 9}) {
		t.Errorf("partition 1 committed %v, want [8 9]", got)
	}
}

// A record that finishes while a commit is on its way leaves without one of
// its own. The commit after that has to take it along.
func TestOffsetsFinishedDuringACommit(t *testing.T) {
	com := &fakeCommitter{}
	o := newTestTracker(com)
	r := beginAll(o, 0, 1, 2, 3, 4)
	other := beginAll(o, 1, 1)
	com.onCommit = func([]*kgo.Record) {
		com.onCommit = nil // only during the first one
		o.finish(context.Background(), r[1])
		o.finish(context.Background(), r[3]) // 3 is still unfinished
		o.finish(context.Background(), other[0])
	}

	o.finish(context.Background(), r[0])

	if got := com.positions[0]; !slices.Equal(got, []int64{2, 3}) {
		t.Errorf("partition 0 committed %v, want [2 3]", got)
	}
	if got := com.positions[1]; !slices.Equal(got, []int64{2}) {
		t.Errorf("partition 1 committed %v, want [2]", got)
	}
	if com.commits != 2 {
		t.Errorf("%d commits, want 2: the second one covers both partitions", com.commits)
	}
}

// runPool hands recs to a pool in order, like Runner.Run does.
func runPool(t *testing.T, o *offsetTracker, size int, recs []*kgo.Record, handle func(*kgo.Record)) {
	t.Helper()
	queue := make(chan *kgo.Record)
	var pool sync.WaitGroup
	for range size {
		pool.Go(func() {
			for rec := range queue {
				handle(rec)
				o.finish(context.Background(), rec)
			}
		})
	}
	for _, rec := range recs {
		o.begin(rec)
		queue <- rec
	}
	close(queue)
	pool.Wait()
}

// The pool finishes records out of order, now and then with a slow one in
// between. No commit may cover an unfinished record or move an offset back,
// and in the end everything has to be covered.
func TestOffsetsWithABusyPool(t *testing.T) {
	const partitions, perPartition = 3, 700
	var done [partitions][perPartition]atomic.Bool
	com := &fakeCommitter{}
	com.onCommit = func(rs []*kgo.Record) {
		for _, rec := range rs {
			for i := range rec.Offset + 1 {
				if !done[rec.Partition][i].Load() {
					t.Errorf("partition %d: committed %d while %d was unfinished", rec.Partition, rec.Offset+1, i)
					break
				}
			}
		}
		// A round trip to the broker. Two commits on their way at once can
		// overtake each other here.
		time.Sleep(time.Duration(rand.IntN(100)) * time.Microsecond)
	}
	o := newTestTracker(com)

	var recs []*kgo.Record
	for i := range int64(partitions * perPartition) {
		recs = append(recs, &kgo.Record{Topic: "t", Partition: int32(i % partitions), Offset: i / partitions})
	}
	runPool(t, o, 16, recs, func(rec *kgo.Record) {
		if rec.Offset%50 == 0 {
			time.Sleep(2 * time.Millisecond)
		}
		done[rec.Partition][rec.Offset].Store(true)
	})

	for partition, p := range o.partitions {
		got := com.positions[partition]
		if !slices.IsSorted(got) {
			t.Errorf("partition %d: a later commit moved the offset back", partition)
		}
		if len(got) == 0 || got[len(got)-1] != perPartition {
			t.Errorf("partition %d: the final commit does not cover all %d records, so a restart would repeat some", partition, perPartition)
		}
		if left := len(p.unfinished); left != 0 {
			t.Errorf("partition %d: %d finished records are still remembered", partition, left)
		}
	}
}

// Regression: a commit takes several times as long as most records, and every
// record used to wait for one of its own. The pool spent its time queueing.
func TestOffsetsShareCommits(t *testing.T) {
	com := &fakeCommitter{onCommit: func([]*kgo.Record) { time.Sleep(5 * time.Millisecond) }}
	o := newTestTracker(com)

	var recs []*kgo.Record
	for i := range int64(300) {
		recs = append(recs, &kgo.Record{Topic: "t", Partition: int32(i % 3), Offset: i / 3})
	}
	runPool(t, o, 5, recs, func(*kgo.Record) { time.Sleep(time.Millisecond) })

	if com.commits > len(recs)/2 {
		t.Errorf("%d commits for %d records", com.commits, len(recs))
	}
	t.Logf("%d commits for %d records", com.commits, len(recs))
}
