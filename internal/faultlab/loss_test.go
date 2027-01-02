//go:build faultlab && unix

package faultlab

import (
	"context"
	"log/slog"
	"net/http"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"nexus/internal/replay"
)

// Delivering a message twice is allowed in every test below, not delivering
// it is not: that is what at-least-once means.

// Redis refuses connections for three seconds while messages keep coming.
// The lane has to catch up once Redis is back, without anyone restarting it.
func TestRedisOutage(t *testing.T) {
	t.Parallel()
	l := newLab(t, 12)
	hook := newEndpoint(t, map[string]reply{"/ok": always(0, http.StatusOK)})
	l.startWorker(t)
	l.expectMoving(t, hook)

	var ids []string
	for i := range 400 { // 50 a second for 8 seconds
		switch i {
		case 100:
			l.redis.shut()
		case 250:
			l.redis.open(t)
		}
		ids = append(ids, l.publish(t, hook.URL+"/ok"))
		time.Sleep(20 * time.Millisecond)
	}
	l.expectDelivered(t, hook, 20*time.Second, ids...)
}

// The worker goes away while one message is unfinished and a later one from
// the same partition is already done. The next worker has to pick the
// unfinished one up.
func TestRestartWithUnfinishedMessage(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		path string // where the first message goes
		sig  syscall.Signal
	}{
		{"slow/SIGKILL", "/slow", syscall.SIGKILL},
		{"slow/SIGTERM", "/slow", syscall.SIGTERM},
		{"backoff/SIGKILL", "/flaky", syscall.SIGKILL},
		{"backoff/SIGTERM", "/flaky", syscall.SIGTERM},
		{"finished/SIGKILL", "/ok", syscall.SIGKILL}, // control: nothing to lose
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			l := newLab(t, 1)
			hook := newEndpoint(t, map[string]reply{
				"/ok":    always(0, http.StatusOK),
				"/slow":  always(5*time.Second, http.StatusOK),
				"/flaky": failFirst,
			})
			w := l.startWorker(t)
			l.expectMoving(t, hook)

			id := l.publish(t, hook.URL+tc.path)
			if !until(10*time.Second, func() bool { n, _ := hook.counts(id); return n == 1 }) {
				t.Fatal("setup: the first message never reached the endpoint")
			}
			l.expectMoving(t, hook)
			time.Sleep(300 * time.Millisecond) // let the later message commit
			if tc.path != "/ok" && len(hook.missing(id)) == 0 {
				t.Fatal("setup: the first message finished before the restart")
			}
			w.stop(t, tc.sig)

			l.startWorker(t)
			l.expectMoving(t, hook)
			l.expectDelivered(t, hook, 10*time.Second, id)
		})
	}
}

// The same restart with real concurrency: 12 partitions, 20 messages a
// second, every fourth endpoint slow.
func TestRestartUnderLoad(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		sig  syscall.Signal
	}{
		{"SIGKILL", syscall.SIGKILL},
		{"SIGTERM", syscall.SIGTERM},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			l := newLab(t, 12)
			hook := newEndpoint(t, map[string]reply{
				"/ok":   always(10*time.Millisecond, http.StatusOK),
				"/slow": always(1500*time.Millisecond, http.StatusOK),
			})
			w := l.startWorker(t)
			l.expectMoving(t, hook)

			var ids []string
			for i := range 200 {
				if i == 120 {
					w.stop(t, tc.sig)
				}
				path := "/ok"
				if i%4 == 0 {
					path = "/slow"
				}
				ids = append(ids, l.publish(t, hook.URL+path))
				time.Sleep(50 * time.Millisecond)
			}

			l.startWorker(t)
			l.expectDelivered(t, hook, 45*time.Second, ids...)
		})
	}
}

// The first attempt fails and the worker dies during the second. By then the
// history has a row for the message, but it says "failed".
func TestCrashDuringRetry(t *testing.T) {
	t.Parallel()
	l := newLab(t, 1)
	hook := newEndpoint(t, map[string]reply{
		"/ok": always(0, http.StatusOK),
		"/flaky": func(nth int) (time.Duration, int) {
			if nth == 2 {
				return 10 * time.Second, http.StatusOK // the worker dies waiting for this one
			}
			return failFirst(nth)
		},
	})
	w := l.startWorker(t)
	id := l.publish(t, hook.URL+"/flaky")
	if !until(30*time.Second, func() bool { n, _ := hook.counts(id); return n == 2 }) {
		t.Fatal("setup: the message was never retried")
	}
	w.stop(t, syscall.SIGKILL)

	l.startWorker(t)
	l.expectMoving(t, hook)
	l.expectDelivered(t, hook, 10*time.Second, id)
}

// The endpoint rejects a message and it is dead-lettered. Then the endpoint
// gets fixed and an operator replays the dead letter.
func TestReplayDeadLetter(t *testing.T) {
	t.Parallel()
	l := newLab(t, 1)
	var fixed atomic.Bool
	hook := newEndpoint(t, map[string]reply{
		"/ok": always(0, http.StatusOK),
		"/broken": func(int) (time.Duration, int) {
			if fixed.Load() {
				return 0, http.StatusOK
			}
			return 0, http.StatusBadRequest
		},
	})
	l.startWorker(t)
	id := l.publish(t, hook.URL+"/broken")
	if !until(20*time.Second, func() bool { return l.row(id) == "dlq" }) {
		t.Fatal("setup: the message was never dead-lettered")
	}

	fixed.Store(true)
	n, err := replay.New(l.cfg, slog.New(slog.DiscardHandler)).Replay(context.Background(), laneDLQ, 100)
	if err != nil || n != 1 {
		t.Fatalf("Replay = %d, %v; want 1 replayed message", n, err)
	}
	l.expectMoving(t, hook)
	l.expectDelivered(t, hook, 10*time.Second, id)
}

// failFirst answers the first request for a message with a 503.
func failFirst(nth int) (time.Duration, int) {
	if nth == 1 {
		return 0, http.StatusServiceUnavailable
	}
	return 0, http.StatusOK
}

// expectMoving publishes an ordinary message and waits for it to arrive. In
// a lab with one partition, everything published before it has then had its
// turn.
func (l *lab) expectMoving(t *testing.T, hook *endpoint) {
	t.Helper()
	id := l.publish(t, hook.URL+"/ok")
	// A killed worker keeps its partitions until its 30s session expires.
	if !until(60*time.Second, func() bool { return len(hook.missing(id)) == 0 }) {
		t.Fatalf("setup: the lane is not moving; worker log: %s", logPath(t))
	}
}

// expectDelivered fails unless every message reaches the endpoint, the
// history says so, and the lane ends up with nothing left to commit.
func (l *lab) expectDelivered(t *testing.T, hook *endpoint, within time.Duration, ids ...string) {
	t.Helper()
	if !until(within, func() bool { return len(hook.missing(ids...)) == 0 }) {
		lost := hook.missing(ids...)
		requests, _ := hook.counts(lost[0])
		t.Errorf("%d of %d messages were never delivered, consumer lag %d; the first one: requests=%d history=%q; worker log: %s",
			len(lost), len(ids), l.lag(t), requests, l.row(lost[0]), logPath(t))
		return
	}
	for _, id := range ids {
		if !until(10*time.Second, func() bool { return l.row(id) == "delivered" }) {
			t.Errorf("%s was delivered, but the history says %q", id, l.row(id))
			break
		}
	}
	if !until(10*time.Second, func() bool { return l.lag(t) == 0 }) {
		t.Errorf("every message was delivered, but the lane still has a consumer lag of %d", l.lag(t))
	}
}
