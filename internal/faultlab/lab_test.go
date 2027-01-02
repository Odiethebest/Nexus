//go:build faultlab && unix

// Package faultlab breaks the pipeline on purpose and checks that no message
// is lost: Redis refuses connections, the worker is killed or stopped in the
// middle of a delivery, a dead letter is replayed. Run with:
//
//	go test -tags=faultlab -count=1 ./internal/faultlab/
//
// Needs the PostgreSQL server binaries (initdb, pg_ctl, postgres) but no
// Docker. The worker is the real cmd/worker binary, rebuilt on every run.
// PostgreSQL is a throwaway cluster, Redis is miniredis behind a gate that
// can refuse connections, and the broker is kfake.
package faultlab

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"nexus/internal/kbroker"
	"nexus/internal/store"
)

// Every test drives the webhook.high lane. Its topic and its consumer group
// share one name.
const (
	lane    = "nexus.webhook.high"
	laneDLQ = "nexus.dlq.webhook.high"
)

// Set once by TestMain, read by every test.
var (
	workerBin string
	runDir    string // working directory of the workers
	logDir    string // survives the run, replaced by the next one
	pgAddr    string
)

func TestMain(m *testing.M) {
	code, err := runLab(m)
	if err != nil {
		fmt.Fprintln(os.Stderr, "faultlab:", err)
		code = 1
	}
	os.Exit(code)
}

func runLab(m *testing.M) (int, error) {
	pgBin, err := findPostgres()
	if err != nil {
		return 1, err
	}
	dir, err := os.MkdirTemp("", "nexus-faultlab-")
	if err != nil {
		return 1, err
	}
	stopJanitor, err := startJanitor(dir, pgBin)
	if err != nil {
		return 1, err
	}
	defer stopJanitor()

	runDir = filepath.Join(dir, "run", "cwd")
	logDir = filepath.Join(os.TempDir(), "nexus-faultlab-logs")
	if err := errors.Join(os.RemoveAll(logDir), os.MkdirAll(logDir, 0o755), os.MkdirAll(runDir, 0o755)); err != nil {
		return 1, err
	}

	workerBin = filepath.Join(dir, "worker")
	if out, err := exec.Command("go", "build", "-o", workerBin, "nexus/cmd/worker").CombinedOutput(); err != nil {
		return 1, fmt.Errorf("build worker: %w\n%s", err, out)
	}
	if pgAddr, err = startPostgres(dir, pgBin); err != nil {
		return 1, err
	}
	return m.Run(), nil
}

// startJanitor stops every process started from dir and deletes dir once this
// process is gone. A test binary that panics, times out or is stopped from an
// IDE never reaches its own cleanup and would leave PostgreSQL and workers
// running. The shell waits on a pipe that only we hold open, so it notices
// all of those cases as well as a normal exit.
func startJanitor(dir, pgBin string) (stop func(), err error) {
	sh := exec.Command("sh", "-c", `
		cat >/dev/null
		pkill -KILL -f "$LAB/worker"
		"$PG_BIN/pg_ctl" -D "$LAB/pg" -m immediate -w stop >/dev/null 2>&1
		rm -rf "$LAB"`)
	sh.Env = append(os.Environ(), "LAB="+dir, "PG_BIN="+pgBin)
	sh.SysProcAttr = &syscall.SysProcAttr{Setpgid: true} // out of reach of Ctrl-C
	pipe, err := sh.StdinPipe()
	if err != nil {
		return nil, err
	}
	if err := sh.Start(); err != nil {
		return nil, err
	}
	return func() { _ = pipe.Close(); _ = sh.Wait() }, nil
}

// findPostgres returns the directory holding the server binaries, which
// Homebrew and Debian both keep off PATH.
func findPostgres() (string, error) {
	if dir := os.Getenv("PG_BIN"); dir != "" {
		return dir, nil
	}
	if path, err := exec.LookPath("postgres"); err == nil {
		return filepath.Dir(path), nil
	}
	for _, pattern := range []string{
		"/opt/homebrew/opt/postgresql@*/bin/postgres",
		"/usr/local/opt/postgresql@*/bin/postgres",
		"/usr/lib/postgresql/*/bin/postgres",
	} {
		if found, _ := filepath.Glob(pattern); len(found) > 0 {
			return filepath.Dir(found[len(found)-1]), nil
		}
	}
	return "", errors.New("no PostgreSQL server binaries found; install PostgreSQL or set PG_BIN")
}

func startPostgres(dir, pgBin string) (addr string, err error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	addr = ln.Addr().String()
	_ = ln.Close()
	_, port, _ := net.SplitHostPort(addr)

	data := filepath.Join(dir, "pg")
	for _, args := range [][]string{
		{"initdb", "-D", data, "-U", "nexus", "-A", "trust", "-E", "UTF8", "--locale=C", "--no-sync"},
		{"pg_ctl", "-D", data, "-l", filepath.Join(dir, "pg.log"), "-w", "-o",
			"-p " + port + " -c listen_addresses=127.0.0.1 -c unix_socket_directories= -c fsync=off -c max_connections=300", "start"},
	} {
		cmd := exec.Command(filepath.Join(pgBin, args[0]), args[1:]...)
		cmd.Env = append(os.Environ(), "LC_ALL=C") // macOS: the server will not start without a valid locale
		if out, err := cmd.CombinedOutput(); err != nil {
			return "", fmt.Errorf("%s: %w\n%s", args[0], err, out)
		}
	}
	return addr, nil
}

// lab is one isolated pipeline: its own broker, Redis and database.
type lab struct {
	cfg   kbroker.Config
	redis *gate
	pub   *kbroker.Publisher
	store *store.Store
	env   []string // what the workers get, nothing else
}

var labs atomic.Int32

func newLab(t *testing.T, partitions int32) *lab {
	t.Helper()
	ctx := context.Background()

	topics := append(kbroker.AllTopics(), kbroker.AllDLQTopics()...)
	broker, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(partitions, topics...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(broker.Close)

	db := fmt.Sprintf("lab%d", labs.Add(1))
	admin, err := sql.Open("pgx", "postgres://nexus@"+pgAddr+"/postgres?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	if _, err := admin.ExecContext(ctx, "CREATE DATABASE "+db); err != nil {
		t.Fatal(err)
	}
	dsn := "postgres://nexus@" + pgAddr + "/" + db + "?sslmode=disable"

	l := &lab{
		cfg: kbroker.Config{
			Brokers: broker.ListenAddrs(), ClientID: "nexus",
			TopicPartitions: partitions, ReplicationFactor: 1,
		},
		redis: newGate(t, miniredis.RunT(t).Addr()),
	}
	l.env = []string{
		"KAFKA_BROKERS=" + strings.Join(l.cfg.Brokers, ","),
		"POSTGRES_DSN=" + dsn,
		"REDIS_URL=redis://" + l.redis.addr + "/0",
		"METRICS_ADDR=127.0.0.1:0",
	}
	if l.store, err = store.New(dsn); err != nil {
		t.Fatal(err)
	}
	if err := l.store.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if l.pub, err = kbroker.NewPublisher(l.cfg); err != nil {
		t.Fatal(err)
	}
	return l
}

// publish sends one high-priority event whose webhook goes to url.
func (l *lab) publish(t *testing.T, url string) (id string) {
	t.Helper()
	id, err := l.pub.Publish(context.Background(), "order.created", "high", map[string]any{"webhook_url": url})
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// row is the status in the notification history for the webhook channel.
func (l *lab) row(id string) string {
	rows, err := l.store.GetByMessageID(context.Background(), id)
	if err != nil {
		return err.Error()
	}
	for _, r := range rows {
		if r.Channel == string(kbroker.ChannelWebhook) {
			return r.Status
		}
	}
	return "none"
}

// lag counts the records the lane has not committed yet. Zero means that no
// restart can bring anything back.
func (l *lab) lag(t *testing.T) int64 {
	t.Helper()
	client, err := kgo.NewClient(l.cfg.BaseOpts()...)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	groups, err := kadm.NewClient(client).Lag(context.Background(), lane)
	if err == nil {
		err = groups.Error() // otherwise a failed lookup would read as zero
	}
	if err != nil {
		t.Fatal(err)
	}
	return groups[lane].Lag.Total()
}

// worker is one running cmd/worker process.
type worker struct {
	proc   *os.Process
	exited chan struct{}
}

func (l *lab) startWorker(t *testing.T) *worker {
	t.Helper()
	log, err := os.OpenFile(logPath(t), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()

	cmd := exec.Command(workerBin)
	// cmd/worker loads .env from its working directory or up to two levels
	// above it. From this package that is the developer's real one, so run it
	// somewhere else and pass on nothing from our own environment.
	cmd.Dir = runDir
	cmd.Env = l.env
	cmd.Stdout, cmd.Stderr = log, log
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	w := &worker{proc: cmd.Process, exited: make(chan struct{})}
	go func() { _ = cmd.Wait(); close(w.exited) }()
	t.Cleanup(func() { _ = w.proc.Kill(); <-w.exited })
	return w
}

// stop signals the worker and waits for it to exit.
func (w *worker) stop(t *testing.T, sig syscall.Signal) {
	t.Helper()
	_ = w.proc.Signal(sig)
	select {
	case <-w.exited:
	case <-time.After(30 * time.Second):
		t.Fatalf("worker still running 30s after the signal %q", sig)
	}
}

func logPath(t *testing.T) string {
	return filepath.Join(logDir, strings.NewReplacer("/", "_", " ", "_").Replace(t.Name())+".log")
}

// reply is how an endpoint treats the nth request for one message, counting
// from 1: how long it holds the request and what it answers.
type reply func(nth int) (hold time.Duration, status int)

func always(hold time.Duration, status int) reply {
	return func(int) (time.Duration, int) { return hold, status }
}

// endpoint is the customer's side of a webhook.
type endpoint struct {
	URL string

	mu        sync.Mutex
	requests  map[string]int // by message id
	delivered map[string]int // of those, answered with a 2xx
}

func newEndpoint(t *testing.T, paths map[string]reply) *endpoint {
	e := &endpoint{requests: map[string]int{}, delivered: map[string]int{}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var event kbroker.Event
		if err := json.NewDecoder(r.Body).Decode(&event); err != nil {
			t.Errorf("webhook body: %v", err)
		}
		e.mu.Lock()
		e.requests[event.MessageID]++
		nth := e.requests[event.MessageID]
		e.mu.Unlock()

		hold, status := paths[r.URL.Path](nth)
		select {
		case <-time.After(hold):
		case <-r.Context().Done(): // the worker hung up or died
			return
		}
		if status < 300 {
			e.mu.Lock()
			e.delivered[event.MessageID]++
			e.mu.Unlock()
		}
		w.WriteHeader(status)
	}))
	t.Cleanup(func() { srv.CloseClientConnections(); srv.Close() })
	e.URL = srv.URL
	return e
}

func (e *endpoint) counts(id string) (requests, delivered int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.requests[id], e.delivered[id]
}

// missing returns the messages that were never delivered.
func (e *endpoint) missing(ids ...string) (out []string) {
	for _, id := range ids {
		if _, delivered := e.counts(id); delivered == 0 {
			out = append(out, id)
		}
	}
	return out
}

// gate is a TCP proxy that can refuse connections, so a client sees a real
// outage instead of a mocked error and its own retries stay in play.
type gate struct {
	addr, target string

	mu    sync.Mutex
	ln    net.Listener
	conns []net.Conn
}

func newGate(t *testing.T, target string) *gate {
	g := &gate{addr: "127.0.0.1:0", target: target}
	g.open(t)
	t.Cleanup(g.shut)
	return g
}

func (g *gate) open(t *testing.T) {
	t.Helper()
	ln, err := net.Listen("tcp", g.addr)
	if err != nil {
		t.Fatal(err)
	}
	g.mu.Lock()
	g.ln, g.addr = ln, ln.Addr().String()
	g.mu.Unlock()
	go func() {
		for {
			client, err := ln.Accept()
			if err != nil {
				return
			}
			server, err := net.Dial("tcp", g.target)
			if err != nil {
				_ = client.Close()
				continue
			}
			g.mu.Lock()
			if g.ln != ln { // shut while we were dialling
				g.mu.Unlock()
				_, _ = client.Close(), server.Close()
				return
			}
			g.conns = append(g.conns, client, server)
			g.mu.Unlock()
			pipe := func(dst, src net.Conn) { _, _ = io.Copy(dst, src); _ = dst.Close(); _ = src.Close() }
			go pipe(server, client)
			go pipe(client, server)
		}
	}()
}

// shut refuses new connections and cuts the open ones.
func (g *gate) shut() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.ln != nil {
		_ = g.ln.Close()
	}
	for _, c := range g.conns {
		_ = c.Close()
	}
	g.ln, g.conns = nil, nil
}

// until polls cond for up to d and reports whether it became true.
func until(d time.Duration, cond func() bool) bool {
	for deadline := time.Now().Add(d); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if cond() {
			return true
		}
	}
	return cond()
}
