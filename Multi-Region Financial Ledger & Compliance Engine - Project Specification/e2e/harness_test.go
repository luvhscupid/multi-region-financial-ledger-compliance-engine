// Package e2e starts the real binaries as real processes, against a real
// PostgreSQL and a real Redis, and then breaks things.
package e2e

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"

	"ledger/internal/fakes"
	"ledger/internal/queue"
	"ledger/internal/store"
)

var binary string

func TestMain(m *testing.M) {
	if os.Getenv("TEST_DATABASE_URL") == "" || os.Getenv("TEST_REDIS_URL") == "" || os.Getenv("TEST_S3_URL") == "" {
		fmt.Println("SKIPPED: set TEST_DATABASE_URL, TEST_REDIS_URL and TEST_S3_URL, or use ./run.sh test")
		os.Exit(0)
	}
	dir, _ := os.MkdirTemp("", "ledger")
	binary = filepath.Join(dir, "ledger")
	args := []string{"build", "-o", binary}
	if os.Getenv("RACE") == "1" {
		args = append(args, "-race")
	}
	if out, err := exec.Command("go", append(args, "../cmd/ledger")...).CombinedOutput(); err != nil {
		fmt.Printf("build: %v\n%s", err, out)
		os.Exit(1)
	}
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

// stack is one isolated copy of the system: its own database, a clean Redis
// and its own ports.
type stack struct {
	t        *testing.T
	env      []string
	dbName   string
	admin    *pgx.Conn
	store    *store.Store
	redis    *redis.ClusterClient
	gateway  string
	fakes    string
	run      string // makes IDs unique
	secret   string
	lastProc int
}

// logBuffer can be read while the process still writes to it.
type logBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *logBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *logBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

type proc struct {
	*exec.Cmd
	log  *logBuffer
	done chan struct{}
}

func freeAddr() string {
	l, _ := net.Listen("tcp", "127.0.0.1:0")
	defer l.Close()
	return l.Addr().String()
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func newStack(t *testing.T, env ...string) *stack {
	t.Helper()
	ctx := context.Background()
	s := &stack{t: t, secret: "test-secret", dbName: fmt.Sprintf("ledger_test_%d", rand.Uint32()), run: strconv.FormatUint(uint64(rand.Uint32()), 36)}
	admin, err := pgx.Connect(ctx, os.Getenv("TEST_DATABASE_URL"))
	must(t, err)
	s.admin = admin
	_, err = admin.Exec(ctx, "CREATE DATABASE "+s.dbName)
	must(t, err)
	cfg := admin.Config()
	dbURL := fmt.Sprintf("postgres://%s:%s@%s:%d/%s?sslmode=disable", cfg.User, cfg.Password, cfg.Host, cfg.Port, s.dbName)

	s.redis, err = queue.Connect(ctx, os.Getenv("TEST_REDIS_URL"))
	must(t, err)
	s.redisReady()
	s.wipeRedis()

	gw, fk := freeAddr(), freeAddr()
	s.gateway, s.fakes = "http://"+gw, "http://"+fk
	s.env = append(append(os.Environ(), "DATABASE_URL="+dbURL, "REDIS_URL="+os.Getenv("TEST_REDIS_URL"),
		"DOWNSTREAM_URL="+s.fakes, "PROVIDER_SECRETS=acmepay=test-secret", "BREAKER_COOLDOWN=1s",
		"S3_URL="+os.Getenv("TEST_S3_URL"), "S3_BUCKET="+s.bucket()), env...)
	if code, _ := s.s3("PUT", ""); code != 200 {
		t.Fatalf("make bucket: %d", code)
	}

	s.start("fakes", "ADDR="+fk)
	s.start("gateway", "ADDR="+gw)
	for _, u := range []string{s.fakes, s.gateway} {
		s.eventually("health of "+u, func() bool {
			r, err := http.Get(u + "/healthz")
			if err == nil {
				r.Body.Close()
			}
			return err == nil && r.StatusCode == 200
		})
	}
	s.store, err = store.Open(ctx, dbURL, time.Minute)
	must(t, err)
	must(t, s.store.Migrate(ctx))
	t.Cleanup(func() {
		s.store.DB.Close()
		admin.Exec(ctx, "DROP DATABASE "+s.dbName+" WITH (FORCE)")
		admin.Close(ctx)
		s.redis.Close()
	})
	return s
}

// redisReady waits until three masters each have a connected copy. A test before
// this one may have crashed a node.
func (s *stack) redisReady() {
	s.t.Helper()
	s.eventually("a whole Redis Cluster", func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		var whole atomic.Int32
		s.redis.ReloadState(ctx)
		s.redis.ForEachMaster(ctx, func(ctx context.Context, n *redis.Client) error {
			if n.InfoMap(ctx, "replication").Item("Replication", "connected_slaves") == "1" &&
				strings.Contains(n.ClusterInfo(ctx).Val(), "cluster_state:ok") {
				whole.Add(1)
			}
			return nil
		})
		return whole.Load() == 3
	})
}

func (s *stack) wipeRedis() {
	s.t.Helper()
	must(s.t, s.redis.ForEachMaster(context.Background(), func(ctx context.Context, n *redis.Client) error { return n.FlushDB(ctx).Err() }))
}

// redisKeys searches all masters; KEYS sent to one node sees only its own.
func (s *stack) redisKeys(pattern string) (keys []string) {
	var mu sync.Mutex
	s.redis.ForEachMaster(context.Background(), func(ctx context.Context, n *redis.Client) error {
		mu.Lock()
		defer mu.Unlock()
		keys = append(keys, n.Keys(ctx, pattern).Val()...)
		return nil
	})
	return keys
}

func (s *stack) start(service string, env ...string) *proc {
	s.t.Helper()
	p := &proc{Cmd: exec.Command(binary, service), log: &logBuffer{}, done: make(chan struct{})}
	p.Env = append(append([]string{}, s.env...), env...)
	p.Stderr = p.log
	must(s.t, p.Start())
	go func() { p.Wait(); close(p.done) }()
	s.t.Cleanup(func() {
		p.Process.Kill()
		<-p.done
		if strings.Contains(p.log.String(), "DATA RACE") || strings.Contains(p.log.String(), "panic:") {
			s.t.Errorf("%s log:\n%s", service, p.log)
		}
	})
	return p
}

func (s *stack) worker(env ...string) *proc {
	return s.start("worker", append(env, "ADDR=127.0.0.1:0")...)
}

// kill9 is the power cut: no signal handler runs, nothing is cleaned up.
func (p *proc) kill9() { p.Process.Signal(syscall.SIGKILL); <-p.done }

func (s *stack) eventually(what string, ok func() bool) {
	s.t.Helper()
	s.within(60*time.Second, what, ok)
}

func (s *stack) within(limit time.Duration, what string, ok func() bool) {
	s.t.Helper()
	for deadline := time.Now().Add(limit); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if ok() {
			return
		}
	}
	s.t.Fatalf("timed out waiting for: %s", what)
}

// ---- sending ---------------------------------------------------------------------

type ev map[string]any

func (s *stack) event(typ, acc, pay, amount string) ev {
	e := ev{"event_id": pay + "_" + strings.ToLower(typ), "account_id": acc, "payment_id": pay,
		"type": "PAYMENT_" + typ, "amount": amount, "currency": "EUR"}
	if typ == "CREATED" {
		e["billing_country"], e["customer_ip"] = "DE", "198.51.100.7"
	}
	return e
}

// sign is written out here on purpose. Tests that sign with the gateway's own
// function would still pass if that function used the wrong method.
func sign(secret, ts string, body []byte) string {
	m := hmac.New(sha256.New, []byte(secret))
	m.Write([]byte(ts + "." + string(body)))
	return hex.EncodeToString(m.Sum(nil))
}

var httpClient = &http.Client{Timeout: 15 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 200}}

func (s *stack) raw(body []byte, skew time.Duration, edit func(*http.Request)) *http.Response {
	ts := strconv.FormatInt(time.Now().Add(skew).Unix(), 10)
	req, _ := http.NewRequest("POST", s.gateway+"/v1/webhooks", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Provider", "acmepay")
	req.Header.Set("X-Signature-Timestamp", ts)
	req.Header.Set("X-Signature", sign(s.secret, ts, body))
	if edit != nil {
		edit(req)
	}
	res, err := httpClient.Do(req)
	if err != nil {
		s.t.Errorf("send: %v", err)
		return &http.Response{Header: http.Header{}}
	}
	io.Copy(io.Discard, res.Body)
	res.Body.Close()
	return res
}

func (s *stack) send(e ev) int {
	b, _ := json.Marshal(e)
	return s.raw(b, 0, nil).StatusCode
}

func (s *stack) accept(events ...ev) {
	s.t.Helper()
	for _, e := range events {
		if code := s.send(e); code != 202 {
			s.t.Fatalf("%v: got %d, want 202", e, code)
		}
	}
}

// ---- looking -----------------------------------------------------------------------

// query reads from a snapshot, so watching never disturbs what is watched.
func (s *stack) query(into any, q string, args ...any) error {
	ctx := context.Background()
	return pgx.BeginTxFunc(ctx, s.store.DB, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly},
		func(tx pgx.Tx) error { return tx.QueryRow(ctx, q, args...).Scan(into) })
}

func (s *stack) count(q string, args ...any) (n int64) {
	s.t.Helper()
	must(s.t, s.query(&n, q, args...))
	return n
}

func (s *stack) text(q string, args ...any) (v string) {
	s.query(&v, q, args...) // no row yet, or no database: the empty string
	return v
}

func (s *stack) want(what string, got, want any) {
	s.t.Helper()
	if got != want {
		s.t.Errorf("%s: got %v, want %v", what, got, want)
	}
}

func (s *stack) outside() (st fakes.State) {
	s.t.Helper()
	r, err := http.Get(s.fakes + "/state")
	must(s.t, err)
	defer r.Body.Close()
	must(s.t, json.NewDecoder(r.Body).Decode(&st))
	return st
}

func (s *stack) faults(f string) {
	r, err := http.Post(s.fakes+"/faults", "application/json", strings.NewReader(f))
	must(s.t, err)
	r.Body.Close()
}

// s3 talks to storage directly, past the switch in the stand-ins, so a test sees
// what is really stored.
func (s *stack) bucket() string { return strings.ReplaceAll(s.dbName, "_", "-") }

func (s *stack) s3(method, path string) (int, string) {
	s.t.Helper()
	req, _ := http.NewRequest(method, os.Getenv("TEST_S3_URL")+"/"+s.bucket()+path, nil)
	r, err := httpClient.Do(req)
	must(s.t, err)
	defer r.Body.Close()
	b, _ := io.ReadAll(r.Body)
	return r.StatusCode, string(b)
}

func (s *stack) cli(args ...string) (string, error) {
	c := exec.Command(binary, args...)
	c.Env = s.env
	out, err := c.CombinedOutput()
	return string(out), err
}

func (s *stack) booksHold() {
	s.t.Helper()
	bad, err := s.store.Verify(context.Background())
	must(s.t, err)
	for _, b := range bad {
		s.t.Errorf("books: %s", b)
	}
}
