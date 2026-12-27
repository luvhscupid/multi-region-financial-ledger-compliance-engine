// Command ledger is every part of the system in one binary:
//
//	ledger gateway | worker | fakes     the long-running services
//	ledger send | demo | bench          clients that sign and send webhooks
//	ledger dlq ... | verify             operator tools
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"ledger/internal/fakes"
	"ledger/internal/gateway"
	"ledger/internal/obs"
	"ledger/internal/queue"
	"ledger/internal/saga"
	"ledger/internal/store"
	"ledger/internal/worker"
)

func env(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}
func envInt(name string, def int) int {
	n, err := strconv.Atoi(env(name, strconv.Itoa(def)))
	check(err)
	return n
}
func envDur(name, def string) time.Duration {
	d, err := time.ParseDuration(env(name, def))
	check(err)
	return d
}
func check(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	level := slog.LevelInfo
	if env("LOG_LEVEL", "") == "debug" {
		level = slog.LevelDebug
	}
	if len(os.Args) < 2 {
		check(errors.New("usage: ledger gateway|worker|fakes|send|demo|bench|dlq|verify"))
	}
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: level})).With("service", os.Args[1]))

	ratio, err := strconv.ParseFloat(env("TRACE_RATIO", "1"), 64)
	check(err)
	if os.Args[1] == "demo" || os.Args[1] == "send" {
		ratio = 1 // someone is looking
	}
	defer obs.StartTracing(ctx, os.Args[1], ratio)()

	switch args := os.Args[2:]; os.Args[1] {
	case "gateway":
		runGateway(ctx)
	case "worker":
		runWorker(ctx)
	case "fakes":
		serve(ctx, env("ADDR", ":8090"), fakes.Handler(env("S3_URL", "http://localhost:4566")))
	case "send":
		runSend(ctx, args)
	case "demo":
		runDemo(ctx)
	case "bench":
		runBench(ctx, args)
	case "dlq":
		runDLQ(ctx, args)
	case "verify":
		bad, err := openStore(ctx).Verify(ctx)
		check(err)
		for _, b := range bad {
			fmt.Println("BROKEN:", b)
		}
		if len(bad) > 0 {
			os.Exit(1)
		}
		fmt.Println("the books hold: entries balance, balances match postings, audit chain intact")
	default:
		check(fmt.Errorf("unknown command %q", os.Args[1]))
	}
}

func openQueue(ctx context.Context) *queue.Queue {
	opt, err := redis.ParseURL(env("REDIS_URL", "redis://localhost:6379/0"))
	check(err)
	opt.PoolSize = 64
	q := &queue.Queue{R: redis.NewClient(opt), DoneTTL: envDur("DONE_TTL", "10m"), Partitions: envInt("PARTITIONS", 16), Limits: queue.Limits{
		Soft: int64(envInt("BACKLOG_SOFT", 2000)), Hard: int64(envInt("BACKLOG_HARD", 10000)),
		Rate: float64(envInt("ACCOUNT_RATE", 100)), Burst: float64(envInt("ACCOUNT_BURST", 200))}}
	check(q.R.Ping(ctx).Err())
	return q
}

func openStore(ctx context.Context) *store.Store {
	s, err := store.Open(ctx, env("DATABASE_URL", "postgres://ledger:ledger@localhost:5432/ledger"), envDur("HOLD_TTL", "15m"))
	check(err)
	return s
}

// secrets reads PROVIDER_SECRETS="acmepay=s1,otherpay=s2".
func secrets() map[string][]byte {
	out := map[string][]byte{}
	for _, pair := range strings.Split(env("PROVIDER_SECRETS", "acmepay=local-demo-secret"), ",") {
		if name, secret, ok := strings.Cut(pair, "="); ok && secret != "" {
			out[name] = []byte(secret)
		}
	}
	return out
}

func runGateway(ctx context.Context) {
	g := &gateway.Gateway{Queue: openQueue(ctx), Secrets: secrets()}
	go g.Watch(ctx)
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/webhooks", g.Webhook)
	mux.Handle("GET /metrics", obs.MetricsHandler())
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		if g.Queue.R.Ping(r.Context()).Err() != nil {
			http.Error(w, "redis is unreachable", 503)
		}
	})
	serve(ctx, env("ADDR", ":8080"), mux)
}

func runWorker(ctx context.Context) {
	q, s := openQueue(ctx), openStore(ctx)
	check(s.Migrate(ctx))
	check(q.Init(ctx))
	host, _ := os.Hostname()
	w := &worker.Worker{ID: fmt.Sprintf("%s-%d", host, os.Getpid()), Queue: q, Store: s,
		KillAfterCommit: os.Getenv("CHAOS_KILL_AFTER_COMMIT") == "1"}
	downstream := env("DOWNSTREAM_URL", "http://localhost:8090")
	saga.New(s, downstream, env("S3_ENDPOINT", downstream+"/s3"), env("S3_BUCKET", "receipts"), envDur("DOWNSTREAM_TIMEOUT", "3000ms"),
		envDur("BREAKER_COOLDOWN", "5s")).Run(ctx, envInt("SAGA_RUNNERS", 8))
	go w.Housekeeping(ctx)
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", obs.MetricsHandler())
	mux.HandleFunc("GET /healthz", func(http.ResponseWriter, *http.Request) {})
	go serve(ctx, env("ADDR", ":8081"), mux)
	slog.Info("worker started", "id", w.ID)
	w.Run(ctx)
}

func serve(ctx context.Context, addr string, h http.Handler) {
	srv := &http.Server{Addr: addr, Handler: h, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		srv.Shutdown(sctx)
	}()
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		check(err)
	}
}

// ---- operator tool -------------------------------------------------------------

const dlqUsage = `usage:
  ledger dlq list [-all]
  ledger dlq show ID
  ledger dlq replay  -operator NAME [-payload fixed.json] ID
  ledger dlq discard -operator NAME -rationale "why" (-reason CODE | ID ID ...)`

func runDLQ(ctx context.Context, args []string) {
	if len(args) == 0 {
		check(errors.New(dlqUsage))
	}
	s := openStore(ctx)
	fs := flag.NewFlagSet("dlq "+args[0], flag.ExitOnError)
	all := fs.Bool("all", false, "include closed items")
	operator := fs.String("operator", "", "who is doing this")
	rationale := fs.String("rationale", "", "why (required to discard)")
	reason := fs.String("reason", "", "discard every open item with this reason")
	fixed := fs.String("payload", "", "file with a corrected payload")
	fs.Parse(args[1:])
	var ids []int64
	for _, a := range fs.Args() {
		id, err := strconv.ParseInt(a, 10, 64)
		check(err)
		ids = append(ids, id)
	}

	switch args[0] {
	case "list":
		items, err := s.DLQ(ctx, `status = 'OPEN' OR $1`, *all)
		check(err)
		fmt.Printf("%-5s %-20s %-22s %-10s %-5s %s\n", "ID", "QUEUE", "REASON", "STATUS", "SEEN", "DETAIL")
		for _, i := range items {
			fmt.Printf("%-5d %-20s %-22s %-10s %-5d %.80s\n", i.ID, i.Queue, i.Reason, i.Status, i.Seen, i.Detail)
		}
	case "show":
		items, err := s.DLQ(ctx, `id = ANY($1)`, ids)
		check(err)
		for _, i := range items {
			fmt.Printf("item      %d (%s, %s)\nreason    %s\ndetail    %s\nfirst     %s, seen %d times\ntrace     %s\n",
				i.ID, i.Queue, i.Status, i.Reason, i.Detail, i.CreatedAt.Format(time.RFC3339), i.Seen, obs.TraceID(i.Traceparent))
			if i.Operator != "" {
				fmt.Printf("closed by %s: %s\n", i.Operator, i.Note)
			}
			if i.Stack != "" {
				fmt.Printf("stack\n%s\n", i.Stack)
			}
			// %q, because a poison payload may hold terminal control codes.
			fmt.Printf("payload   %.2000q\n", i.Payload)
		}
	case "replay":
		if *operator == "" || len(ids) != 1 {
			check(errors.New(dlqUsage))
		}
		var body []byte
		if *fixed != "" {
			var err error
			body, err = os.ReadFile(*fixed)
			check(err)
		}
		check(replay(ctx, s, openQueue(ctx), ids[0], *operator, body))
		fmt.Printf("item %d replayed\n", ids[0])
	case "discard":
		if *reason != "" {
			items, err := s.DLQ(ctx, `status = 'OPEN' AND reason = $1`, *reason)
			check(err)
			for _, i := range items {
				ids = append(ids, i.ID)
			}
		}
		n, err := s.Discard(ctx, ids, *operator, *rationale)
		check(err)
		fmt.Printf("%d items discarded\n", n)
	default:
		check(errors.New(dlqUsage))
	}
}
