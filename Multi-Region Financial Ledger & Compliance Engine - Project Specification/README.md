# Multi-Region Financial Ledger & Compliance Engine: approach and example

This folder answers the specification of the same name with two things:

- **[SOLUTION.md](SOLUTION.md)**: how to approach the system, the decisions, and where the spec conflicts with itself.
- **A running example** in Go that covers the core of all four milestones, with a test suite that breaks it on purpose.

It is a reference example, not a production system. [What is and is not built](#what-is-built-and-what-is-not) is listed below. It was built with AI help.

## Run it

You need Docker with the compose plugin, nothing else. All 15 containers together use about 550 MB of memory after a short run. The first start downloads and builds a few gigabytes, and later starts take about 7 to 15 seconds. No account or key is needed.

```sh
./run.sh demo     # start everything, then walk through six short scenes
./run.sh test     # unit tests + the chaos suite (about four minutes after the first build)
./run.sh bench -rate 500 -for 15s
./run.sh down     # stop, and delete the demo data
```

| Open | What you see |
|---|---|
| `localhost:3000` | Grafana: eight graphs of latency, backlog, refused messages and more. No sign-in |
| `localhost:16686` | Jaeger: one payment as a tree of steps, from the webhook to the e-mail. The demo prints a direct link |
| `localhost:4566/receipts/...` | The stored receipt as a PDF. The demo prints the link |
| `localhost:9090` | Prometheus: the raw numbers and the alert rules |

The gateway itself listens on `localhost:8080`.

Send your own event, then use the operator tool:

```sh
echo '{"event_id":"e1","account_id":"a1","payment_id":"p1","type":"PAYMENT_CREATED",
"amount":"119.00","currency":"EUR","billing_country":"DE","customer_ip":"198.51.100.7"}' | ./run.sh send

./run.sh dlq list
./run.sh dlq show 1
./run.sh dlq replay  -operator ana -payload /dev/stdin 1 < fixed.json
./run.sh dlq discard -operator ana -rationale "provider confirmed a test event" -reason INVALID_AMOUNT
./run.sh verify       # re-check the books against the raw rows and the original messages
```

## Where to start reading

Each step only needs the ones before it.

1. `internal/store/schema.sql`: the rules that protect the money. Start here, because everything else exists to feed this file.
2. `internal/store/apply.go`: one event, one transaction. `decide` is the whole state machine.
3. `internal/event/event.go`: turning hostile bytes into a strict event.
4. `internal/gateway/gateway.go`: the front door, and why it is fast.
5. `internal/queue/queue.go`: the buffer. `publishScript` is the most important piece outside the schema, and `durable` is why a 202 can be believed.
6. `internal/worker/worker.go`: order per account, and what happens when a worker dies.
7. `internal/saga/saga.go`: the work after the payment, and undoing it.
8. `internal/obs/trace.go`: how one payment is followed through all of the above.
9. `e2e/`: every promise above, tested by breaking something. `cluster_test.go` kills Redis nodes.

A good exercise: delete one safety rule, guess which test fails, then run `./run.sh test`. SOLUTION.md ends with [the mistakes the first version made](SOLUTION.md#9-what-the-first-version-got-wrong).

If you run `go test ./...` yourself without a database, the end-to-end tests print `SKIPPED` and Go still reports `ok`. That is not a pass. `./run.sh test` always runs them.

## What was measured

Everything ran on one virtual machine with 4 vCPUs (Intel Xeon, 2.30 GHz), 15 GB RAM and Linux 6.18. The load generator, PostgreSQL, six Redis nodes, the gateway, two workers, LocalStack and the monitoring shared it, so there was no real network in between. Read these as "the design has room", not as production numbers.

| Spec requirement | Result here |
|---|---|
| 202 in under 50 ms at p99 | **7 to 11 ms** at 500 requests/s and **16 to 21 ms** at 1,500 requests/s (12 s runs). Every write is flushed to disk and confirmed by a second Redis node before the answer. A separate review run got 12 to 15 ms and 27 ms. With one Redis node and no confirmation it was 3.9 and 6.0 ms |
| 5,000 duplicates, 50 threads, within 2 s | Sent in about **0.25 s**: one 202, and 4,999 answers of 409 or a cached 200. One posting |
| SIGKILL after COMMIT, before ACK | One posting, one notification. A surviving worker finished in **5.1 s**, and up to 5 s of that is the dead worker's lease running out |
| CRM hangs, cut off at 3,000 ms | First call cut off at about 3.2 s, counted from before the first payment was sent. Meanwhile 40 payments were posted in about 0.4 s, and the breaker opened after 8 to 10 CRM calls |
| 500-level JSON, `"NaN"`, `null`, negative amounts | 422 at the door, in the DLQ, worker still running |

Also tested, though the spec does not ask for it: about 4,400 shuffled deliveries of 2,200 events while a random worker was killed with `kill -9` every second (6 kills). Every balance was exact.

**A Redis node dies in the middle of a burst:** about 5,400 events got a 202 and **none was lost**. For about 7 s, that node's accounts got 503, "please send it again": first until the copy took over (3.5 s), then until a second copy existed again. Losing only a copy has the same price: its accounts get 503 until it is back.

**Redis memory:** in a 14-minute run at 500 events/s it stopped growing after about 11 minutes, at 118 MB over the three main nodes. The fullest node held 51 MB of its 200 MB. SOLUTION.md explains what it has to remember.

**The limit that was found:** two workers applied about **350 to 700 events/s** while the receipts and e-mails of earlier payments were being handled too, and about 950 events/s with that work switched off. All of it shares four CPUs, so the follow-up work and the postings compete.

**Receipts fall behind first.** In the 14-minute run at 250 payments/s, the postings kept up all the time. Receipts and e-mails did not: they managed about 140 payments/s, and 96,000 were still waiting at the end. None is lost, because each is a row in PostgreSQL, but they come late. No graph shows this queue yet. With the simpler stand-in instead of LocalStack, 250/s was no problem for 90 seconds.

**Overload:** at 1,500/s the gateway still answered quickly while the backlog grew. That is the buffer doing its job, but only for a burst.

**Tracing does not slow or stop anything:** with the trace collector dead, 200 payments still finished in about 2 s, and the slowest answer took 7 ms.

From a clean copy, the full suite (53 tests) passed 4 times out of 4. The end-to-end tests also passed once with Go's race detector on.

## What is built, and what is not

| Spec item | State |
|---|---|
| **1** HMAC, 300 s window, UTF-8 and content-type checks | Built and tested |
| **1** Durable, partitioned buffer | Built on Redis Streams, on a **cluster of six nodes** (three, each with a copy). A 202 is sent only after the copy has the message too. Tested by killing a node in a burst. A killed node is **not started again by itself** in this setup |
| **1** Rate limit, shedding, dynamic `Retry-After` | Built and tested, including refusing new payments when Redis is above 80% of its memory limit |
| **2** Idempotency, hold buffer (15 min), causal replay, manual queue | Built and tested. Tests shorten the 15 minutes to 1.5 seconds |
| **3** Double entry under SERIALIZABLE | Built and tested, enforced by the database |
| **3** Tax by billing country and IP | Logic built and tested. **Rates and IP ranges are sample data** |
| **3** Refunds | Built and tested for the full amount. **A payment refunded within seconds still gets its receipt and confirmation**, because it was paid, and the refund itself notifies nobody. The spec doesn't say what should happen |
| **3** Saga with compensation | Built and tested, with one CRM standing per customer. CRM, notifications and on-call are **stand-ins** |
| **4** Four chaos scenarios | Built and passing |
| **5** One-command compose file | Built and run, with a Redis Cluster and with LocalStack for the receipts. **All on one machine**, so it shows how a lost node is handled, not a lost machine. LocalStack is fixed at 4.14.0, the last version found that starts without an account. It gets no more updates and forgets its files on a restart |
| **5** DLQ tool | Command line built and tested. No web dashboard |
| **5** Metrics and alerts | Built. Prometheus loads the rules and scrapes all targets. A Grafana dashboard shows them, and a test fails if one of its graphs has no data. **Nothing delivers an alert** to a person yet. The smaller known limits are in [SOLUTION.md](SOLUTION.md#8-from-this-example-to-production) |
| **5** Tracing | Built with OpenTelemetry and Jaeger: one payment is one trace, tested. Traces hold no customer data. **1 in 10 is recorded**, except those from `demo` and `send`. Traces are kept in memory only |
| Multi-region | **Design only**, see SOLUTION.md |
