# Multi-Region Financial Ledger & Compliance Engine: approach and example

This folder answers the specification of the same name with two things:

- **[SOLUTION.md](SOLUTION.md)**: how to approach the system, the decisions, and where the spec conflicts with itself.
- **A running example** in Go that covers the core of all four milestones, with a test suite that breaks it on purpose.

It is a reference example, not a production system. [What is and is not built](#what-is-built-and-what-is-not) is listed below. It was built with AI help.

## Run it

You need Docker with the compose plugin. Nothing else.

```sh
./run.sh demo     # start everything, then walk through six short scenes
./run.sh test     # unit tests + the chaos suite (about three minutes after the first build)
./run.sh bench -rate 500 -for 15s
./run.sh down     # stop, and delete the demo data
```

The gateway listens on `localhost:8080` and Prometheus on `localhost:9090`.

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
5. `internal/queue/queue.go`: the buffer. `publishScript` is the most important piece outside the schema.
6. `internal/worker/worker.go`: order per account, and what happens when a worker dies.
7. `internal/saga/saga.go`: the work after the payment, and undoing it.
8. `e2e/e2e_test.go`: every promise above, tested by breaking something.

A good exercise: delete one safety rule, guess which test fails, then run `./run.sh test`. SOLUTION.md ends with [the mistakes the first version made](SOLUTION.md#9-what-the-first-version-got-wrong).

If you run `go test ./...` yourself without a database, the end-to-end tests print `SKIPPED` and Go still reports `ok`. That is not a pass. `./run.sh test` always runs them.

## What was measured

Everything ran on one virtual machine with 4 vCPUs (Intel Xeon, 2.30 GHz), 15 GB RAM and Linux 6.18. The load generator, PostgreSQL, Redis, the gateway and two workers shared it, so there was no real network in between. Read these as "the design has room", not as production numbers.

| Spec requirement | Result here |
|---|---|
| 202 in under 50 ms at p99 | **3.9 ms** at 500 requests/s and **6.0 ms** at 1,500 requests/s, with Redis flushing every write to disk (12 s runs). Two separate review runs got 4.2 to 5.2 ms and 9.5 to 9.8 ms |
| 5,000 duplicates, 50 threads, within 2 s | Sent in about **0.25 s**: one 202, and 4,999 answers of 409 or a cached 200. One posting |
| SIGKILL after COMMIT, before ACK | One posting, one notification. A surviving worker finished in **5.1 s**, and up to 5 s of that is the dead worker's lease running out |
| CRM hangs, cut off at 3,000 ms | First call cut off at about 3.2 s, counted from before the first payment was sent. Meanwhile 40 payments were posted in about 0.4 s, and the breaker opened after 8 to 10 CRM calls |
| 500-level JSON, `"NaN"`, `null`, negative amounts | 422 at the door, in the DLQ, worker still running |

Also tested, though the spec does not ask for it: about 4,400 shuffled deliveries of 2,200 events while a random worker was killed with `kill -9` every second (6 kills). Every balance was exact.

**Redis memory:** in a 14-minute run at 500 events/s it stopped growing at 121 MB of its 512 MB. SOLUTION.md explains what it has to remember.

**The limit that was found:** two workers applied between **650 and 930 events/s** on this machine, depending on the run. At 1,500/s the gateway still answered quickly while the backlog grew. That is the buffer doing its job, but only for a burst.

From a clean copy, the full suite (44 tests) passed 4 times out of 4. The end-to-end tests also passed once with Go's race detector on, and the parser was fuzzed for 20 seconds.

## What is built, and what is not

| Spec item | State |
|---|---|
| **1** HMAC, 300 s window, UTF-8 and content-type checks | Built and tested |
| **1** Durable, partitioned buffer | Built on Redis Streams, which the spec allows |
| **1** Rate limit, shedding, dynamic `Retry-After` | Built and tested, including refusing new payments when Redis is above 80% of its memory limit |
| **2** Idempotency, hold buffer (15 min), causal replay, manual queue | Built and tested. Tests shorten the 15 minutes to 1.5 seconds |
| **3** Double entry under SERIALIZABLE | Built and tested, enforced by the database |
| **3** Tax by billing country and IP | Logic built and tested. **Rates and IP ranges are sample data** |
| **3** Refunds | Built and tested for the full amount. **A payment refunded within seconds still gets its receipt and confirmation**, because it was paid, and the refund itself notifies nobody. The spec doesn't say what should happen |
| **3** Saga with compensation | Built and tested, with one CRM standing per customer. CRM, storage, notifications and on-call are **stand-ins** |
| **4** Four chaos scenarios | Built and passing |
| **5** One-command compose file | Built and run. **One Redis node, not a cluster. A stand-in for object storage, not LocalStack** |
| **5** DLQ tool | Command line built and tested. No web dashboard |
| **5** Metrics and alerts | Built. Prometheus loads the rules and scrapes all targets. **Nothing delivers an alert** to a person yet, and there is **no Grafana dashboard** |
| **5** Tracing | `traceparent` passes through every hop, tested. **No OpenTelemetry SDK or exporter yet**, so no trace view |
| Multi-region | **Design only**, see SOLUTION.md |
