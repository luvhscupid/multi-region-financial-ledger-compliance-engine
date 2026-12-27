# How to approach the ledger engine

## 1. What the system really has to do

Think of a cash register. The same receipt may be handed over 5,000 times. Receipts may arrive in the wrong order. The power may fail halfway through a sale. At closing time the drawer must still match the book, to the cent.

So the system has one hard job, *never count a payment twice and never lose one*, and several softer ones: answer quickly, tell the CRM, send a receipt.

Most mistakes come from solving a soft job in a way that weakens the hard one.

## 2. The order to work in

1. **Write down what must never be false.** Every entry sums to zero. One event posts at most once. A 202 is never lost.
2. **Put those rules where they cannot be skipped.** Here that is PostgreSQL constraints. Application code has bugs, runs in several copies and gets killed.
3. **Build the thinnest complete path.** Signed webhook → buffer → one posting. Test it.
4. **Ask "what if it dies here?" between every two lines.** Each answer becomes a design decision (section 5).
5. **Add speed and convenience last.** They must be removable without breaking step 1.

The test for step 5 is simple: wipe Redis while the system runs. The books must stay right. `TestRedisWiped` does exactly that.

## 3. The shape

```mermaid
flowchart TD
    P[Payment provider] -->|signed webhook| G[Gateway]
    G -->|"claim ID + publish, one atomic step"| R[("Redis: partitioned streams<br/>+ idempotency keys")]
    G -.->|signed but unusable| R
    R -->|in order, per account| W[Worker]
    W -->|one SERIALIZABLE transaction| DB[("PostgreSQL<br/>source of truth")]
    DB -->|saga rows| S[Saga runners]
    S --> C[CRM] --> F[Receipt PDF] --> N[Notification]
    DB --- D[DLQ + manual queue]
    O[Operator] -->|inspect, replay, discard| D
```

Each part has one job, and each boundary has one promise:

| Part | Its promise | If it were missing |
|---|---|---|
| Gateway | "202 means it is on disk" | Callers wait for the database |
| Buffer | "In order per account, until acknowledged" | A burst takes the database down |
| Worker + PostgreSQL | "Applied once, completely, or not at all" | Double charges |
| Saga | "The follow-up work finishes or is undone" | An active customer with no receipt |
| DLQ | "Nothing disappears in silence" | Lost payments that nobody knows about |

## 4. The decisions that matter

### PostgreSQL decides, Redis only answers faster

The spec suggests a Redis lock (Redlock) for idempotency. A lock says *who may work now*. It cannot say *whether the work was done*. If a worker commits and dies, its lock expires and the next worker sees nothing.

So the real check is the primary key `(account_id, event_id)` on `events`, written **in the same transaction as the money**. Either both exist or neither does. Redis keeps a copy of the answer, so the gateway can turn duplicates away without a database call.

### Claiming the ID and publishing the message is one step

As two calls, there is a gap: the key says "in flight", the process dies, and the message was never sent. Every retry then gets 409 for a payment that does not exist.

One Lua script does both. This works only because both keys share a `{pN}` hash tag and so live on the same Redis node. It is the main reason for choosing Redis Streams here.

**When to choose Kafka instead:** when you need days of replay, many consumer teams, or more data than fits in memory. The claim and the publish are then in two systems. Publish first, treat the Redis key as a hint, and let PostgreSQL remove the duplicates. The database side stays as it is.

### What Redis has to remember, and for how long

Because PostgreSQL remembers every event for good, Redis only needs enough to answer quickly:

| In Redis | Kept until | If it is lost or expires |
|---|---|---|
| Waiting messages | The worker acknowledges them | **Real loss.** This is the only part that must survive |
| "In flight" mark | The event is finished | A duplicate gets 202 instead of 409, and the worker drops it |
| Cached answer of a finished event | **10 minutes** (`DONE_TTL`) | A duplicate gets 202 instead of 200, and the worker drops it |

The 10 minutes is a memory setting, not a safety setting. Providers may retry for hours or days. A repeat after the 10 minutes costs one database lookup and nothing else.

It also sets the limit. In a 14-minute run at 500 events/s, Redis stopped growing at **121 MB** and then shrank as old answers expired. New payments are refused above 80% of its 512 MB, so the same arithmetic gives room for roughly **1,600 events/s without end**, well above what the workers here can do. That second number is calculated, not measured. The first version kept answers for 24 hours. At full speed it would have refused new payments after about 21 minutes.

### Order comes from meaning, not from a sequence number

The spec asks for a "sequence check" but defines no sequence number. A number per account would also be harmful: one lost event would block every later payment of that customer.

The example uses the payment's own states. A settlement needs a created payment, and a refund needs a settled one:

```mermaid
stateDiagram-v2
    direction LR
    [*] --> CREATED: PAYMENT_CREATED
    CREATED --> SETTLED: PAYMENT_SETTLED (posts)
    SETTLED --> REFUNDED: PAYMENT_REFUNDED (posts the reverse)
```

Too early: hold it. Too late: refuse it into the DLQ. When the missing event arrives, the held ones are applied **in the same transaction**, so a crash cannot leave the replay half done.

The hold buffer is a set of rows, not Redis keys with a TTL. An expired key simply vanishes, and the spec wants expired events to go to an operator.

### The database refuses bad books

The spec's sample SQL would accept an entry of −100 and +99. In the example:

- A deferred trigger checks at COMMIT that every entry has at least two legs and sums to zero.
- A CHECK makes the sign agree with DEBIT or CREDIT, because the sample stores that fact twice.
- Entries and postings cannot be updated or deleted, and an old entry cannot get new legs, not even balanced ones. Mistakes are fixed by a reversing entry.
- Amounts are whole cents in a `bigint`. They never pass through a floating-point number.

### No shared balance row

A stored balance for `revenue_clearing` would be changed by every payment, so all payments would queue up behind one row. Only customer accounts have a stored balance. A shared account's balance is a SUM over its postings when someone needs it.

### SERIALIZABLE needs a retry loop, and care

SERIALIZABLE does not make transactions wait. It lets them run and cancels one if the result could not have come from running them one after another. Without a retry loop, those cancellations become errors.

It also watches index *pages*, not only rows. The first version had counting-up entry IDs, so all new entries shared the last index page and unrelated payments looked like conflicts: about **1.1 retries per event** under load. Three changes fixed it: random entry IDs, an index-only lookup in the trigger, and READ COMMITTED for the saga's bookkeeping. On an almost empty database it was then about 0.4, and once the tables had grown, about **0.07**.

### Saga steps are rows, and compensation never touches the money

The worker writes a saga row in the payment's transaction. If the entry exists, so does its follow-up work, whoever dies.

When the receipt fails for good, the saga sets the CRM to `PENDING_RECONCILIATION`, alerts on-call and files a DLQ item. The rollback and the alert do not wait for each other, so one service being down cannot stop the other. The ledger entry **stays**. The customer did pay, and a failed PDF does not change that.

The CRM has one standing per *customer*, but sagas run per *payment*. So no saga writes what its own payment thinks. It asks PostgreSQL about all payments of that customer: one open problem means `PENDING_RECONCILIATION`. After writing, it asks again and corrects the CRM if the answer has changed meanwhile, because another saga may have written in between.

**When an operator discards a failed payment**, the discard means "a person has dealt with this". So the same transaction clears that payment's flag and orders one more CRM update from the saga runner. The other option was to refuse the discard. That would be simpler, but it leaves no way out for a payment that can never be replayed, and the reason the operator has to write would mean nothing. What follows from the choice:

- Another failed payment of the same customer keeps the customer flagged.
- If the CRM is down or the process is killed, the order is a row in PostgreSQL. It is retried until it works.
- If someone replays the same item at that moment, one of the two wins and the other is refused.

Three details that are easy to miss:

- If the *CRM* step times out, we still compensate. A timeout does not say whether the CRM applied the change.
- An idempotency key means "ignore this if you have seen it". That is right for an e-mail. It is wrong for setting a status, because `ACTIVE` has to work a second time after a rollback and a replay. So e-mails and alerts carry a key, and status updates do not.
- If compensation fails, it retries without limit. Giving up would leave a customer marked ACTIVE with nothing left to correct it.

## 5. "What if it dies here?"

| The process dies... | What is true | What happens next |
|---|---|---|
| Gateway, before publishing | Nothing stored, no 202 sent | The provider retries |
| Gateway, after publishing, before answering | Message stored | The provider retries and gets 409, or 200 |
| Worker, before COMMIT | PostgreSQL rolls back, message not acknowledged | The next owner applies it |
| **Worker, after COMMIT, before ACK** | Posting exists, message not acknowledged | The next owner finds the row, skips the posting and acknowledges. The saga row is already there |
| Saga runner, after the call, before saving | The step may run twice | The same `Idempotency-Key` is sent again |
| Redis loses its data | The books are right, **but messages still in the buffer are gone** | `appendfsync always` makes this need a lost disk. A replica is the production answer |
| PostgreSQL is down | Messages wait, the gateway still answers | Work resumes. An outage never sends messages to the DLQ |

**The honest limit:** exactly-once *posting* is guaranteed, because it happens inside one database. Exactly-once *e-mail* is not. If the e-mail provider ignores the idempotency key and we crash at the wrong moment, a customer gets two. The CRM has a smaller gap: a request that we gave up on after 3 seconds could still arrive later and overwrite a newer one. Closing it needs a CRM that accepts version numbers.

## 6. Where the spec conflicts or leaves a gap

| The spec says | The problem | The choice made |
|---|---|---|
| Test skews of +4 and −6 minutes; reject beyond 300 s | +4 minutes is 240 s, inside the window | Read as testing both sides: +4 passes, −6 gets 401 |
| Check a timestamp header | If the timestamp is not signed, an attacker replays an old body with a new time | The signature covers `timestamp.body` |
| Verify before any parsing; partition by `account_id` | The account is inside the payload | Verify the raw bytes first, then parse |
| Always 202; also 409 or a cached result for duplicates | Which layer answers? | New: 202. Working on it: 409. Finished: 200 with the stored result |
| Redis lock for idempotency; recover using the PostgreSQL record | A lock cannot prove past work | PostgreSQL is the truth, Redis the shortcut |
| Completed events return the cached result | For how long? | 10 minutes from Redis. After that a duplicate is accepted, recognised by PostgreSQL and dropped |
| The saga sets the *account* to ACTIVE or back | One account has many payments | The standing is worked out from all of them |
| "Payload matches" for a completed event | What if it does not match? | 422 and a DLQ item. The first version stays |
| Malformed input gets 400; also goes to the DLQ | Two answers for one thing? | Broken encoding: 400, not kept. Valid signature but unusable content: 422 and kept. Unsigned: 401, never kept, so strangers cannot fill the DLQ |
| Release the lock on a transient failure | A later event could overtake this one | Retry in place. The backlog grows and backpressure answers |
| Rate limit per account; 5,000 duplicates must get 409 or a cached result | The limiter would answer them with 429 | Duplicates are checked before the limits, also when memory is short |
| Drop "low-priority traffic" | Not defined | New payments go first. Settlements finish work that has begun |
| Compare billing address with the *request* IP | A webhook comes from the provider's server, not the customer | The payload carries `customer_ip` |
| "Higher non-resident tax rate" | Added on top, or inside the amount? | Inside: the money is already collected. Highest of the two countries' rates |
| Saga compensation covers PDF failure only | What if only the notification fails? | No rollback. The payment and receipt are right, so an operator gets a DLQ item |
| `ledger_lock_contention_total{account_id}` | One time series per customer overloads Prometheus | Labelled by partition |
| `quantile="0.99"` label | p99 values from several gateways cannot be combined | A histogram; the p99 is calculated from it |
| "Multi-region" in the title | No requirement mentions replication or failover | Section 8 |

The tax logic follows the spec's wording. Whether that wording is right under the law is a question for a tax adviser.

## 7. Milestones and how to know each is done

| Milestone | Done when |
|---|---|
| **1. Ingestion and ledger** | p99 is under 50 ms. A bad signature gets 401. `TestDatabaseRefuses` passes |
| **2. Idempotency and order** | All six arrival orders of three events give the same books. A wiped Redis causes no second posting |
| **3. Automations and saga** | A hung CRM does not slow postings. A failed receipt leaves no e-mail sent, and a replay finishes the job |
| **4. Chaos and tooling** | The four scenarios pass, and so does the run with random kills. An operator can fix and replay an item without SQL |

## 8. From this example to production

- **Regions.** Give every account one home region that does all its writes, and copy to other regions for reading and disaster recovery. Two regions writing to one account would need agreement between them on every payment. A gateway in the wrong region forwards the event. Data-residency law may choose the home region for you.
- **Redis.** A cluster with replicas, using `WAIT` before the 202, or Kafka with `acks=all`. The key layout is already cluster-ready but has not been run on a cluster.
- **Throughput.** 650 to 900 events/s was the limit on one small machine. First add worker CPU and partitions, then batch several events of a partition into one transaction, then split accounts across databases.
- **Secrets.** Keep them in a secret manager, with two valid keys per provider so they can be rotated.
- **Audit log.** The hash chain shows edits, but someone with full database rights could rebuild all of it, or cut off its end. Copy the newest hash to write-once storage regularly.
- **Operators.** The DLQ tool trusts the name it is given. Put it behind real sign-in.
- **Alerts.** Prometheus works out when to alert, but nothing delivers it yet. Add Alertmanager and a pager or chat service.
- **Still to add:** the OpenTelemetry exporter, real tax and location data, real object storage, dashboards, partial refunds, and cleaning up old rows.

## 9. What the first version got wrong

A review of the first version found faults that its own tests had missed. A second review then found one that a fix had brought in. The balances were right in every run. The mistakes were in the work around them, and each one teaches something. Every row now has a test that failed before the fix.

| What went wrong | Why | The lesson |
|---|---|---|
| Replaying a refused item could remove it from the operator's list | It was sent again first and closed second. The worker could refuse it in between | Check that nothing changed before you close something |
| Redis would fill up and refuse new payments | Every answer was kept for 24 hours | Ask how much memory a day of success needs, not only a day of failure |
| A good payment hid a bad one in the CRM | Each payment wrote a status that belongs to the customer | Work out shared state from all its sources |
| After a replay, a strict CRM kept the old status | The same idempotency key was sent again. The stand-in CRM was more forgiving than a real one | Stand-ins must be as strict as the real thing |
| Discarding a failed payment left the customer flagged for good | The fix for the customer's status counts open problems, but discarding one did not close it | When you add a flag, list every way it can be cleared |
| With the alert service down, the CRM was not rolled back | The rollback came after the alert | Duties that do not depend on each other must not wait for each other |
| `verify` missed deleted and changed rows | It only checked the rows that were there | Look for what is missing too, and compare with the original message. It still cannot notice if every trace of a payment is deleted from all tables. Only a copy kept elsewhere shows that |

The tests had gaps as well. They signed messages with the function they were checking, so a wrong signature method would have passed. To close such gaps, sixteen bugs were planted on purpose, one at a time, and the suite now catches each of them.
