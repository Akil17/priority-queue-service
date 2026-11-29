# Priority Queue Service

An in-memory, thread-safe priority queue service in Python. It has three priorities with FIFO inside each, visibility timeouts, retries, a dead-letter store, optional TTL, and Prometheus metrics. There are two ways to use it: as a library (`pqs.QueueService`), or through a small HTTP/JSON server built on the standard library.

There are no runtime dependencies. The tests need `pytest`. Requires Python 3.11 or later; the suite was run on 3.11 and 3.14.

## Run it

```bash
python3 -m pip install pytest      # only needed for the tests
python3 -m pytest                  # 428 tests, about 7 s
python3 -m stubs.demo              # producers + randomly crashing consumers, then checks nothing was lost
python3 -m bench.measure           # memory per message and throughput, about 10 s

python3 -m pqs --port 8080         # HTTP service
python3 -m stubs.producer --count 500 --visibility-timeout 1     # in another terminal
python3 -m stubs.consumer --crash 0.1                            # drops 10% of deliveries, which come back after 1 s
curl -s localhost:8080/metrics
```

## API

| Operation | Library (`QueueService`) | HTTP |
|---|---|---|
| Create queue | `create_queue(name, visibility_timeout=30, max_redeliveries=5, max_payload_bytes=262144, max_dead_letters=10000)` | `POST /queues` |
| Change settings | `configure_queue(name, **settings)` | `PATCH /queues/{q}` |
| Enqueue | `enqueue(name, payload, priority="MEDIUM", ttl_seconds=None)` → message id | `POST /queues/{q}/messages` → 201 |
| Dequeue | `dequeue(name, wait_seconds=0)` → `Delivery` or `None` | `POST /queues/{q}/dequeue` → 200, or 204 if empty |
| Acknowledge | `ack(name, message_id, receipt=None)` | `POST /queues/{q}/messages/{id}/ack` |
| Negative ack | `nack(name, message_id, receipt=None)` → `"requeued"`, `"dead_lettered"` or `"expired"` | `POST /queues/{q}/messages/{id}/nack` |
| Dead letters | `dead_letters(name, limit=100)` | `GET /queues/{q}/dead-letters?limit=N` |
| Metrics | `metrics(name)` (JSON snapshot), `prometheus()` | `GET /queues/{q}/metrics`, `GET /metrics` |

A `Delivery` carries `message_id`, `payload`, `priority`, `receipt` (identifies this particular delivery) and `attempt` (1 on first delivery). `wait_seconds` (up to 20) turns dequeue into a long poll. Errors map to HTTP as follows: bad input is 400, a payload that is too large is 413, an unknown queue or message is 404, and a duplicate queue or an expired lease is 409. Request bodies need a `Content-Length`; chunked bodies get 411.

## Assumptions

I sent the open questions to the team. Until I hear back, these are the rules, each with the one place in the code that changes if the answer differs.

1. **Strict priority.** HIGH is always served before MEDIUM, and MEDIUM before LOW. LOW can starve if HIGH traffic never stops. To change: `Queue._pop_ready` (weighted round-robin or aging would go there).
2. **A redelivered message keeps its original place** in its priority line. It is still ordered by first arrival, so it is next in line ahead of newer messages. To change: `Queue._fail` (give it a new sequence number to send it to the back).
3. **Acknowledge is by message ID, as the brief says, with an optional receipt.** The rule: an ack succeeds only while the message is in flight, and if a receipt is passed it must belong to the current delivery.
   - An ack after the lease ran out gets 409 `LeaseExpired`. The message is redelivered, which is the at-least-once behaviour.
   - Without a receipt the service cannot tell the original consumer from the one now holding the message, so an id-only late ack is accepted while anyone holds it. Passing the receipt closes that gap.
   - To change: `Queue._held`.
4. **The retry limit counts redeliveries.** With `max_redeliveries = N`, a message is delivered at most N + 1 times. The failure after the last allowed redelivery moves it to the dead-letter store. A failure is a lease running out or a nack. To change: `Queue._fail`.
5. **A message whose TTL passes is deleted and counted** (`pq_expired_total`), not dead-lettered. The dead-letter store is for messages that failed processing and need someone to look at them; an expired message is one the producer said is useless after that time. If its TTL passes while it is in flight, the consumer can still ack it. If that delivery then fails, the message expires instead of being retried. A lease that runs out counts as failing at its deadline, not when the service next looks, so the outcome (retry, dead-letter or expire) never depends on when the next call happens. To change: `Queue._fail` and `Queue._housekeep`.
6. TTL is relative (`ttl_seconds`) and measured on a monotonic clock, so wall-clock changes don't affect it.

## Design

### Data model (one per queue, `pqs/queue.py`)

```
_messages   dict  id -> record           every READY and IN_FLIGHT message
_ready      3 heaps of (seq, id)         one per priority; seq = arrival number, so FIFO
_leases     heap of (deadline, seq, delivery no., id)   when each in-flight message times out
_expiry     heap of (expires_at, seq, id)                messages with a TTL
_dead       ordered dict, bounded        dead letters, oldest first
counters    ready per priority, in flight, enqueued/acked per priority, redelivered by reason,
            dead-lettered, dropped dead letters, expired, 60 s rate windows
```

```
enqueue -> READY --dequeue--> IN_FLIGHT --ack--> deleted
             ^                    | lease ran out, or nack
             +---- requeued ------+---- redeliveries used up --> DEAD (dead-letter store)
                                  +---- TTL passed ------------> deleted, counted as expired
```

**Why heaps and not FIFO lists.** Take A, B and C, all HIGH. Two consumers take A and then B and never ack. A's lease runs out first, so a FIFO list would put A back at the front, and then B in front of A, which serves B before A. A heap keyed by arrival number puts both back where they were. With 3 fixed priorities the cost is a few comparisons per operation (log2 of 1 million is 20).

**Lazy deletion.** A message that expires while waiting stays in its heap as a dead entry. Acked messages likewise leave entries in the lease and expiry heaps. Each entry is checked against `_messages` when it reaches the top. Once dead entries outnumber live ones (and number over 1,024), the heap is rebuilt, so memory stays bounded at an amortized O(1) cost. `tests/test_memory.py` checks this.

### Concurrency

- **One lock per queue.** A dequeue changes the ready heaps, the lease heap and several counters together, and one lock keeps them consistent with little code to reason about. Different queues never share a lock. The service's own lock covers only creating and finding queues.
- **Why not finer locks.** CPython's global interpreter lock caps a single queue anyway. Measured with `bench/measure.py` (Python 3.14, Apple silicon, no HTTP): about 153,000 enqueue→dequeue→ack cycles per second on one thread, and about 77,000 messages per second with 4 producers and 4 consumers on one queue. Splitting the lock would add risk without adding throughput here. The real way to scale is more queues, or partitions (see below).
- **No background threads.** Every public method starts with `_housekeep(now)`, which returns expired leases to the line, dead-letters or expires what is due, and compacts heaps. State is therefore correct whenever anyone looks at it, including a metrics scrape on an idle queue. Tests can drive time with a fake clock.
- **Long-poll dequeue** waits on a condition variable and is woken by enqueues and requeues. With no background thread to wake it when a lease runs out, a waiter sleeps no longer than the next lease deadline. Each new lease also wakes one waiter, so a waiter that went to sleep before that lease existed learns its deadline.
- **Over HTTP**, a long poll waits in 0.25 s slices and stops if the client hung up, so a client that gave up isn't handed the next message.
- **Ids are made outside the lock.** `uuid4` makes a system call, so it is kept out of the critical section.
- **Why consumers long-poll instead of spinning.** In an early prototype, consumers spinning on an empty queue made producers 400× slower. Each producer had to wait a full interpreter switch interval to get the interpreter lock back after its system call. In this code the cost is smaller (about 77,000 down to 48,000–63,000 messages/s across runs of `bench/measure.py`), because every dequeue call itself makes a system call and so hands the interpreter lock back. The cost of spinning depends on details like that, and it burns CPU either way, so dequeue can block and the consumer stubs use it.

### Delivery guarantee

At-least-once. A message leaves the service only by being acked, dead-lettered, or expiring past its TTL, and each of those is counted. A consumer that crashes, or acks too late, sees its message redelivered. Duplicates are therefore possible, and consumers should be idempotent; `message_id` works as the idempotency key.

### Metrics

| Metric (Prometheus) | Type | Meaning | Cost |
|---|---|---|---|
| `pq_messages_ready{queue,priority}` | gauge | Message Count, by priority | counter, O(1) |
| `pq_messages_in_flight{queue}` | gauge | Messages In Flight | counter, O(1) |
| `pq_oldest_message_age_seconds{queue}` | gauge | Oldest Message Age: oldest ready message, not in flight, not expired | top of 3 heaps, amortized O(1) |
| `pq_enqueued_total`, `pq_acked_total{queue,priority}` | counter | Throughput: `rate(pq_acked_total[1m])` | O(1) |
| `pq_dead_lettered_total{queue}` | counter | Failures / DLQ | O(1) |
| `pq_redelivered_total{queue,reason}` | counter | Retries, split by `timeout` and `nack` | O(1) |
| `pq_expired_total`, `pq_dead_letters_dropped_total`, `pq_dead_letter_messages` | counter, counter, gauge | Where messages went that were never acked | O(1) |

- **Throughput as counters.** Prometheus works rates out from counters, which is cheaper and more accurate than the service doing it. The JSON snapshot also gives `enqueue_rate_per_second` and `ack_rate_per_second` over the last 60 s from one-second buckets, for anyone reading the API directly.
- **Oldest age.** It is measured from first enqueue, so a message that keeps failing looks old. That makes a stuck message easy to spot.
- **Cost.** Nothing in the metrics path scans the queue.

## Testing

- **Exact rules on a fake clock** (`test_ordering.py`, `test_delivery.py`, `test_metrics.py`): priority, FIFO, redelivery order, the timeout boundary (exactly at the deadline counts as expired), and every ack and nack rule. Also the retry limit at N, N + 1 and 0, a full dead-letter store, TTL in every state, and input checks.
- **Model-based test** (`test_model.py`): 300 random seeds of 200 operations each are run against a reference model that shares no code with the queue and finds the next message by sorting everything. Every dequeue result, ack and nack outcome, and metric must match at every step.
- **Concurrency on the real clock** (`test_concurrency.py`):
  - 8 producers and 8 consumers deliver 16,000 messages exactly once. This holds because the lease is far longer than the test.
  - Concurrent consumers each see priority order.
  - Consumers that crash and nack at random under 50 ms leases are checked for conservation: every message ends acked or dead-lettered, never both, while another thread checks the bookkeeping throughout.
  - Long-poll wake-ups: on enqueue, at a lease deadline, with no lost wake-ups across 5 waiters.
  - Every thread joins with a time limit, so a deadlock fails the test instead of hanging the run.
- **Invariant checker** (`Queue.check_invariants`): runs after every fake-clock test and during the concurrency tests. It checks counts against stored messages, one heap entry per ready message, a lease entry for every in-flight message, and enqueued = ready + in flight + acked + dead + expired.
- **Do the tests catch bugs?** I planted 10 bugs one at a time, and the suite caught every one:
  - redelivery goes to the back of the line
  - `<` instead of `<=` at the deadline
  - the retry limit off by one
  - the receipt not checked
  - TTL ignored on failure
  - no wake-up at the lease deadline
  - the timeout check skipped on dequeue
  - no notify on enqueue
  - a timeout judged at the time of the next call instead of at the lease deadline
  - no wake-up when a lease is created
- **HTTP** (`test_http.py`): a real server on a free port; routes, status codes, bad JSON and oversized bodies.
- **Repeats:** the full suite was run 20 times in a row to catch flaky timing.
- **Independent review:** a separate AI reviewer was given only the brief and the code. It found 4 problems; none of them lost or corrupted a message, and each now has a regression test:
  - a second waiting consumer slept through a lease running out
  - whether a message ended up dead-lettered or expired depended on when the next call came
  - `dead_letters()` skipped the timeout check
  - some HTTP inputs got 500 instead of 400, and a chunked body broke the connection

## Scaling, durability and node failure

**Capacity first.** One waiting message with a 1 KB payload takes about 1.4 KB of memory here (1,408 bytes, measured by `bench/measure.py`).

| Waiting messages | Memory |
|---|---|
| 1,000 | 1.4 MB |
| 1 million | 1.4 GB, still one process |
| 100 million | 140 GB, past the point of keeping it all in memory |

For rates, a day is about 100,000 seconds. So 1 million messages a day is only about 12 a second, while 1 million a second is about 86 billion a day. The design changes at four points, defined by what breaks:

| Stage | Needed when | What changes | What it costs |
|---|---|---|---|
| 1. One process, in memory (this code) | starting point | as above | a crash loses everything |
| 2. Survives restarts | losing messages is not acceptable, at any size | write-ahead log of every state change, group commit, snapshots | a few ms per write; down while the machine is down |
| 3. Many machines, each queue owned by one | one machine is not enough, or must survive a node dying | queue → owner map in a coordinator (etcd or ZooKeeper); each queue's log copied to 2 followers | 3× storage; writes pause for seconds during failover |
| 4. One queue split into partitions | one queue outgrows a machine | partitions, each a stage-3 unit; consumers take the best head of a few | global strict priority and FIFO become approximate |

**Durability.**
- *Today:* nothing survives a restart. While the process runs, nothing is dropped silently. Messages that fail N + 1 times are dead-lettered, expired ones are counted, and if the bounded dead-letter store fills, its oldest entries are dropped and counted.
- *Production:* append a log record (ENQUEUED with payload, DELIVERED, ACKED, REQUEUED, DEAD, EXPIRED) before replying. Flush the disk once every few ms for everything written since (group commit), not once per message. Replay the log on start, with periodic snapshots so start-up stays short. Lease deadlines are in the log, so messages in flight during a crash are redelivered after the restart and at-least-once still holds. The promise becomes: once Enqueue returns, the message survives a crash.

**Horizontal scale.**
- Stateless API servers route each call to the owner of the queue.
- A queue too busy for one machine is split into partitions. Enqueue spreads messages across them. Dequeue asks two random partitions and takes the better head (the "power of two choices"), or uses a per-partition summary such as "has HIGH ready".
- This is where "should usually receive the highest-priority message" comes in: across partitions, a LOW message can be served while a HIGH one waits in another partition. Prefetch buffers make that worse, so they stay small and refill HIGH first.
- For reference, Meta's FOQS is a distributed priority queue handling close to a trillion items a day. It shards MySQL, keeps an in-memory index of ready items per shard, merges across shards in a prefetch buffer, and lists strict ordering as future work.

**One node going down.**
- A follower that holds the queue's log takes over through leader election (for example Raft) and replays the log.
- In-flight messages time out and are redelivered.
- Producers retry their enqueue against the new leader. An idempotency key on enqueue (not built) would stop those retries from creating duplicates.

**Latency target (p95 < 100 ms in a region).**
- The queue operations themselves take microseconds.
- A durable version adds a group-commit flush (a few ms) and one replication round trip within the region (about 1 ms, an estimate).
- Long-poll time is waiting, not latency, so it is left out.
- The stdlib HTTP server is the weak spot. A production server would use an async or compiled HTTP or gRPC stack.

**Known limits of this version.**
- A client that hangs up less than 0.25 s before a message arrives can still be leased it. The message comes back after its visibility timeout, and that attempt counts, as with SQS long polling.
- The HTTP server uses one thread per open connection, so thousands of idle long polls mean thousands of threads.

## What I would add with more time

1. A durable write-ahead log (stage 2 above), behind the same `Queue` methods.
2. Extending a lease (a heartbeat for long jobs), batch dequeue, and moving dead letters back to the main queue (redrive).
3. Enqueue idempotency keys, delayed delivery, and per-queue delete and purge.
4. Optional starvation protection (weighted round-robin) if strict priority is not what is wanted.
5. Authentication and per-tenant quotas, plus a faster server stack for high request rates.

## How I used AI

<!-- Edit this section in your own words before submitting. -->

I used Claude Code throughout. AI wrote most of the code, so I spent the effort on making its output checkable, not on prompting:
- **Before building:** sized the problem with back-of-envelope sums and measured CPython's limits on a prototype. The prototype showed spinning consumers collapsing throughput, which shaped the long-poll design. The figures quoted here were re-measured on the final code (`bench/measure.py`).
- **Fixed assumptions:** the open questions are written as explicit assumptions above, each tied to the one function where it changes.
- **Checking the code:**
  - a reference model that shares no code with the queue, run over 300 random seeds
  - planted bugs, to show the tests catch them
  - concurrency tests with time limits
  - an independent AI review pass looking only for races and bookkeeping errors
