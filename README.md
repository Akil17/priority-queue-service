# Priority Queue Service

An in-memory, thread-safe priority queue service in Python. It has three priorities with FIFO inside each, visibility timeouts, retries, a dead-letter queue that workers consume under the same rules, optional TTL, a size limit, and Prometheus metrics. There are two ways to use it: as a library (`pqs.QueueService`), or through a small HTTP/JSON server built on the standard library.

There are no runtime dependencies. The tests need `pytest`. Requires Python 3.11 or later; the suite was run on 3.11 and 3.14.

## How it fits together

```mermaid
flowchart LR
    P["Producers"] -->|"enqueue"| API["HTTP API or library calls"]
    C["Consumers"] -->|"dequeue, ack, nack"| API
    W["Dead-letter workers"] -->|"dequeue, ack, nack dead letters"| API
    M["Monitoring"] -->|"GET /metrics"| API
    API --> S["QueueService: finds the queue by name"]
    S --> Q["Queue: one lock per queue"]
    Q --> R["Ready: one heap per priority"]
    Q --> L["In flight: one heap of lease deadlines, for both lines"]
    Q --> D["Dead-letter line: oldest first, by when a message was dead-lettered"]
```

## Key decisions

| Decision | What I chose | What it gives up | Why |
|---|---|---|---|
| Storage | In memory | Nothing survives a restart | The brief is about ordering, leases and thread safety. The durable design is under Durability. |
| Ordering | Strict priority, with one heap per priority ordered by arrival | LOW can starve under constant HIGH traffic | A message that comes back after a timeout keeps its place in line, which a plain FIFO list can't do. |
| Locking | One lock per queue | No parallel work inside one queue | A dequeue changes several structures together. Measured at about 75,000 messages/s with 8 threads, and the interpreter lock caps one queue anyway. |
| Timeouts | No background threads. Every call first applies the timeouts that are due | One call can pay for a burst (about 120 ms for 100,000 timeouts at once) | State is exact whenever anyone looks, and tests run on a fake clock. |
| Acknowledge | By message id plus the receipt of that delivery, both required | Consumers must keep the receipt until they ack | The id alone can't tell two deliveries of one message apart, so a late ack could remove a message another consumer is working on. |
| Limits | A queue is capped by message count and by payload bytes, and refuses new messages when full. A full dead-letter line drops its oldest waiting letter, and workers can hold at most `max_dead_letters` letters at once | Producers must handle a refusal, old dead letters can be lost, and a dead-letter worker can be told there is nothing to take | Memory stays bounded, and every refusal and drop is counted. |
| Metrics | Counters updated on every change | A little bookkeeping on each operation | Reading metrics never scans the queue. |

Each decision is explained below, with the assumptions behind it.

## Run it

```bash
python3 -m pip install pytest      # only needed for the tests
python3 -m pytest                  # 738 tests, about 18 s
python3 -m stubs.demo              # producers + randomly crashing consumers, then checks nothing was lost
python3 -m bench.measure           # memory per message, throughput and timeout bursts, about 6 s
python3 -m bench.http_latency      # latency of enqueue, dequeue and ack over HTTP, about 2 s
python3 -m tools.planted_bugs      # plants 28 bugs one at a time; each must be caught by the test written for it, about 15 min

python3 -m pqs --port 8080         # HTTP service
python3 -m stubs.producer --count 500 --visibility-timeout 1     # in another terminal
python3 -m stubs.consumer --crash 0.1                            # drops 10% of deliveries, which come back after 1 s
python3 -m stubs.consumer --dead-letters                         # takes and acks dead letters the same way (none unless a message failed 6 times)
curl -s localhost:8080/metrics
```

### Live dashboard (Grafana)

`monitoring/` runs the service, Prometheus and Grafana together, and `monitoring/traffic.sh` sends live traffic, so you can watch the queues much as the RabbitMQ management page shows them. The dashboard has a table with one row per queue (ready, in flight, dead letters waiting and held, enqueues and acks per second, oldest ready age, stored bytes), and charts of messages by priority, message rates, dead letters, wait time (p50 and p95) and stored bytes. The Queue menu at the top picks which queues it shows.

I run the service in a container too, so Prometheus reaches it by name in the same way under Docker Desktop and Colima. The container uses the repo read-only and needs no build step.

**What you need:** a Mac with [Homebrew](https://brew.sh) and git, Python 3.11 or later for the traffic script (check with `python3 --version`; if it is older, run `brew install python` and open a new terminal), and about 3 GB of free disk for the images.

1. **Get the code.** Every command below runs from this folder. Keep it inside your home folder, which is what Docker Desktop and Colima share with containers by default.

   ```bash
   git clone https://github.com/ShivamGupta42/priority-queue-service.git
   cd priority-queue-service
   ```

2. **Install Docker and start it.** Either install Docker Desktop and open it once, or use Colima, a small Docker runtime for the Mac:

   ```bash
   brew install colima docker docker-compose
   mkdir -p ~/.docker/cli-plugins
   ln -sfn "$(brew --prefix)/opt/docker-compose/bin/docker-compose" ~/.docker/cli-plugins/docker-compose   # makes `docker compose` work
   colima start
   ```

   Check: `docker info` prints details about the server, with no error.

3. **Start the service, Prometheus and Grafana.** The first run downloads about 2.6 GB of images, which takes a few minutes.

   ```bash
   docker compose -f monitoring/docker-compose.yml up -d
   ```

   Check: `docker compose -f monitoring/docker-compose.yml ps` lists `grafana`, `pqs` and `prometheus` with a status starting with `Up`, and `curl localhost:8080/healthz` prints `{"status": "ok"}`.

4. **Send live traffic.** In a terminal:

   ```bash
   ./monitoring/traffic.sh
   ```

   It creates two queues and keeps sending until you press Ctrl-C, which stops everything it started.
   - `emails`, with the default settings: a producer sends about 45 messages a second, and a consumer acks all of them.
   - `orders`, set to fail fast (a 1 s visibility timeout and one redelivery): a producer sends 15 to 20 messages a second. Its consumer drops half of what it takes, so messages come back and about a quarter end up dead-lettered. A dead-letter worker takes and acks those.

5. **Open http://localhost:3000.** The "Priority queue service" dashboard opens without a login. Within about 30 seconds the table shows a row for `emails` and one for `orders`, and after a minute the rates settle near the numbers above. The page refreshes every 5 s, which is also how often Prometheus reads `/metrics`.

6. **Stop everything.** Press Ctrl-C in the traffic terminal, then:

   ```bash
   docker compose -f monitoring/docker-compose.yml down
   colima stop        # only if you use Colima
   ```

Good to know:
- The service runs in the container on port 8080, so don't also run `python3 -m pqs` on the host; the two would need the same port.
- Queues live in memory, so they are empty again whenever the container restarts, and Prometheus keeps no history after `down`.
- Every port (8080 for the service, 9090 for Prometheus, 3000 for Grafana) is bound to 127.0.0.1, so nothing is reachable from the network.
- The stubs open a new connection for every request, so the traffic script sends small batches with a pause. A producer run flat out can use up the Mac's local ports within a minute, and then every call fails with `Can't assign requested address`.

If something goes wrong:

| What you see | What to do |
|---|---|
| `docker compose` is reported as an unknown command | The plugin link from step 2 is missing: run its `mkdir` and `ln` lines again. |
| `colima start` never finishes | Run `colima stop --force`, then `colima start`. If it still hangs, `colima delete` followed by `colima start` makes a fresh one; that deletes Colima's containers and images, not your files. |
| `traffic.sh` says the service is not answering | Step 3 is not done, or the containers stopped: run the `up -d` command again. |
| `port is already allocated` on `up -d` | Something else is using 8080, 9090 or 3000, often a `python3 -m pqs` left running. Stop it and run `up -d` again. |
| The dashboard is empty | Wait 10 s, check that the Queue menu says All, and check that `curl localhost:8080/metrics` prints lines starting with `pq_`. |

## API

| Operation | Library (`QueueService`) | HTTP |
|---|---|---|
| Create queue | `create_queue(name, visibility_timeout=30, max_redeliveries=5, max_payload_bytes=262144, max_dead_letters=10000, max_messages=1000000, max_bytes=1073741824)` | `POST /queues` |
| Change settings | `configure_queue(name, **settings)` | `PATCH /queues/{q}` |
| Enqueue | `enqueue(name, payload, priority="MEDIUM", ttl_seconds=None)` → message id | `POST /queues/{q}/messages` → 201 |
| Dequeue | `dequeue(name, wait_seconds=0)` → `Delivery` or `None` | `POST /queues/{q}/dequeue` → 200, or 204 if empty |
| Acknowledge | `ack(name, message_id, receipt)` | `POST /queues/{q}/messages/{id}/ack` |
| Negative ack | `nack(name, message_id, receipt)` → `"requeued"`, `"dead_lettered"` or `"expired"` | `POST /queues/{q}/messages/{id}/nack` |
| Dead letters (read-only list) | `dead_letters(name, limit=100)` | `GET /queues/{q}/dead-letters?limit=N` |
| Dequeue a dead letter | `dequeue_dead_letter(name, wait_seconds=0)` → `DeadLetterDelivery` or `None` | `POST /queues/{q}/dead-letters/dequeue` → 200, or 204 if empty or at the held limit |
| Acknowledge a dead letter | `ack_dead_letter(name, message_id, receipt)` | `POST /queues/{q}/dead-letters/{id}/ack` |
| Negative ack a dead letter | `nack_dead_letter(name, message_id, receipt)` → `"requeued"` or `"dropped"` | `POST /queues/{q}/dead-letters/{id}/nack` |
| Metrics | `metrics(name)` (JSON snapshot), `prometheus()` | `GET /queues/{q}/metrics`, `GET /metrics` |

A `Delivery` carries `message_id`, `payload`, `priority`, `receipt` (identifies this particular delivery) and `attempt` (1 on first delivery). An ack or nack must pass that receipt back. `wait_seconds` (up to 20) turns dequeue into a long poll. Over HTTP a payload is text. To send bytes, add `"payload_encoding": "base64"`; dequeue returns bytes the same way.

A `DeadLetterDelivery` carries `message_id`, `payload`, `priority`, `attempts` (deliveries in the main queue, fixed when it was dead-lettered), `reason` (`"timeout"` or `"nack"`) and `receipt`. The list from `dead_letters` has the same fields without the receipt, and taking it changes nothing.

Errors map to HTTP as follows: bad input is 400, a payload that is too large is 413, an unknown queue or message is 404, a duplicate queue, an expired lease or a stale receipt is 409, and a full queue or too many queues is 429. A request body needs exactly one `Content-Length`, made of digits only; any `Transfer-Encoding` gets 411. A request refused without its body being read still gets its answer before the connection closes.

## Assumptions

The brief leaves these points open. These are the rules I chose, each with the one place in the code that changes if a different rule is wanted.

1. **Strict priority.** HIGH is always served before MEDIUM, and MEDIUM before LOW. LOW can starve if HIGH traffic never stops. I asked about this one and was told that strict priority is expected. To change: `Queue._pop_ready` (weighted round-robin or aging would go there).
2. **A redelivered message keeps its original place** in its priority line. It is still ordered by first arrival, so it is next in line ahead of newer messages. To change: `Queue._fail` (give it a new sequence number to send it to the back).
3. **A late ack from an earlier delivery is refused.** Acknowledge is by message ID, as the brief says, and it must also carry the receipt of the delivery being acknowledged.
   - The ID alone can't tell two deliveries of one message apart. If consumer A's lease runs out and the message goes to consumer B, an ID-only ack from A would remove the message B is working on. So the receipt is required, and an ack without one is refused with 400.
   - A consumer whose lease ran out gets 409 `LeaseExpired`. The message is redelivered, which is the at-least-once behaviour.
   - If the message has since gone to a second consumer, the first consumer's ack gets 409 `StaleReceipt`, and the second consumer's delivery is untouched.
   - To change: `Queue._held`.
4. **The retry limit counts redeliveries.** With `max_redeliveries = N`, a message is delivered at most N + 1 times. The failure after the last allowed redelivery moves it to the dead-letter store. A failure is a lease running out or a nack. To change: `Queue._fail`.
5. **A message whose TTL passes is deleted and counted** (`pq_expired_total`), not dead-lettered. The dead-letter store is for messages that failed processing and need someone to look at them; an expired message is one the producer said is useless after that time. If its TTL passes while it is in flight, the consumer can still ack it. If that delivery then fails, the message expires instead of being retried. A lease that runs out counts as failing at its deadline, not when the service next looks, so the outcome (retry, dead-letter or expire) never depends on when the next call happens. To change: `Queue._fail` and `Queue._housekeep`.
6. **TTL is relative** (`ttl_seconds`). In this in-memory version it is measured on a monotonic clock, so wall-clock changes don't affect it. A monotonic clock restarts with the machine, so a durable version has to store times differently (see Durability).
7. **A queue has size limits, and refuses new messages when full.**
   - `max_messages` (default 1 million) counts ready and in-flight messages. `max_bytes` (default 1 GiB) counts their payload bytes. A message count alone does not bound memory: 1 million messages of 256 KiB each would be 244 GiB.
   - `max_payload_bytes` can be lowered per queue but not raised above 256 KiB, which is the size the HTTP request cap is built for.
   - A full queue refuses the enqueue with `QueueFull` (HTTP 429) and counts it in `pq_enqueue_rejected_total`, so the producer knows and can retry. Accepting everything instead ends with the process running out of memory and losing every message.
   - The service holds at most 1,000 queues (`TooManyQueues`, HTTP 429).
   - To change: `Queue.enqueue`.
8. **The dead-letter line is bounded, and when full it drops its oldest waiting letter** (`max_dead_letters`, default 10,000). Each drop is counted in `pq_dead_letters_dropped_total`.
   - Only waiting letters count toward the line's cap, and only waiting letters are dropped. A letter a worker holds is never dropped, so the worker's ack always works.
   - The same number limits held letters separately: workers can hold at most `max_dead_letters` letters at once. So the dead-letter store holds at most twice the cap, the waiting letters plus the held ones. A held letter whose lease runs out, or that is nacked, goes back in line and counts again. If it is then the oldest waiting letter and the line is over the cap, it is the one dropped.
   - The cap therefore also limits how many dead letters can be worked on at once. At the limit, a take returns nothing, as if the line were empty (HTTP 204). A worker waiting there is woken when a held letter is acked or comes back, or when the cap is raised. A worker that keeps taking letters and never acks them ends up holding the cap and no more, and the letters behind it are dropped and counted.
   - One exception: if the cap is lowered while more letters than the new cap are held, the held ones are kept until they are acked or come back, so for a while more than the cap are held. No new letter is handed out until the held count is below the cap.
   - Growing without limit would let one producer of poison messages take the process down.
   - Refusing to dead-letter would leave poison messages cycling in the main queue.
   - Dropping the oldest keeps the newest failures, which are the ones someone debugging wants. A production version keeps dead letters on disk and alerts on the dropped counter.
   - Dead letters are not counted in `max_bytes`. At the defaults the store can hold 20,000 messages of 256 KiB (10,000 waiting and 10,000 held), about 4.9 GiB, so lower `max_dead_letters` for queues with large payloads.
   - To change: `Queue._trim_dead` for waiting letters, `Queue._takeable` for held ones.
9. **Dead letters are consumed with the same contract as the main queue.** I asked about this one too and was told that the dead-letter queue should be consumable; the detailed rules below are my choices. A worker calls `dequeue_dead_letter` and gets a receipt and a lease; `ack_dead_letter` deletes the letter; a nack or a lease that runs out puts it back. The rules for the dead-letter line:
   - It is first in, first out by the time a message was dead-lettered, whatever its priority. The priority is kept as a field. A letter whose delivery fails keeps its place.
   - There is no retry limit. A failed dead-letter delivery always goes back in line; there is no dead-letter queue for the dead-letter queue.
   - There is no TTL. Once a message is dead-lettered its TTL no longer applies, so it is never expired.
   - The lease is the queue's `visibility_timeout`, timed from after housekeeping, as for a main delivery.
   - A full line drops its oldest waiting letter, and while workers hold `max_dead_letters` letters a take returns nothing (assumption 8).
   - The two sides don't mix. A main ack or nack on a dead letter gets `LeaseExpired` ("moved to the dead-letter queue"), even with a valid dead-letter receipt. A dead-letter ack or nack on a message that isn't a dead letter gets `MessageNotFound`.
   - `dead_letters` stays a read-only list of every letter in the store, waiting or held, and never shows a receipt.
   - Putting dead letters back in the main queue (redrive) is not built.
   - To change: `Queue._fail` (the dead-letter branch comes first) and `Queue._trim_dead`.

## Design

### Why in memory

The brief leaves the datastore open. These were the options:

| Option | For | Against |
|---|---|---|
| In memory (chosen) | The brief's focus is ordering, leases and thread safety, and all of that logic is visible in one file. No dependencies, and tests run on a fake clock. | Nothing survives a restart. |
| SQLite or Postgres | Durable. A dequeue is one transaction. | The database does the locking, so the concurrency design the brief asks to see would be a query. Each operation costs a disk write. |
| Redis | In memory and fast, with a sorted set per priority. | Leases and retries need server-side scripts, durability depends on how Redis is set up, and it is an external dependency. |
| An append-only log (Kafka-style) | Durable and partitioned. | Consumers normally acknowledge a position in the log, not single messages, and there is no priority. Both would have to be built on top. |

The code has no storage interface, because one implementation doesn't need one. A durable version would hook in where state changes: `enqueue`, `_lease`, `ack`, `ack_dead_letter`, the outcomes in `_fail`, dropped letters in `_trim_dead`, and TTL expiry in `_housekeep`.

### Data model (one per queue, `pqs/queue.py`)

```
_messages   dict  id -> record           every READY and IN_FLIGHT message of the main queue
_dead       ordered dict  id -> record   dead letters, waiting or held, oldest first; an id is in one store only
_ready      4 heaps of (seq, id)         one per priority, then the dead-letter line; seq = arrival number,
                                         or for a dead letter a new number taken when it was dead-lettered
_leases     heap of (deadline, seq, delivery no., id)   when each in-flight message or held letter times out
_expiry     heap of (expires_at, seq, id)                messages with a TTL
counters    ready per priority, in flight, held dead letters, enqueued/acked per priority,
            redelivered by reason, dead-lettered, consumed and dropped dead letters, expired,
            refused enqueues, 60 s rate windows, wait-time histogram per priority
```

A dead letter keeps its whole record. Inside `_dead` it is READY or IN_FLIGHT like any message, and its `letter` field holds what `dead_letters` shows, with `attempts` fixed at the move. Its delivery count keeps rising, because that count is how a lease entry is matched to the current delivery: an entry left from its last main delivery can't match the dead-letter delivery.

Message life cycle:

```mermaid
stateDiagram-v2
    [*] --> READY: enqueue
    READY --> IN_FLIGHT: dequeue
    IN_FLIGHT --> ACKED: ack
    IN_FLIGHT --> READY: lease ran out or nack, retries left
    IN_FLIGHT --> DEAD: lease ran out or nack, retries used up
    IN_FLIGHT --> EXPIRED: delivery failed after the TTL passed
    READY --> EXPIRED: TTL passed while waiting
    DEAD --> HELD: dequeue_dead_letter
    HELD --> DEAD: lease ran out or nack, back to its place
    HELD --> CONSUMED: ack_dead_letter
    DEAD --> DROPPED: oldest waiting letter, line over max_dead_letters
    ACKED --> [*]: deleted
    EXPIRED --> [*]: deleted and counted
    CONSUMED --> [*]: deleted and counted
    DROPPED --> [*]: deleted and counted
```

**Why heaps and not FIFO lists.** Take A, B and C, all HIGH. Two consumers take A and then B and never ack. A's lease runs out first, so a FIFO list would put A back at the front, and then B in front of A, which serves B before A. A heap keyed by arrival number puts both back where they were. With 3 fixed priorities the cost is a few comparisons per operation (log2 of 1 million is 20).

**Lazy deletion.** A message that expires while waiting stays in its heap as a dead entry. Acked messages and consumed dead letters likewise leave entries in the lease and expiry heaps. Each entry is checked against the store (`_messages`, or `_dead` for a lease) when it reaches the top. Once dead entries outnumber live ones (and number over 1,024), the heap is rebuilt, so memory stays bounded at an amortized O(1) cost. `tests/test_memory.py` checks this.

### Concurrency

- **One lock per queue.** A dequeue changes the ready heaps, the lease heap and several counters together, and one lock keeps them consistent with little code to reason about. Different queues never share a lock. The service's own lock covers only creating and finding queues.
- **Why not finer locks.** The global interpreter lock in standard CPython caps a single queue anyway. Measured with `bench/measure.py` (Python 3.14, Apple silicon, no HTTP): about 150,000 enqueue→dequeue→ack cycles per second on one thread, and about 75,000 messages per second with 4 producers and 4 consumers on one queue. Splitting the lock would add risk without adding throughput here. The real way to scale is more queues, or partitions (see below).
- **No background threads.** Every public method starts with `_housekeep(now)`, which returns expired leases to the line, dead-letters or expires what is due, and compacts heaps. State is therefore correct whenever anyone looks at it, including a metrics scrape on an idle queue. Tests can drive time with a fake clock. Clearing a large burst takes real time, so a new lease or TTL is timed from a second clock reading taken after the cleanup.
- **Long-poll dequeue** waits on a condition variable and is woken by enqueues and requeues. With no background thread to wake it when a lease runs out, the rule is: no waiter sleeps past the earliest live lease deadline. Each waiter caps its sleep at that deadline, and a new lease that becomes the earliest wakes every waiter. Waking only one waiter would lose the deadline if that waiter gave up first.
- **Dead-letter workers wait on a second condition variable on the same lock.** One `notify()` from an enqueue could otherwise wake a dead-letter worker, which would find nothing in its line and sleep again while a main consumer slept on. Dequeue and `dequeue_dead_letter` run the same loop, with the line and the condition as arguments. Both kinds of lease share one heap, and a new earliest lease of either kind wakes the waiters on both conditions, because a main lease running out can make a dead letter. A worker waiting at the held limit is woken by `ack_dead_letter`, by a held letter coming back (requeued or dropped, after a nack or a lease running out), and by `configure` raising the cap.
- **Over HTTP**, a long poll waits in 0.25 s slices and stops if the client hung up, so a client that gave up isn't handed the next message.
- **Ids are made outside the lock.** `uuid4` makes a system call, so it is kept out of the critical section.
- **Why consumers long-poll instead of spinning.** Consumers that spin on an empty queue compete with producers for the interpreter lock. Here that costs throughput (about 75,000 down to between 45,000 and 65,000 messages/s in `bench/measure.py`, varying from run to run) and burns CPU the whole time, so dequeue can block and the consumer stubs use it.

### Delivery guarantee

At-least-once. A message leaves the main queue only by being acked, dead-lettered, or expiring past its TTL, and each of those is counted. A dead letter leaves the store only by being acked by a dead-letter worker, or dropped from a full line, and both are counted too. A consumer that crashes, or acks too late, sees its message redelivered. Duplicates are therefore possible, and consumers should be idempotent; `message_id` works as the idempotency key.

### Priority inversion and starvation

The brief names priority inversion as a hard case. I took it to mean a lower-priority message being served while a higher-priority one is available. It could happen in two ways here:

- **A HIGH message whose lease just ran out.** It is available again, but it is not in the ready line until something puts it back. Every dequeue returns timed-out messages to the line before it picks, so the HIGH message beats a waiting LOW one. Test: `test_expired_lease_goes_back_before_the_next_pick`.
- **Concurrent consumers.** Picking a message and marking it in flight happen under one lock, so no consumer can pick a LOW message while a HIGH one is ready. Test: `test_each_consumer_sees_priority_then_fifo_order`.

The service does not solve two related problems:

- **Starvation.** Under strict priority, LOW waits for as long as HIGH traffic continues (assumption 1). `pq_oldest_message_age_seconds` and the LOW series of `pq_wait_seconds` show it happening.
- **Busy consumers.** If every consumer is working on a long LOW job when a HIGH message arrives, it waits until one is free. The service does not interrupt work in progress. Keeping some consumers for HIGH only is a decision for whoever runs the consumers.

### Metrics

| Metric (Prometheus) | Type | Meaning | Cost |
|---|---|---|---|
| `pq_messages_ready{queue,priority}` | gauge | Message Count, by priority | counter, O(1) |
| `pq_messages_in_flight{queue}` | gauge | Messages In Flight | counter, O(1) |
| `pq_oldest_message_age_seconds{queue}` | gauge | Oldest Message Age: oldest ready message, not in flight, not expired | top of 3 heaps, amortized O(1) |
| `pq_enqueued_total`, `pq_acked_total{queue,priority}` | counter | Throughput: `rate(pq_acked_total[1m])` | O(1) |
| `pq_enqueue_rate_per_second`, `pq_ack_rate_per_second{queue}` | gauge | Throughput as a per-second figure, averaged over the last 60 s | 60 buckets per read |
| `pq_stored_bytes{queue}` | gauge | Payload bytes of ready and in-flight messages, to compare with `max_bytes` | counter, O(1) |
| `pq_wait_seconds{queue,priority}` | histogram | Time from enqueue to first delivery. Shows whether there are enough consumers, per priority | O(log 11 buckets) per first delivery |
| `pq_dead_lettered_total{queue}` | counter | Failures / DLQ | O(1) |
| `pq_enqueue_rejected_total{queue}` | counter | Enqueues refused because the queue was full | O(1) |
| `pq_redelivered_total{queue,reason}` | counter | Retries, split by `timeout` and `nack` | O(1) |
| `pq_expired_total`, `pq_dead_letters_dropped_total`, `pq_dead_letter_messages` | counter, counter, gauge | Where messages went that were never acked. `pq_dead_letter_messages` counts letters waiting and held | O(1) |
| `pq_dead_letters_in_flight{queue}` | gauge | Dead letters a worker holds and has not yet acked | O(1) |
| `pq_dead_letters_consumed_total{queue}` | counter | Dead letters acked from the dead-letter line | O(1) |

- **Throughput two ways.** The counters are the accurate source, because Prometheus works rates out from them. The brief asks for a per-second rate, so `/metrics` and the JSON snapshot also give enqueue and ack per second over the last 60 s, from one-second buckets.
- **Oldest age.** It is measured from first enqueue, so a message that keeps failing looks old. That makes a stuck message easy to spot.
- **Wait time.** `pq_wait_seconds` is observed once per message, at its first delivery, so a redelivery doesn't count the same wait again. The buckets run from 1 ms to 300 s.
- **Cost.** Reading metrics does not scan the stored messages, because counts come from counters. Like every other call, a read first applies the timeouts that are due, and it drops dead entries from the top of the three ready heaps. Each of those is paid for once per message, not once per read.

## Extending it

Where each likely change would go. None of these is built.

| Change | Where it goes | What else changes |
|---|---|---|
| Extend a lease (heartbeat for long jobs) | A new `Queue.extend(message_id, receipt, seconds)`: check with `_held`, then push a new entry on `_leases` | A lease entry is matched to its message by delivery number, so the old entry would still fire at the old deadline. Store the current deadline on the message, and have `_leased` (the one lookup `_housekeep`, `_next_lease_deadline` and `_compact` use) ignore entries that don't match it. |
| Batch dequeue | A `max_messages` argument on `dequeue`: repeat `_pop_ready` and `_lease` under the same lock hold | One receipt per message, made before taking the lock. The batch is in priority order because it is taken in one lock hold. |
| A visibility timeout per dequeue | An argument on `dequeue`, passed to `_lease`, which computes the deadline | Nothing else. Each lease entry already carries its own deadline. |
| Delayed delivery | A `delay_seconds` argument on `enqueue`, a new DELAYED state, and a heap of (visible at, arrival number, id) that `_housekeep` drains into `_push_ready` | A waiting dequeue must also wake at the next "visible at" time, as it does for lease deadlines. Delayed messages stay out of the ready counts and the oldest-age metric. |
| Replay dead letters (redrive) | A new `Queue.redrive(limit)` next to `dead_letters`: take waiting letters off the dead-letter line, clear `letter`, give each a new `seq` and push it back in its priority line | A dead letter now keeps its whole record (payload, priority, enqueue time, TTL), so nothing has to be rebuilt; only its arrival number is replaced while it is dead. The bookkeeping check in `check_invariants` needs a "redriven" count. |
| Stop LOW starving | `_pop_ready` only: for example, serve one lower-priority message after every N higher ones, or serve any message that has waited longer than a limit | The ordering tests and the reference model's "next message" rule. |
| Survive a restart | A log write at each state change: `enqueue`, `_lease`, `ack`, `ack_dead_letter`, the outcomes in `_fail`, dropped letters in `_trim_dead`, and TTL expiry in `_housekeep` | Times in the log (see Durability), and replay on start. |

## Testing

The brief names four hard cases. Each has tests, all in `tests/`:

| Hard case | What is checked | Tests |
|---|---|---|
| Concurrent access | 8 producers and 8 consumers, 16,000 messages, each delivered once. Then consumers that crash and nack at random while another thread checks the bookkeeping. | `test_concurrent_producers_and_consumers_deliver_each_message_exactly_once` (test_concurrency.py)<br>`test_crashing_consumers_never_lose_or_double_settle_a_message` (test_concurrency.py) |
| Timeout expiry | Hidden until exactly the deadline, then redelivered. A waiting consumer wakes at the deadline. The outcome doesn't depend on when the next call comes. | `test_dequeued_message_is_hidden_until_its_lease_runs_out` (test_delivery.py)<br>`test_waiting_consumer_wakes_when_a_lease_runs_out` (test_concurrency.py)<br>`test_timeout_outcome_does_not_depend_on_when_anyone_looks` (test_delivery.py) |
| DLQ overflow | I read this two ways and tested both: a message going past the retry limit (at N, N + 1 and 0), and the dead-letter line itself filling up. A full line drops its oldest waiting letter, never a held one, including when a held letter comes back to a full line. Workers hold at most the cap, and a take at that limit returns nothing. Dead letters are consumed with leases, and every message ends acked once, from one line or the other, or dropped. | `test_retry_limit_boundary` (test_delivery.py)<br>`test_zero_redeliveries_dead_letters_on_the_first_failure` (test_delivery.py)<br>`test_full_dead_letter_store_drops_the_oldest_and_counts_it` (test_delivery.py)<br>`test_a_new_failure_drops_the_oldest_waiting_letter_not_the_held_one` (test_delivery.py)<br>`test_a_held_letter_returning_to_a_full_line_drops_the_oldest_waiting_one` (test_delivery.py)<br>`test_a_returning_letter_that_is_the_oldest_waiting_one_is_dropped_itself` (test_delivery.py)<br>`test_lowering_the_cap_drops_only_waiting_letters` (test_delivery.py)<br>`test_at_the_held_limit_a_dead_letter_take_returns_nothing_until_a_held_letter_is_acked` (test_delivery.py)<br>`test_a_worker_that_takes_dead_letters_and_never_acks_holds_at_most_the_cap` (test_delivery.py)<br>`test_lowering_the_cap_below_the_held_count_keeps_held_letters_and_hands_out_none_until_below_it` (test_delivery.py)<br>`test_an_old_main_lease_does_not_time_out_the_held_dead_letter` (test_delivery.py)<br>`test_a_dead_letter_worker_wakes_when_a_main_lease_running_out_makes_a_dead_letter` (test_concurrency.py)<br>`test_every_message_is_acked_once_from_the_main_queue_or_from_the_dead_letter_line` (test_concurrency.py) |
| Priority inversion | A HIGH message whose lease just ran out beats a waiting LOW one. A late HIGH message jumps a long LOW backlog. Concurrent consumers each see priority order. | `test_expired_lease_goes_back_before_the_next_pick` (test_ordering.py)<br>`test_a_late_high_message_jumps_a_long_low_backlog` (test_ordering.py)<br>`test_each_consumer_sees_priority_then_fifo_order` (test_concurrency.py) |

How the suite is built:

- **Exact rules on a fake clock** (`test_ordering.py`, `test_delivery.py`, `test_metrics.py`): priority, FIFO, redelivery order, the timeout boundary (exactly at the deadline counts as expired), and every ack and nack rule. Also the retry limit at N, N + 1 and 0, a full dead-letter line, the size limit at its boundary, TTL in every state, and input checks. Dead letters get the same treatment: order, the lease boundary, no retry limit, no TTL, the drop rule, and every cross-use of a main receipt and a dead-letter receipt.
- **Model-based test** (`test_model.py`): 300 random seeds of 200 operations each are run against a reference model that shares no code with the queue and finds the next message by sorting everything. Every dequeue result, ack and nack outcome, refused enqueue, and metric must match at every step. The runs also dequeue, ack and nack dead letters, sometimes with a main delivery's id and receipt, and half of them use a small `max_dead_letters` so waiting letters are dropped and dead-letter takes reach the held limit (with the held limit removed from the queue, 12 of the 300 runs fail). The runs change settings part-way and use small message and byte limits: 194 of the 300 runs refuse at least one enqueue for the message limit and 199 for the byte limit.
- **Concurrency on the real clock** (`test_concurrency.py`):
  - 8 producers and 8 consumers deliver 16,000 messages exactly once. This holds because the lease is far longer than the test.
  - Concurrent consumers each see priority order.
  - Consumers that crash and nack at random under 50 ms leases are checked for conservation: every message ends acked or dead-lettered, never both, while another thread checks the bookkeeping throughout.
  - Long-poll wake-ups: on enqueue, at a lease deadline, with no lost wake-ups across 5 waiters, and when the one waiter that knew the deadline gives up early.
  - A mixed run with producers, consumers, a thread changing settings and a thread reading metrics and dead letters, ending with the same conservation check.
  - Dead-letter workers: they wake when a main lease running out makes a dead letter, when a nack makes one, and when another worker's nack or lease gives one back. A main consumer waiting beside a dead-letter worker still gets its wake-up. Under load, with crashing and nacking workers on both lines, every message is acked exactly once from one line or the other. The same run with a cap of 2 checks that workers never hold more than 2 and that every message is acked once or dropped.
  - The held limit: a worker waiting at it gets its letter well under a second after a held letter is acked, after a returning letter is dropped, and after the cap is raised. The leases there are 30 s, so the waiter's own wake-up at the lease deadline can't hide a missing one.
  - Every thread joins with a time limit, so a deadlock fails the test instead of hanging the run.
- **Invariant checker** (`Queue.check_invariants`): runs after every fake-clock test and during the concurrency tests. It checks counts against stored messages, one heap entry per ready message and per waiting dead letter, a lease entry for every in-flight message and held letter, enqueued = ready + in flight + acked + dead + expired, dead = waiting + held + consumed + dropped letters, and no more letters waiting than `max_dead_letters`.
- **What a fake clock can't see.** On a fake clock no time passes inside a call, so the suite could not see that a lease was timed from before a slow cleanup. One of the AI reviews I ran in a separate session found it. The test clock can now jump between two readings inside one call (`FakeClock.pass_after_next_reading`), and two tests use it.
- **Do the tests catch bugs?** `tools/planted_bugs.py` plants 28 bugs one at a time, each in a fresh copy of the code, and runs the suite against it. A bug counts as caught only if the test written for it fails, so an unrelated or flaky failure can't hide a bug that survived. All 28 are caught:
  - a redelivered message goes to the back of the line
  - `<` instead of `<=` at the lease deadline
  - the retry limit off by one
  - the receipt not checked
  - TTL ignored when a delivery fails
  - a waiting dequeue that doesn't wake at the lease deadline
  - the timeout check skipped on dequeue
  - no wake-up on enqueue
  - a timeout judged at the time of the next call instead of at the lease deadline
  - no wake-up when a lease becomes the earliest deadline
  - the size check run before timed-out and expired messages are cleared
  - the wait-time metric counting redeliveries
  - a lease timed from before the cleanup
  - a TTL timed from before the cleanup
  - a new earliest lease waking one waiter instead of all
  - the byte check run before the cleanup
  - bytes not given back when a message is acked
  - an ack without a receipt accepted
  - a new earliest lease that doesn't wake dead-letter workers
  - a main ack or nack that finds dead letters too, and so accepts a dead-letter receipt
  - a dead-letter delivery not counted, so an old main lease entry times out the held letter
  - lease entries looked up in the main store only
  - dead-letter workers sharing the main queue's condition variable
  - held dead letters counted toward `max_dead_letters`
  - the held-letter limit not enforced
  - `ack_dead_letter` not waking a worker waiting at the held limit
  - a returning letter that is dropped not waking a worker waiting at the held limit
  - raising `max_dead_letters` not waking a worker waiting at the held limit
- **HTTP** (`test_http.py`): a real server on a free port; routes, status codes, bad JSON and oversized bodies. One table test sends hostile values (a 1,000-digit number, infinity, NaN, deep nesting and others) to every numeric field on every route and requires a 4xx answer with no traceback in the server log. Raw-socket tests cover duplicate and malformed `Content-Length` headers and uploads that are refused part-way.
- **Repeats:** the full suite was run 50 times in a row to catch flaky timing, with no failures: `for i in $(seq 50); do python3 -m pytest || break; done`.
- **On every push:** GitHub runs the tests and the demo on Python 3.11 and 3.14 (`.github/workflows/tests.yml`).
- **Reviews.** I put the code through four AI reviews: a separate AI reviewer given only the brief and the code, an AI review against the brief's grading points, and two more AI reviews that I ran in separate sessions, apart from the one that built the code. [REVIEWS.md](REVIEWS.md) lists every finding with its fix and the test that now covers it. Consuming dead letters was added after those reviews; the one gap found in it since is listed there too. The two most serious were timing bugs the suite had missed:
  - a new lease was timed from before a slow cleanup, so with a short visibility timeout an immediate ack could be refused
  - a waiting consumer could sleep past a lease deadline when the one waiter that knew about it gave up first

## Scaling, durability and node failure

**Capacity first.** One waiting message with a 1 KiB payload takes about 1.5 KB of memory here (1,456 bytes, measured by `bench/measure.py`). The table assumes payloads of that size. Larger payloads are bounded by `max_bytes`, 1 GiB of payload by default.

| Waiting messages | Memory |
|---|---|
| 1,000 | 1.5 MB |
| 1 million | 1.5 GB, still one process. This is the default `max_messages` |
| 100 million | 150 GB, past the point of keeping it all in memory |

For rates, a day is about 100,000 seconds. So 1 million messages a day is only about 12 a second, while 1 million a second is about 86 billion a day. The design changes at four points, defined by what breaks:

| Stage | Needed when | What changes | What it costs |
|---|---|---|---|
| 1. One process, in memory (this code) | starting point | as above | a crash loses everything |
| 2. Survives restarts | losing messages is not acceptable, at any size | write-ahead log of every state change, group commit, snapshots | a few ms per write; down while the machine is down |
| 3. Many machines, each queue owned by one | one machine is not enough, or must survive a node dying | queue → owner map in a coordinator (etcd or ZooKeeper); each queue's log copied to 2 followers | 3× storage; writes pause for seconds during failover |
| 4. One queue split into partitions | one queue outgrows a machine | partitions, each a stage-3 unit; consumers take the best head of a few | global strict priority and FIFO become approximate |

**Durability.**
- *Today:* nothing survives a restart. While the process runs, nothing is dropped silently. Messages that fail N + 1 times are dead-lettered, expired ones are counted, an enqueue to a full queue is refused with an error, and if the bounded dead-letter line fills, its oldest waiting letters are dropped and counted.
- *Production:* append a log record (ENQUEUED with payload, DELIVERED, ACKED, REQUEUED, DEAD, EXPIRED) before replying. Flush the disk once every few ms for everything written since (group commit), not once per message. Replay the log on start, with periodic snapshots so start-up stays short. The promise becomes: once Enqueue returns, the message survives a crash. A reply waits for that flush and, once the log is replicated, for a majority of the copies to hold the record. That covers dequeue as well as enqueue and ack: granting a lease is a state change, and a new owner must know which messages were out.
- *Clocks across a restart.* This code times leases and TTLs on a monotonic clock, which restarts with the machine, so those numbers mean nothing in a log.
  - A durable version writes each TTL expiry as wall-clock time. It is then only as accurate as the machines' clock sync.
  - It does not trust logged lease deadlines. After a restart or failover, every message that was in flight is treated as timed out and goes back in line.
  - Some messages are therefore delivered again sooner than their lease allowed, which at-least-once already permits. Each one uses up a retry.

**Horizontal scale.**
- Stateless API servers route each call to the owner of the queue.
- An ack has to reach the machine that holds the message. The queue name is in every call, and with partitions the message id would carry the partition number, so routing needs no table of messages.
- A queue too busy for one machine is split into partitions. Enqueue spreads messages across them. Dequeue asks two random partitions and takes the better head (the "power of two choices"), or uses a per-partition summary such as "has HIGH ready".
- This is where "should usually receive the highest-priority message" comes in: across partitions, a LOW message can be served while a HIGH one waits in another partition. Prefetch buffers make that worse, so they stay small and refill HIGH first.
- For reference, Meta's FOQS is a distributed priority queue handling close to a trillion items a day. It shards MySQL, keeps an in-memory index of ready items per shard, merges across shards in a prefetch buffer, and lists strict ordering as future work.

**One node going down.**
- A follower that holds the queue's log takes over through leader election (for example Raft) and replays the log.
- Messages that were in flight go back in line (see Clocks above) and are redelivered.
- **The old owner must not keep serving.** A node that was only cut off from the network still thinks it owns the queue. Each change of owner gets a higher term number, and followers refuse log writes from a lower term. The old owner can no longer get a write confirmed, so it can't confirm an enqueue or an ack, and it steps down.
- Producers retry their enqueue against the new owner. An idempotency key on enqueue (not built) would stop those retries from creating duplicates.
- A long poll that was open on the dead node fails, and the consumer reconnects.

**Latency target (p95 < 100 ms in a region).**
- Measured over HTTP on one machine (`bench/http_latency.py`: 8 producers and 8 consumers, 4,000 messages, connections kept open): across three runs, p95 was under 3 ms and p99 under 4 ms for enqueue, dequeue and ack, and the slowest call took about 10 ms.
- That is localhost. A real region adds network time, which I have not measured.
- A durable version adds a group-commit flush (a few ms) and one replication round trip within the region (about 1 ms, an estimate).
- Long-poll time is waiting, not latency, so it is left out.
- The listen backlog matters. With Python's default of 5 waiting connections, and clients that open a new connection for every call, about 1% of calls took 30 ms or more and a few took up to 2 s, all in connection setup. In the measurement that found this, a backlog of 128 removed the tail in 10 of 10 runs. The server now uses 128, and one run of the same kind of load on the final code had a slowest call of 8 ms.
- The stdlib HTTP server is still the weak spot. A production server would use an async or compiled HTTP or gRPC stack.

**Known limits of this version.**
- A client that hangs up less than 0.25 s before a message arrives can still be leased it. The message comes back after its visibility timeout, and that attempt counts, as with SQS long polling.
- The HTTP server uses one thread per open connection, so thousands of idle long polls mean thousands of threads.
- **A burst of timeouts is paid for by one call.** Timed-out messages are put back in line by the next call on that queue, which holds the queue's lock while it does so.
  - It costs a little over 1 microsecond per message, so it only shows when a very large number of leases run out together, for example when every consumer dies at once. Measured by `bench/measure.py`: about 120 ms for 100,000 messages and about 600 ms for 400,000.
  - It is one slow call, not a slower queue: each timeout is paid for once.
  - Spreading the work over several calls would bound the pause. But then a dequeue could serve a LOW message while a timed-out HIGH one was still waiting to go back, so I kept the exact rule. A production version would use a background sweeper and accept that small window.
- **A new earliest lease wakes every waiting consumer.** When nothing else is in flight, each dequeue wakes all the consumers that are long-polling on that queue, and all but one go back to sleep. It keeps the wake-up rule simple enough to check by reading, at a cost that grows with the number of waiters. A timer thread would remove it.
- **HTTP parsing is the standard library's, and it is lenient.** Before trusting it, the server refuses the request-splitting forms I know of: more than one `Content-Length`, a `Content-Length` that isn't plain digits, any `Transfer-Encoding`, a header line that doesn't parse, a folded header, and a lone CR in a header line. In production it should still sit behind a strict proxy, or use a hardened server.
- **A refused upload can still see a reset past 8 MiB or 2 s.** The server reads and discards a refused body so the client can read the answer, but only up to those caps.

## What I would add with more time

1. A durable write-ahead log (stage 2 above), behind the same `Queue` methods.
2. Extending a lease (a heartbeat for long jobs), batch dequeue, and moving dead letters back to the main queue (redrive). Dead letters already keep their whole record, so redrive is a small change (see Extending it).
3. Enqueue idempotency keys, delayed delivery, and per-queue delete and purge.
4. Optional starvation protection (weighted round-robin) if strict priority is not what is wanted, and a processing-time histogram (delivery to ack) for choosing the visibility timeout.
5. Authentication and per-tenant quotas, plus a faster server stack for high request rates.

## How I used AI

I used Claude Code throughout. AI wrote most of the code, so my effort went into keeping the work on the assignment and making the output checkable, not into prompting.

- **Keeping it on the assignment:**
  - I worked from the brief's own wording. Each operation it asks for is a row in the API table, each metric it names is a row in the metrics table under the brief's name for it, and each of the four hard cases it names has its own tests (see Testing).
  - Where the brief leaves a point open, the choice is not buried in the code. Each one is a numbered assumption above, tied to the one function that changes if the rule changes.
  - I asked about the two open points that could change the design. The answers were that strict priority is expected and that the dead-letter queue should be consumable. The first was already the rule. The second was not, so dead-letter workers were added to match it (assumptions 1 and 9).
  - What the brief does not ask for is not built. Lease extension, batch dequeue, replaying dead letters and durability are described under Extending it and Scaling, with where each would go, and left out of the code.
  - Before finishing, I checked the code and this README against the brief line by line.
- **Checking the code:**
  - a reference model that shares no code with the queue, run over 300 random seeds
  - planted bugs, to show the tests catch them (`tools/planted_bugs.py`)
  - concurrency tests with time limits, and the full suite run 50 times in a row
  - four AI reviews, two of them run in sessions separate from the one that built the code (`REVIEWS.md`)
  - every performance figure in this README measured on this code (`bench/measure.py`, `bench/http_latency.py`)
- **Where AI was wrong, and how it was caught:** two timing bugs passed every test, because a fake clock doesn't move inside a call. The two AI reviews run in separate sessions found both: a lease timed from before a slow cleanup, and a waiting consumer that slept past a lease deadline. Both are fixed, and both are now planted bugs the suite must catch.
