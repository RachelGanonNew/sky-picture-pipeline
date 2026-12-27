# Sky Picture Pipeline

Simulated radar sensors stream binary detections over TCP. The **Resource Exchange
Manager (REM)** turns them into Tracks and publishes them to **NATS JetStream**. The
**Sky Picture Manager (SPM)** keeps the live sky picture in **Redis**.

```text
sensor-simulator ──TCP──► resource-exchange-manager ──JetStream──► sky-picture-manager ──► Redis
  (5 sensors)              (decode, publish)            TRACKS       (latest Track per target)
```

## How to run

Requirements: Docker with Compose v2. Nothing else; no manual steps.

```sh
docker compose up --build
```

This starts NATS, the REM, the simulator, Redis, the SPM and RedisInsight.

### Check that it works

**Phase 1: the TRACKS stream grows by about 500 messages per second.**

```sh
docker compose run --rm nats-box nats stream info TRACKS
# or, without the NATS CLI:
curl -s localhost:8222/jsz | grep '"messages"'
```

The stream keeps Tracks for 1 hour. After the first hour `Messages` therefore stays at about
1,800,000, because old Tracks leave as fast as new ones arrive. `Last Sequence` keeps growing by
about 500 per second.

The REM also logs its counters every 5 seconds:

```text
counters connections=5 frames=4835 dropped=0 detections=4785 heartbeats=50 decoded=4785
         decode_errors=0 published=4785 publish_failures=0 lost=0 detections_per_s=500 published_per_s=500
```

**Phase 2: Redis holds about 100 keys (5 sensors × 20 targets) that keep updating.**

```sh
docker compose exec redis redis-cli KEYS 'track:*'
docker compose exec redis redis-cli HGETALL track:1:1
docker compose exec redis redis-cli TTL track:1:1      # between 0 and 30
```

Or open RedisInsight at <http://localhost:5540>. It is already connected to the
`redis` service.

### Run without Docker

```sh
docker run -d -p 4222:4222 nats:2 -js
docker run -d -p 6379:6379 redis:7
cargo run --release -p resource-exchange-manager
cargo run --release -p sensor-simulator
cargo run --release -p sky-picture-manager
```

The defaults point at `127.0.0.1`, so no variables are needed locally.

### Configuration

All settings come from environment variables. `docker-compose.yml` sets them for Docker.

| Binary | Variable | Default | Meaning |
|---|---|---|---|
| REM | `LISTEN_ADDR` | `0.0.0.0:7000` | Where sensors connect |
| REM | `NATS_URL` | `nats://127.0.0.1:4222` | NATS server |
| REM | `WORKERS` | number of CPUs | Threads in the transform engine pool |
| simulator | `REM_ADDR` | `127.0.0.1:7000` | Where the REM listens |
| SPM | `NATS_URL` | `nats://127.0.0.1:4222` | NATS server |
| SPM | `REDIS_URL` | `redis://127.0.0.1:6379` | Redis server |
| all | `RUST_LOG` | `info` | Log level, e.g. `debug` |

### Development

```sh
cargo test --workspace
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
```

## How it works

### Layout (IDesign)

The code follows the IDesign method. Each crate has exactly one kind of responsibility:

* A **Manager** runs a use case. It wires the other parts together and holds no
  business logic.
* An **Engine** holds business logic and touches no external resource.
* An **Accessor** wraps one external resource (a TCP socket, NATS, Redis) and hides how
  it is reached.

Only managers call engines and accessors. Engines and accessors never call each other.

```text
crates/
  common/                           Track and its JSON: the shared contract
  utilities/                        Backoff, retry, logging, clock: technical helpers
  accessors/
    transport-accessor/             TCP server: frames in, CRC and magic checked
    messaging-accessor/             NATS JetStream: publish Tracks, consume Tracks
    sky-picture-accessor/           Redis: the sky picture hashes
  engines/
    transform-engine/               Detection payload bytes → Track, on a thread pool
  managers/
    resource-exchange-manager/      binary: TCP → engine → NATS
    sky-picture-manager/            binary: NATS → Redis
simulators/
  sensor-simulator/                 binary: 5 sensors, the client side of the protocol
```

**Difference from the assignment.** The assignment's example puts every crate directly under
`crates/`. Here they are grouped by their IDesign role, and the simulator is outside `crates/`
because it plays the sensors and is not part of the system. The crate names are the same, and
the Compose file points to the new Dockerfile paths.

| Assignment | Here |
|---|---|
| `crates/resource-exchange-manager` | `crates/managers/resource-exchange-manager` |
| `crates/sky-picture-manager` | `crates/managers/sky-picture-manager` |
| `crates/sensor-simulator` | `simulators/sensor-simulator` |
| `transport-accessor` | `crates/accessors/transport-accessor` |
| `transform-engine` | `crates/engines/transform-engine` |
| `common` | `crates/common` |
| not listed | `crates/accessors/messaging-accessor` (NATS) |
| not listed | `crates/accessors/sky-picture-accessor` (Redis) |
| not listed | `crates/utilities` (backoff, retry, logging, clock) |

The assignment lists no crate for NATS. Talking to NATS is resource access, so it lives
in its own accessor instead of in the REM, and Phase 2 reuses it for the consumer side.

### Wire protocol

Every frame is big-endian: an 8-byte header (`magic 0x5350`, `version 1`, `msg_type`,
`payload_len`), the payload (Detection 38 bytes, Heartbeat 10 bytes), and a CRC32 over
everything before it.

### Sensor simulator

The simulator runs one thread per sensor. Each sensor has 20 targets and sends 100
Detections per second (one every 10 ms, round-robin over its targets) plus a Heartbeat
every second.

* **Steady rate:** the send schedule adds the interval to the *planned* time, so small
  sleep errors do not add up. If the sensor falls more than 100 ms behind (for example
  under back-pressure), it skips ahead instead of sending a burst.
* **Reconnects:** a lost connection is retried with exponential backoff (100 ms doubling
  to 5 s). DNS is resolved on every attempt, so a restarted REM container is found again.
* **No stuck writes:** a 5 s write timeout keeps a REM that stops reading from blocking
  the sensor forever.

### Resource Exchange Manager

```text
            ┌───────── transport-accessor ─────────┐
sensors ──► │ acceptor ─► 1 thread per connection  │
            └──────────────────┬───────────────────┘
                     frames (bounded 1024)
                               ▼
              dispatcher (REM): Detection → engine, Heartbeat → counted
                               │ detections (bounded 1024)
                               ▼
            ┌──── transform-engine: N worker threads ────┐
            │      decode_detection(payload, received_at)│
            └──────────────────┬─────────────────────────┘
                     tracks (bounded 1024)
                               ▼
            ┌─── messaging-accessor: publisher thread (tokio inside) ───┐
            │  publish to tracks.<sensor_id>, wait for each ack          │
            └────────────────────────────────────────────────────────────┘
```

* **Transport accessor.**
  * **Threads:** one thread accepts connections, and each connection gets its own
    thread, so a broken client only ever affects itself.
  * **Reading:** every connection reuses one 8 KB read buffer and one `FrameDecoder`.
    Bytes that do not form a whole frame yet stay in the decoder until the rest arrives,
    which handles both partial and coalesced frames.
  * **Bad frames:** a bad CRC or an unknown message type drops only that frame. A bad
    magic, a bad version or a `payload_len` over 65,536 closes the connection, because
    the stream can no longer be cut into frames. The length is checked from the header
    alone, before any memory is allocated for the payload.
  * **Idle connections:** a connection with no valid frame for 10 s is closed.
    Heartbeats count as valid frames, so idle sensors stay connected.
  * **Receive time:** `received_at_us` is stamped the moment the bytes are read, so the
    time a frame waits in the queues is not part of it.
* **Dispatcher.** It routes frames by type and is part of the manager. The accessor does
  not know about the engine, and the engine does not know about frames.
* **Transform engine.** A `std::thread` pool shares one crossbeam MPMC channel, so
  whichever worker is free takes the next payload. Each worker decodes 38 bytes into a
  `Track` and rejects wrong lengths and non-finite numbers. JSON has no NaN, so a NaN
  would become `null`, which the consumer could not read back.
* **Publisher.**
  * **Async inside a threaded program:** `async-nats` is async and the rest of the REM
    uses threads. The publisher hides this: one normal thread takes Tracks from the
    channel and calls `block_on` to wait for each publish.
  * **One at a time:** it sends one Track, waits for its ack, then takes the next one.
  * **Retries:** a Track whose ack failed is sent again with backoff until it is stored.
  * **No duplicates:** each message carries a `Nats-Msg-Id`
    (`sensor-seq-timestamp`), so a retry that reaches JetStream twice is stored once.
* **Counters.** Each component owns its counters as `AtomicU64`s. The REM's reporter
  thread reads them every 5 s and logs one line.

#### Back-pressure

Every channel is bounded. If NATS slows down, the publisher stops taking Tracks, then
the tracks queue fills and the workers block. After that the detections queue fills and
the dispatcher blocks, then the frames queue fills and the connection threads stop
reading. Finally TCP's receive window fills and the simulator's writes block. Nothing
grows without limit, and nothing is dropped silently.

#### Shutdown

On SIGTERM (or Ctrl-C) a shared `AtomicBool` is set, and the stages then stop in
pipeline order:

1. The acceptor and the connection threads notice the flag within 200 ms and exit,
   dropping their channel senders.
2. The dispatcher's loop ends once its queue is empty and the senders are gone, and it
   drops its own sender.
3. The same happens to the workers, and then to the publisher, which publishes what
   was already queued before it exits.

Because the channel ends are moved into the stages and `Pipeline` keeps none, closing one
stage is what stops the next, and everything already received is still published.
`Pipeline::stop` joins every thread in that order.

A std thread cannot be joined with a timeout, so a watchdog thread exits the process if
shutdown ever takes longer than 5 s. If NATS is unreachable, the publisher gives up after
one failed Track and counts the rest as `lost`, so the threads still join in time. In
testing, shutdown took about 0.2 s, and 1.4 s with NATS down. In the normal case
`detections == published` in the final counters.

#### NATS restarts

The `async-nats` client reconnects by itself. Publishes that failed while NATS was down
are retried with backoff, so the REM does not need to be restarted. If NATS comes back
without its data, publishing fails with "stream not found", and the publisher creates
the stream again. Compose keeps the JetStream data in a volume. In testing, NATS was stopped
for 20 s and the REM continued on its own and lost nothing (`lost=0`).

### Sky Picture Manager

* **Durable consumer.** A durable pull consumer named `sky-picture-manager` on `TRACKS`.
  Durable means JetStream remembers which messages were acked, so after a restart of the
  SPM it continues where it stopped. On first creation it starts from new messages,
  because older Tracks would expire from the picture at once anyway.
* **Track processor** (`processor.rs`). One async loop: fetch up to 200 messages (waiting at most 1 s), write
  each Track, then ack that message. A message is acked **only after** its write
  succeeded.
* **The Redis write.** For each Track:
  * It reads the stored `timestamp_us` and does nothing if the stored Track is newer.
  * Otherwise it writes all fields with `HSET` and sets the 30 s TTL with `EXPIRE`, in one
    `MULTI`/`EXEC`, so a Track is never stored without its TTL.

  So a redelivered or reordered old message cannot replace a newer one. "Newer" means the
  time the sensor measured the Track, not the order of arrival. The check and the write are
  two steps, which is safe because the SPM is the only writer and handles one Track at a
  time.
* **Redis restarts.** A failed Redis write gives the rest of the batch back with a NAK,
  so it is delivered again after 1 s. The SPM then waits with backoff.
  `redis::aio::ConnectionManager` reconnects by itself.
* **NATS restarts.** A failed fetch makes the SPM create the stream and consumer again
  if they are gone, then retry with backoff.
* **Unreadable messages** are rejected with `Term`, so they are never delivered again.

In testing, Redis held exactly 100 keys at 500 writes/s, each with a TTL. After a 3 s restart
of Redis or of NATS, the SPM reconnected, caught up on its own and still held 100 keys. The
`stale` counter showed redelivered old messages being ignored.

### Bonus

RedisInsight is included in the Compose file as a viewer for the sky picture, at
<http://localhost:5540>.

## Design decisions

| Decision | Why |
|---|---|
| `std::thread` + crossbeam channels in the REM, tokio only inside the NATS accessor | The assignment asks for a thread pool. Keeping async in one accessor keeps the rest simple to follow. |
| crossbeam instead of `std::sync::mpsc` | The worker pool needs many receivers on one channel (MPMC); `std::mpsc` would need an `Arc<Mutex<Receiver>>`. |
| Thread per TCP connection | Five sensors. It is the clearest way to make one client unable to block another. |
| Each component owns its counters | The accessors do not depend on the manager. The manager only reads `snapshot()`. |
| Heartbeats stop at the REM | They only prove a sensor is alive. The transport accessor uses them for the idle timeout and the REM counts them. |
| Close the connection on a bad *version* too | Like a bad magic, we cannot know the frame layout, so the next frame cannot be found. |
| Idle timer counts only complete valid frames | A client trickling bytes that never form a frame is closed too. |
| Publish one Track, wait for its ack, then the next | The simplest way to confirm every Track. It reached about 9,800/s against a local NATS; 500/s are needed. |
| `Nats-Msg-Id` = `sensor_id-seq-timestamp_us` | Retries are not stored twice. The timestamp keeps IDs unique when the simulator restarts and `seq` starts from 0 again. |
| Stream `max_age` 1 h | Old Tracks are useless for a live picture, and the stream would otherwise grow forever. |
| Newer-than check in the SPM | There is one SPM and it handles one Track at a time, so nothing can write between the check and the write. |
| SPM is a single async loop, not a thread pool | Its work is waiting on I/O (fetch, Redis, ack). One ordered loop makes "ack only after write" obvious. |
| Config from environment variables with local defaults | Compose sets them per environment, and `cargo run` works with no setup. |
| `unsafe_code = "forbid"` and `unwrap_used` / `expect_used` as warnings (so errors under `-D warnings`) for the whole workspace | Errors are handled as `Result`. Tests may unwrap (`clippy.toml`). |

## Known limitations

* **A crash can lose a few seconds of Tracks.** The REM holds up to about 3,100 Tracks in
  memory (three queues of 1,024). A crash or `SIGKILL` loses them,
  while a normal shutdown publishes them. Sensors do not resend, so there is no way to
  recover them.
* **Tracks can be lost at shutdown.** If NATS is unreachable when the REM is asked to
  stop, the unpublished Tracks are given up (counted as `lost`) so that shutdown stays
  within 5 s.
* **Per-sensor order is not kept** through the worker pool. The SPM does not depend on
  it, because it compares sensor timestamps.
* **The SPM trusts sensor clocks.** "Older" is decided by `timestamp_us` from the
  sensor, so a sensor with a wrong clock only affects its own keys.
* **Thread per connection** suits tens of sensors, not thousands. That would need async
  I/O or a thread-pooled reactor.
* **Bad frames are logged one by one.** A client sending many frames with a bad CRC
  produces one warning each. Rate limiting would be the next step.
* **No security:** no TLS or authentication on the sensor port, NATS or Redis.
* **No automated tests against NATS or Redis.** Those paths were tested with a script that runs
  the real binaries with a real NATS and Redis: outages, SIGTERM, and 10 minutes at 500/s, where
  the REM stayed at about 7 MB. With Docker Compose on Windows, a restart of NATS, a restart of
  Redis and a clean stop of the REM were tested too, with `lost=0`. Unit and loopback tests cover
  the protocol, the server, the engine and the encoding.
* **One SPM.** The assignment asks for one, and the newer-than check relies on it being the
  only writer to Redis.
* **A slow link to NATS limits the REM.** One Track waits for one ack, so 500/s needs an ack
  within 2 ms. That holds on one machine; a remote NATS would need several Tracks in flight.
* **The SPM writes one Track at a time.** At 500/s this is far from its limit, but much
  higher rates would need pipelined or concurrent Redis writes.
* **The RedisInsight image is large** (about 400 MB). On a slow connection, pull it
  once beforehand with `docker pull redis/redisinsight:latest`.
* **The Docker builds copy the whole workspace,** so any change triggers a rebuild of
  the binary. BuildKit cache mounts keep the dependencies from being rebuilt.

## How AI tools were used

I come from C# and was new to Rust, so I used Claude as a pair programmer: to learn the language
and to write code with me. The design decisions are mine.

* **Design first.** I chose the IDesign structure (Managers, Engines, Accessors) and decided what
  each part is responsible for.
* **Feature by feature.** After each feature I questioned the code before moving on: why threads
  here and async there, what happens when NATS or Redis restarts, why this channel, who owns this
  value.
* **I changed what I did not agree with.** For example, I took Redis fields directly from the
  Track instead of listing them by hand, removed a Lua script that one SPM does not need, split
  large files by responsibility, and asked for simpler code where a solution was more than the
  assignment needs.
* **Quality.** I asked for Rust conventions, meaningful names, no hard-coded values and no hidden
  errors, and ran the full system with Docker on my own computer, including NATS and Redis
  restarts.
