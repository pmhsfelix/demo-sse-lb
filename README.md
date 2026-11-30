# SSE chat behind a load balancer

A single-room chat that shows how to run **Server-Sent Events** on several nodes behind a load balancer.

```
             ┌──────────── nginx (chat-lb, :8080) ────────────┐
 browsers ──►│ least_conn, proxy_buffering off, 1h read timeout│
             └───────────┬───────────────────────┬────────────┘
                         ▼                       ▼
              node-a (:8081 direct)    node-b (:8082 direct)
              thousands of SSE clients each, fanned out in memory
                         │  one LISTEN connection per node  │
                         └──────────► Postgres ◄────────────┘
                              chat_message table + NOTIFY
```

| Piece | Name in logs / headers |
|---|---|
| Load balancer | container `chat-lb`, `[nginx] ... upstream=... node=...` lines, `X-Load-Balancer: nginx` |
| Chat nodes | containers `chat-node-a` / `chat-node-b`, `[node-a]` on every log line, `X-Served-By: node-a`, `node` in the `hello` event, `viaNode` on each message |
| SSE clients | ids such as `node-a#42`, used as the virtual thread name (`sse-node-a#42`) and in the logs |
| Pub/sub | container `chat-postgres`, channel `chat_messages`, table `chat_message`, thread `pg-listener` |

The schema lives in `postgres/01-schema.sql` and is baked into the `demo-sse-chat-postgres` image (`postgres/Dockerfile`).
The image entrypoint runs it on first start with an empty data directory; the nodes run no DDL.
To start over with an empty database: `docker compose down -v && docker compose up -d`.
(`-v` removes the anonymous data volume declared by the postgres image; without it the old data survives a container
recreate, and the schema script, which only runs on an empty data directory, is skipped.)

## Running it

```bash
docker compose up --build
```

```bash
# an SSE stream (run a few: watch them land on different nodes)
curl -N 'http://localhost:8080/api/events?user=alice'

# post a message (any node can take it; every client on every node gets it)
curl -XPOST localhost:8080/api/messages -H 'content-type: application/json' \
     -d '{"user":"bob","text":"hello room"}'

# resume after message 10, as a browser does on reconnect
curl -N localhost:8080/api/events -H 'Last-Event-ID: 10'

curl localhost:8080/api/status            # via the LB (alternates nodes)
curl localhost:8081/api/status            # node-a directly
docker compose exec postgres psql -U chat -c 'select * from chat_message order by id desc limit 5'
```

Failover: `docker compose stop node-b`. The node closes its streams right away, the clients
reconnect through nginx to node-a with `Last-Event-ID`, and node-a replays what they missed.

## API

| | |
|---|---|
| `GET /api/events?user=&lastEventId=` | SSE stream. Events: `hello` (node, clientId, …), `message` (`id:` = message id), heartbeat comments every 15s. Honours `Last-Event-ID`. |
| `POST /api/messages` `{"user","text"}` | 201 with the stored message |
| `GET /api/messages?after=&limit=` | history as JSON |
| `GET /api/status` | node, connected clients, last message id, counters |

## How it works

**Server (`server/`)**: Spring Boot 4 with Web MVC as the only Spring starter; JDBI + HikariCP + pgjdbc for Postgres; Kotlin, virtual threads, JDK 25 in the image.

- `backend/ChatBackend`: the pub/sub abstraction (`publish`, `readAfter`, `latest`, `subscribe(afterId)`).
  The contract: ids are strictly increasing in visibility order, and a subscription delivers every message
  exactly once, in order. That contract is what lets a client resume on *any* node.
- `backend/postgres/PostgresChatBackend`: each publish runs as one transaction:
  `pg_advisory_xact_lock` → `INSERT ... RETURNING` → `pg_notify`. The advisory lock (see [below](#why-pg_advisory_xact_lock)) makes ids
  commit in order (otherwise #11 could commit before #10 and "after #10" would skip it).
  The subscriber holds one dedicated connection, `LISTEN`s on a virtual thread, and treats notifications
  only as a wake-up: it always reads `id > lastDelivered`, which also covers missed notifications and reconnects.
  It polls every 5s as a safety net.
- `sse/SseConnection`: one connected client. It privately owns its `SseEmitter` (the servlet thread is released
  immediately), a bounded queue, and a virtual thread that writes to it, so a slow client blocks only itself.
  Its interface is `open` / `offer` / `heartbeat` / `close`; it reports back through a small `Listener`.
- `sse/ChatHub`: the per-node fan-out and everything node-wide: the connection registry, the replay source,
  heartbeats and counters. A client whose queue overflows is disconnected and resumes via `Last-Event-ID`.
  - Replay comes from an in-memory window of recent messages (`RecentMessages`), so a reconnect storm after a node dies doesn't hit the database. Older gaps fall back to the backend.
  - Each connection has a max age (10m + jitter), so clients spread out again after a node comes back. Without it, everyone stays on the node that survived.
  - Heartbeats every 15s keep proxies from timing out and expose dead TCP connections.
  - `retry:` is jittered too.
- On shutdown, the hub closes all streams *before* Tomcat's graceful shutdown, so clients move to another node at once.

**nginx (`nginx/nginx.conf`)**:
- `proxy_buffering off` is the essential SSE setting.
- `least_conn` suits long-lived connections.
- `proxy_read_timeout` is long, and HTTP/1.1 keeps upstream connections alive.
- `proxy_next_upstream` handles a node that is down.
- Docker DNS re-resolves node addresses, so restarts work.
- Note: nginx writes an SSE request's access log line only when the stream ends.

**Capacity**: Tomcat `max-connections: 20000`, `nofile` ulimits raised on nodes and nginx,
`worker_connections 32768` (each SSE client uses two nginx connections).

## Why `pg_advisory_xact_lock`

`PostgresChatBackend.publish` starts its transaction with `select 1 from pg_advisory_xact_lock(?)`.
Without it, readers that ask for "messages after id X" can skip messages for good.

### The problem: id order is not commit order

`bigserial` ids come from a sequence. `nextval()` hands out a value when the `INSERT` runs, not when the
transaction commits, and sequences are not transactional. With two publishers running at once:

```
time   publisher P1                    publisher P2                  subscriber on node-a
 t1    BEGIN; INSERT  -> gets id 10
 t2                                    BEGIN; INSERT  -> gets id 11
 t3                                    NOTIFY; COMMIT  (11 visible)
 t4                                                                  select ... where id > 9
                                                                     -> sees 11 only (10 not committed)
                                                                     lastDelivered = 11
 t5    NOTIFY; COMMIT  (10 visible)
 t6                                                                  select ... where id > 11
                                                                     -> nothing; message 10 is never delivered
```

The same gap affects every reader built on the "after id X" contract:

- **Node subscribers** (`id > lastDelivered`) would silently drop message 10 on every node that read between t3 and t5.
- **Clients resuming with `Last-Event-ID: 11`** would never get 10, from memory or from the database.
- **Per-client de-duplication** (`id <= lastSentId` is skipped) would throw 10 away even if it arrived later.

Notifications don't help. They arrive in commit order (11 then 10), but the subscriber only uses them as a wake-up and reads by id.

### The fix: serialize publishers around id allocation

Each publish transaction runs:

```sql
BEGIN;
SELECT 1 FROM pg_advisory_xact_lock(:key);  -- wait for any other publisher to finish
INSERT INTO chat_message ... RETURNING ...; -- nextval() happens while holding the lock
SELECT 1 FROM pg_notify('chat_messages', :id);
COMMIT;                                     -- lock released only after the commit is visible
```

Only one transaction at a time can be between "get an id" and "commit". So id N+1 cannot be allocated before
id N is committed (or rolled back), and **id order equals visibility order**. That is the guarantee the
`ChatBackend` interface asks for.

Details that matter:

- **Transaction-scoped (`_xact_`), not session-scoped.** It is released on `COMMIT` or `ROLLBACK`, including when the
  code throws. A session lock (`pg_advisory_lock`) would have to be released by hand, and on a pooled connection a
  forgotten unlock leaks to the next borrower.
- **Taken before the `INSERT`.** Taking it after `nextval()` would not help, because the ids would already be out of order.
- **Released after the commit is visible.** Postgres releases a transaction's locks after it marks it committed, so the next publisher's id is always allocated after the previous row is visible.
- **Rollbacks leave gaps (e.g. 10, 12), and that is fine.** Readers only need "no smaller id appears later", not consecutive ids.
  `RecentMessages.after` falls back to the database when it can't prove its window is complete.
- **The key** (`PUBLISH_LOCK_KEY`) is an arbitrary 64-bit constant. Advisory locks share one key space per database,
  so it just must not collide with other advisory locks used against the same database.
- **`select 1 from ...`** is used because `pg_advisory_xact_lock` and `pg_notify` return `void`, which JDBC can't
  map to a value.

### Cost

Publishes are serialized: throughput is roughly 1 / (time a publish transaction holds the lock). That's a round trip or two
plus the commit, typically allowing hundreds to a few thousand messages per second. In practice this costs little extra:
transactions that `NOTIFY` already serialize on a global lock while they commit. Reads, SSE fan-out and replay
are not affected.

### Alternatives considered

- **No lock, re-read a trailing window** (e.g. always re-query the last N ids or the last few seconds) and de-duplicate.
  This works most of the time, but has no hard bound: a slow transaction can commit after the window has passed.
- **Visibility-based watermark**: only deliver ids below the oldest in-flight transaction (`pg_snapshot_xmin`).
  It is correct and doesn't serialize writers, but it is more complex and adds latency. Kept out of the demo.
- **Single writer** (one process allocates ids): this means coordinating which node is the writer.
- **Redis**: `INCR` + `XADD` inside one Lua script is atomic, so a Redis backend gets this ordering for free.

## Load scenario (JUnit)

`server/src/test/kotlin/demo/chat/SseLoadScenarioTest.kt` runs against the running stack:

1. connects N clients;
2. checks they are spread across both nodes;
3. POSTs messages and checks every client gets every message exactly once, in order (and reports latency);
4. disconnects 10% of the clients, posts more, reconnects them with `Last-Event-ID` (about half land on the other node), and checks nothing was lost.

```bash
cd server
./gradlew loadTest                         # 2000 clients
./gradlew loadTest -Dchat.clients=5000 -Dchat.messages=100 -Dchat.baseUrl=http://localhost:8080
```

It is tagged `load` and excluded from `./gradlew test`. On macOS a single JVM is limited to about 10k sockets.

## Production notes on the pub/sub choice

- **Postgres LISTEN/NOTIFY** is fine at moderate rates (hundreds of messages/s), and keeps storage and notification in one transaction with no extra system. Its limits:
  - NOTIFY takes a global lock at commit;
  - the LISTEN connection must be a real session, so it can't go through PgBouncer in transaction mode;
  - it runs on the primary only.
- **Redis Streams** (`XADD`/`XREAD BLOCK`) is the natural next backend: fast fan-out with replay by id and memory bounded by `MAXLEN`. It can implement `ChatBackend` as is, for example with a Lua script that `INCR`s a sequence and `XADD`s with the explicit id `<seq>-0`. A common setup keeps Postgres as the permanent record and uses Redis for fan-out.
- **Plain Redis Pub/Sub** is fire-and-forget. It has no replay, so it doesn't meet the `Last-Event-ID` requirement on its own.
- At larger scale, use a dedicated broker such as NATS JetStream or Kafka. The architecture stays the same: one subscription per node, fan-out in memory.
