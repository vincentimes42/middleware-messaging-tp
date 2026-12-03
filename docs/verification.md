# Messaging — stack verification

The requests are in the **Bruno** collection of this repo (`bruno/`, one
folder per step, §3): the REST endpoint and the RabbitMQ **management API**.
The table `message` is read in **Adminer**. This file keeps what Bruno does
not do: start and stop the containers between two folders, the log lines,
the crash drill of Step 7.

> **Prerequisite:** TP1 is green and up on `http://localhost:8080`, with its
> Adminer on `http://localhost:8082`. The accounts `alice@test.org` (the
> seller), `bob@test.org` (the buyer) and `carol@test.org`
> (non-participant), password `secret123`, and alice's listing are created by
> the Bruno folder `Setup - accounts and listing`.

```bash
export TP1_DIR="/path/to/your-tp1-repo"        # the Spring Boot app repo
export MSG_DIR="/path/to/messaging-repo"       # this repo
```

## 1) Ports

| Host port | Service | Notes |
|---|---|---|
| `8080` | `listings-api` | TP1 (unchanged) |
| `5435` | `listings-postgres` | TP1 (unchanged) |
| `8082` | `listings-adminer` | TP1; the table `message` |
| `5673` | `rabbitmq` (AMQP) | internal `5672` |
| `15673` | `rabbitmq` (management) | internal `15672` — the UI and the management API used by Bruno |

## 2) Start

```bash
cd "$MSG_DIR" && docker compose up -d          # 1) the broker first
docker compose ps                               # rabbitmq healthy
cd "$TP1_DIR" && docker compose up -d --build   # 2) then the app (README §0 edits applied)
```

Then open the collection `bruno/` of this repo in Bruno, select the
environment `local`, and run the folder `Setup - accounts and listing`
(once per fresh database).

## 3) Bruno: one folder per step

A test name is a rule of the step's *Expected behavior*. Some requests wait
a few seconds before sending: the management counters are refreshed every
~5 s, and the consumer needs a moment.

| Step | Folder | Before / between |
|---|---|---|
| 1 | `Step 1 - Broker and app` | — |
| 2 | `Step 2 - Topology` | then §4 (durability), and the folder again |
| 3a | `Step 3a - Publish` | before Step 4 only (no consumer): `Main queue holds it` and `Peek the message` expect the message in the queue |
| 3b | `Step 3b - Read the thread` | after `Step 3a - Publish` (it sets `messageId`) |
| 4 | `Step 4 - Consume and reply` | then the log lines of §5 |
| 5 | `Step 5 - Poison to the DLQ` | then the log line of §5 |
| 6 | `Step 6 - Broker down`, `Step 6 - Broker back`, `Step 6 - Backlog survives a restart` | the shell steps of §6 |
| 7 (bonus) | `Step 7 - Duplicates (bonus)` | then the crash drill, §7 |
| 8a, 8b (bonus) | `Step 8a - Outbox PENDING (bonus)`, `Step 8b - Outbox drained (bonus)` | the shell steps of §8 |

- Every request authenticates as **bob** (the buyer) unless it says
  otherwise; the management API uses `listings` / `listings`.
- `Peek the message` (Step 3a) copies the wire body into the runtime
  variable `wireEnvelope`: the duplicate drills of Steps 4 and 7 re-publish
  exactly that body (otherwise they rebuild it from the thread).
- In the management UI (<http://localhost:15673>, `listings` / `listings`),
  the same objects are under *Exchanges* and *Queues and Streams*; *Get
  messages* on a queue shows a message, *Purge* empties it.

## 4) Step 2 — durability

```bash
(cd "$MSG_DIR" && docker compose restart rabbitmq)
until (cd "$MSG_DIR" && docker compose ps rabbitmq | grep -q healthy); do sleep 3; done
```

Then run `Step 2 - Topology` again: the same exchanges, queues and bindings.

## 5) Steps 4-5 — the log lines

After `Step 4 - Consume and reply` (the duplicate is skipped, with a
`log.warn` and no stack trace):

```bash
(cd "$TP1_DIR" && docker compose logs --since 2m listings-api | grep -E "skipping|duplicate|poison" | tail -5)
```

After `Step 5 - Poison to the DLQ` (no manual ack in `AUTO` mode):

```bash
(cd "$TP1_DIR" && docker compose logs --since 2m listings-api | grep -c "unknown delivery tag")   # 0
```

## 6) Step 6 — broker down, broker back, backlog

Rows 6.1 to 6.5:

1. Run `Step 6 - Broker back` once with the broker up (row 6.1: 202 SENT).
2. Stop the broker, then run `Step 6 - Broker down` (rows 6.2, 6.3, 6.4,
   6.7: 503 in a few seconds, no new row, reads and liveness 200, health 503):

   ```bash
   (cd "$MSG_DIR" && docker compose stop rabbitmq)
   ```

3. Start it, wait for `healthy`, then run `Step 6 - Broker back` (row 6.5,
   and no row left `SENT`):

   ```bash
   (cd "$MSG_DIR" && docker compose start rabbitmq)
   until (cd "$MSG_DIR" && docker compose ps rabbitmq | grep -q healthy); do sleep 3; done; sleep 10
   ```

Row 6.6 (a backlog survives the broker restart). With the consumer attached
the queue is always empty: the app is stopped while the messages wait. In
the folder `Step 6 - Backlog survives a restart`, send the requests one at a
time:

1. send `1 Bob asks - 202` and `2 Prepare two envelopes` (app up);
2. stop the app: `(cd "$TP1_DIR" && docker compose stop listings-api)`;
3. send `3 Publish backlog 1`, `4 Publish backlog 2`, `5 Main queue holds 2`;
4. restart the broker:

   ```bash
   (cd "$MSG_DIR" && docker compose stop rabbitmq && docker compose start rabbitmq)
   until (cd "$MSG_DIR" && docker compose ps rabbitmq | grep -q healthy); do sleep 3; done
   ```

5. send `6 Main queue after the broker restart` (still 2: durable queue);
6. start the app, wait ~30 s, send `7 Backlog delivered`:
   `(cd "$TP1_DIR" && docker compose start listings-api)`.

## 7) Step 7 (bonus) — crash drill

The duplicate drill is the folder `Step 7 - Duplicates (bonus)`. The crash
drill publishes a burst of valid envelopes while the API is killed: the
burst runs **during** a shell command, which Bruno cannot do, so this block
calls the management API with `curl` (exception of the editorial rule).

Read the ids of bob and alice in Adminer, table `app_user`, then:

```bash
FROM=2   # bob's id   (table app_user)
TO=1     # alice's id (table app_user)
LISTING=1  # alice's listing (runtime variable listingId in Bruno)
( for i in $(seq 1 300); do
    ENV=$(printf '{"messageId":"%s","listingId":%s,"fromUserId":%s,"toUserId":%s,"inReplyToMessageId":null,"body":"burst %s","sentAt":"%s"}' \
          "$(cat /proc/sys/kernel/random/uuid)" "$LISTING" "$FROM" "$TO" "$i" "$(date -u +%FT%TZ)")
    BODY=$(python3 -c 'import json,sys; print(json.dumps({"properties":{"delivery_mode":2},"routing_key":"listings.messages","payload":sys.argv[1],"payload_encoding":"string"}))' "$ENV")
    curl -fsS -o /dev/null -u listings:listings -X POST \
      "http://localhost:15673/api/exchanges/%2F/listings.direct/publish" -H 'Content-Type: application/json' -d "$BODY"
  done ) &
sleep 3; (cd "$TP1_DIR" && docker compose kill listings-api); wait
(cd "$TP1_DIR" && docker compose start listings-api); sleep 20

(cd "$TP1_DIR" && docker compose logs listings-api | grep -c "redelivered=true")   # >= 1 (else retry with a larger burst)
(cd "$TP1_DIR" && docker compose logs listings-api | grep -ciE "duplicate key")    # 0
```

Between the `kill` and the `start`, the management UI shows `ready > 0` on
`listings.messages`: the rest of the burst waits. Then in Adminer, *SQL
command*:

```sql
SELECT message_id FROM message GROUP BY message_id HAVING count(*) > 1;   -- 0 rows
```

## 8) Steps 8a-8b (bonus) — transactional outbox

1. Stop the broker, then run `Step 8a - Outbox PENDING (bonus)` (202
   PENDING, the row is PENDING, not in the broker; once Step 8b is done, the
   poller claims the row every few seconds, so Adminer may show `SENT` for
   an instant before it goes back to `PENDING`):

   ```bash
   (cd "$MSG_DIR" && docker compose stop rabbitmq)
   ```

2. Start it, wait ~15 s after `healthy`, then run
   `Step 8b - Outbox drained (bonus)`:

   ```bash
   (cd "$MSG_DIR" && docker compose start rabbitmq)
   until (cd "$MSG_DIR" && docker compose ps rabbitmq | grep -q healthy); do sleep 3; done; sleep 15
   ```

3. Adminer, table `message`, *Select data* sorted by `sent_at` descending:
   the rows of the PENDING phase are `DELIVERED`, with `sent_at` and
   `delivered_at` set (the full chain PENDING → SENT → DELIVERED in one
   table).

Optional, row 8.6: a second instance of the same image (same database, same
broker, poller every second), then PENDING rows drained by both.

```bash
docker run -d --name listings-api-2 --network middleware -p 8090:8080 \
  -e SPRING_DATASOURCE_URL=jdbc:postgresql://listings-postgres:5432/listings \
  -e SPRING_DATASOURCE_USERNAME=listings -e SPRING_DATASOURCE_PASSWORD=listings \
  -e RABBITMQ_HOST=rabbitmq -e RABBITMQ_PORT=5672 -e LISTINGS_MESSAGING_OUTBOX_INTERVAL_MS=1000 \
  listings-api:tp1
(cd "$MSG_DIR" && docker compose stop rabbitmq)
```

In Bruno, send `Step 8a - Outbox PENDING (bonus)` / `Bob asks - 202 PENDING`
**six** times, then:

```bash
T0=$(date -u +%FT%TZ)
(cd "$MSG_DIR" && docker compose start rabbitmq)
until (cd "$MSG_DIR" && docker compose ps rabbitmq | grep -q healthy); do sleep 3; done; sleep 15
echo "published: $( (cd "$TP1_DIR" && docker compose logs --since "$T0" listings-api; docker logs --since "$T0" listings-api-2 2>&1) | grep -ci "outbox.*publish")"   # 6 in total (adapt the grep to your log line)
docker rm -f listings-api-2
```

Adminer, *SQL command*: the duplicate query of §7 → 0 rows.

## 9) Stop

```bash
cd "$MSG_DIR" && docker compose down          # keep the broker volume
cd "$TP1_DIR" && docker compose down          # keep the Postgres data
# wipe: add -v
```

## 10) Common issues

| Symptom | Cause | Fix |
|---|---|---|
| app loops on `PRECONDITION_FAILED - invalid arg 'x-delivery-limit'` and does not start | main queue declared **classic** | declare it **quorum** (Step 2); delete the old queue in the UI first |
| `PRECONDITION_FAILED - inequivalent arg …` at startup | the queue already exists with other arguments | delete it in the UI (or `docker compose down -v` on the broker), restart the app |
| the same warn line thousands of times, `unacked` stuck at 1 | a plain exception is **requeued** forever (classic queue, no delivery limit) | throw `AmqpRejectAndDontRequeueException` for poison (Step 5); quorum queue + `x-delivery-limit` |
| `PRECONDITION_FAILED - unknown delivery tag` | manual `basicNack`/`basicAck` in `AUTO` acknowledge mode | remove the manual call (Step 5) |
| `500` with `AmqpIOException` when the broker is down | the `catch` names `AmqpConnectException` only | catch `AmqpException` (Step 6) |
| the first request after the broker stops hangs ~60 s | default connection timeout | `spring.rabbitmq.connection-timeout: 2s` (README §0) |
| `/actuator/health` is 503 while the broker is down | `rabbit` health indicator | expected; `/actuator/health/liveness` is the "app alive" probe |
| a `SENT` row that never became `DELIVERED` | the row was kept after a failed publish | delete it on `AmqpException` (Step 6) |
| `GET /api/queues?name=…` shows the wrong queue | that query does not filter | use `/api/queues/%2F/<name>` (the form of the collection) |
| `ACCESS_REFUSED` on connect | the stock `guest` account | use `listings`/`listings` |
| `401` on the management API | the request has no broker credentials | Basic `listings` / `listings` (environment `local`: `mqUser`, `mqPassword`) |
| a counter test fails, then passes when sent again | the management counters lag ~5-10 s | send the request again; the waits of the collection cover the usual case |
| second `spring:` key in `application.yml` | §0 block pasted as a new top-level key | put `rabbitmq:` under the existing `spring:` |
