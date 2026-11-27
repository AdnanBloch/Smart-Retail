# Assistant and the event pipeline

Part A is the GenAI layer: indexing, search, chat, bulk generation. Part B is
the event pipeline every service shares: outbox, relay, Avro, schemas. Index:
[README.md](README.md). Design: [RFC 0009](../rfcs/0009-assistant-service.md),
[RFC 0001](../rfcs/0001-platform-and-shared-infrastructure.md).

## A. Assistant

### A1. Indexing a product (`indexer-worker`, group `assistant-indexer`)

1. Handlers by event name in
   [`build`](../../services/assistant/app/v1/search/consumers/worker.py#L40 "find: def build("):
   `catalog.product.published` and `.updated` → index, `.unpublished` → remove.
2. [`index_payload`](../../services/assistant/app/v1/search/indexing_repo.py#L86 "find: async def index_payload("):
   lock the product's `index_state`, **skip an older version** (AST-3), a
   non-published status means remove (AST-5), split into chunks.
3. Embeddings through a cache keyed by `sha256(model, text)`
   ([`get_or_embed`](../../services/assistant/app/v1/search/cache_repo.py#L59 "find: async def get_or_embed(")):
   only cache misses call the provider, so an unchanged reindex costs nothing (AST-D7).
4. Upsert `product_chunks` (pgvector), save the source document, commit with
   the dedupe row; then the offset.

The indexer **never calls catalog**: it indexes from the event payload. Price
and stock are never embedded; they are read live at answer time (AST-D11).

### A2. Search `POST /api/v1/search/semantic`

[`SearchRepo.search`](../../services/assistant/app/v1/search/repo.py#L204 "find: async def search("):
embed the query (cached), a pgvector cosine query **and** a full-text query,
fused with reciprocal rank fusion, grouped by product. Then hydrate live price
and stock from catalog and inventory. A product catalog now returns 404 for
is de-indexed on the spot. Embedding provider down → keyword-only results,
marked `degraded="keyword_only"`.

### A3. A chat turn `POST /api/v1/assistant/chat` (SSE)

1. [`prepare_turn`](../../services/assistant/app/v1/chat/routes.py#L57 "find: async def prepare_turn("):
   length check, prompt-injection check (422), daily token budget (429 before
   any stream opens).
2. [`ChatTurn.run`](../../services/assistant/app/v1/chat/agent/turn.py#L140 "find: async def run("):
   a LangGraph graph **plans** ([`build_graph`](../../services/assistant/app/v1/chat/agent/graph.py#L237 "find: def build_graph(")):
   guard → classify (rules first, LLM second) → retrieve / compare / follow-up
   → hydrate live price and stock → assemble a fenced, trimmed context.
3. The answer is **streamed outside the graph**, so a disconnect cancels the
   provider stream directly (AST-D38). Stock is looked up by the `hydrate`
   node, not by LLM tool calling (rejected in AST-D14: non-deterministic and a
   wider injection surface).
4. [`persist_turn`](../../services/assistant/app/v1/chat/repo.py#L144 "find: async def persist_turn("):
   both messages, the budget charge and the outbox row `assistant.interaction`
   in **one** transaction (AST-D34).

**Where Ctrl-click stops: providers.** `LLMProvider` and `EmbeddingProvider`
are Protocols. The real ones are chosen from env at start-up:
[`build_llm`](../../services/assistant/app/core/clients/llm.py#L303 "find: def build_llm(") (`LLM_PROVIDER`:
`scripted` by default, or Anthropic) and
[`build_embeddings`](../../services/assistant/app/v1/search/clients/embeddings.py#L155 "find: def build_embeddings(")
(`EMBEDDING_PROVIDER`: `hashing` by default, or Voyage). Fakes by default so
no test calls a network or costs money (AST-D12).

### A4. Bulk content generation (merchant)

`POST /api/v1/assistant/generate/bulk` with an `Idempotency-Key`: check budget
and ownership, snapshot the products, commit the job, then enqueue
`smartretail.assistant.generate_bulk_content` by name to queue
`assistant.bulk`. The worker
([`run_bulk_job`](../../services/assistant/app/v1/generations/bulk_repo.py#L138 "find: async def run_bulk_job("))
generates per item with 3 tries, one transaction per item (generation row,
budget charge, outbox row).

### A5. Failure cases

| Case | What happens |
| --- | --- |
| LLM down before the first token | A templated answer from the retrieved products, `finish_reason=error`. |
| LLM fails mid-stream | SSE `error` event, the partial answer is kept. |
| Embedding provider down | Search keyword-only; the indexer waits and retries (never DLQ). |
| Budget spent | 429 with `Retry-After` before streaming. Check-then-charge can overshoot by one request (accepted, AST-D34). |

## B. The event pipeline

### B1. Writing an event

[`write_outbox`](../../common/smartretail_common/outbox.py#L100 "find: def write_outbox(") adds a
row in the caller's transaction and **validates it against the Avro schema
right there** (PLT-4): a bad payload rolls back with the business change
instead of becoming a poison row later.

### B2. Relaying it (`outbox-relay`)

One process, one loop per producing database
([`run_once`](../../common/smartretail_common/events/relay.py#L98 "find: async def run_once(")):

1. Leader election per database with a session advisory lock
   ([`_try_lock`](../../common/smartretail_common/events/relay.py#L262 "find: async def _try_lock(")).
   Other replicas wait as hot standbys. **Why:** `SKIP LOCKED` alone would let
   two relays publish one order's rows out of order (PLT-2, C3).
2. `SELECT … WHERE published_at IS NULL ORDER BY id LIMIT n FOR UPDATE SKIP LOCKED`.
3. Encode: envelope + payload as Avro, prefixed by magic byte `0` and the
   4-byte schema id ([`AvroCodec.encode`](../../common/smartretail_common/events/serde.py#L104 "find: async def encode(")).
4. Produce with **key = `aggregate_id`**, flush, and set `published_at` **only
   for rows Kafka acknowledged**, then commit.
5. A row that cannot be serialised **holds its aggregate** (60 s) instead of
   blocking the table (PLT-4). Published rows are deleted after 7 days (PLT-18).

Crash between produce and commit → the rows are produced again → consumers
drop the duplicates by `event_id`. At-least-once (C4).

### B3. Schemas

`make topics` creates every topic and its `.dlq` from
[`catalogue.json`](../../common/smartretail_common/events/catalogue.json#L3 "find: \"prefix\""),
sets `BACKWARD` compatibility and registers each schema.
`make schemas-check` (and CI) fails when a changed schema is not
backward-compatible, so the break is caught at build time, not in a consumer
(C5, ARC-D13). Consumers decode with the writer's schema resolved against
theirs, so older and newer compatible writers both work.

Why one topic per event type, and why that is not one consumer per topic:
[messaging-and-consistency.md §1.1](../messaging-and-consistency.md#11-why-one-topic-per-event-type).

## C. Known gaps found while writing this (verify before quoting)

These are real in the code today. A reviewer who finds one first is worse
than you naming it with the fix.

| Gap | Where | Effect | Fix to propose |
| --- | --- | --- | --- |
| Bulk job enqueue is fire-once | [`generate_bulk`](../../services/assistant/app/v1/generations/routes.py#L233 "find: request.app.state.enqueue(GENERATE_BULK") | If `send_task` fails after the job commits, the job stays `queued` forever; a retry with the same key replays it without enqueuing. | A Beat sweep that re-enqueues old `queued` jobs, as notification does (NTF-6). |
| Catalogue `key` is documentation only | [relay key](../../common/smartretail_common/events/relay.py#L137 "find: key=str(row.aggregate_id)") | The relay always keys by `aggregate_id`; the catalogue's `key` column is never read. `assistant.interaction` says `conversation_id`, but generations use `generation_id`. | Check `spec.key` against the payload in `write_outbox`, or remove the column. |

Fixed on 2026-11-13 (no longer gaps, say so if asked):

- **Unregistered schema** now holds only that aggregate, like a poison row
  ([relay `except`](../../common/smartretail_common/events/relay.py#L128 "find: except (SerializationError, UnknownEvent, SchemaNotRegistered)")).
- **A long backlog of one held aggregate** used to fill every batch and starve
  the rest of that database; held aggregates are now left out of the SELECT.
- **Lost leadership**: the leader re-checks its advisory lock before each
  batch and stops if the lock connection died
  ([`_still_leader`](../../common/smartretail_common/events/relay.py#L272 "find: async def _still_leader(")).
- **Two copies of a bulk job** no longer fail on the unique index: the item is
  re-checked under the job lock.

## D. Try it

Order lab → **Flows → Assistant**: semantic search, one chat turn, then trace
the chat request to see the `assistant.interaction` outbox row and its Kafka
message. **Failure lab → Relay down** stops `outbox-relay`: orders still
complete, outbox rows wait, nothing reaches Kafka, then the backlog drains in
order. Tables: `assistant_db.product_chunks`, `index_state`, `token_budgets`,
`outbox`.

## E. Likely questions

| Question | Answer |
| --- | --- |
| Why no LLM tool call for stock? | Deterministic hydration node; tool calling rejected (AST-D14). |
| Can a budget charge exist without its event? | No: same transaction (AST-D34). |
| What stops two relays reordering one order's events? | One leader per database by advisory lock (PLT-2). |
| Why validate in `write_outbox`? | A bad payload fails with the business change, never as a poison row (PLT-4). |
| What if Kafka is down? | Rows wait in the outbox; checkout is unaffected; the relay backs off and drains later. |
