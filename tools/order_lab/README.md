# Review lab (order lab)

A page for preparing and running a review of **any flow**: what to say, what
the reviewer is likely to ask, a button or command for every failure case,
and links into Temporal UI, Kafka UI, Adminer and RabbitMQ. It started as a
shop with a tracer that shows everything one order did: the idempotency claim, the database rows, every Temporal activity with
its retries, the outbox rows and the Kafka messages, and which consumer
groups have read them. Each step links to its code (opens VS Code at the line)
and to [docs/order-flow-walkthrough.md](../../docs/order-flow-walkthrough.md).

A local tool for demos and review preparation. Never deployed.

```bash
make up migrate seed   # once
make lab               # http://localhost:8095, plus Kafka UI :8090 and Adminer :8091
make lab-down          # stop the three devtools containers
```

## What it can show

- **Idempotency:** retry with the same key, a lost response, a double click,
  a burst of five, the same key with another body, a new key for the same
  cart, no key. The claim row in `idempotency_keys` is shown after each call.
- **Every saga branch** the provider fakes reach: happy path, declined card,
  flaky provider, payment timeout, rejected address, carrier timeout, refund
  that keeps failing, insufficient stock, cancel during the charge, cancel
  too late.
- **Per order:** a numbered step list (request path, saga, events), the raw
  rows, the Temporal history and the Kafka messages.
- **Kafka, all topics:** every retained message, decoded, with consumer-group
  progress.

## Tabs

| Tab | Use it for |
| --- | --- |
| Review & failure lab | Pick a flow: "say this" lines, likely questions, debug screens, and every failure case (a **Run it** button, or commands to copy that break and restore a container) |
| Order trace | One order, step by step, with code links |
| Request trace | Any request in the HTTP log: its workflows, outbox rows in every database, Kafka messages, and the consumers that processed them, by correlation id |
| HTTP log | Every call, with headers; **Trace** on each |
| Kafka (all topics) | Every retained message, decoded, with consumer-group progress |
| Temporal (all) | Recent workflows of every type |
| Guide | The walkthroughs under `docs/walkthroughs/` and the checkout walkthrough |

The left side has the shop and checkout, plus **Other flows**: register, forged
token, rate limit, create and publish a product (also incomplete and twice),
stock with stale `If-Match` and idempotent adjust, carrier updates and
notifications, search, chat and an injection attempt, and analytics.

`flows.py` holds the review hints and failure cases; `steps.py` the checkout
step map. `make doc-links` keeps the walkthroughs' code links on the right line.

## How it works

`server.py` runs as the `order-lab` Compose service (profile `devtools`)
because Kafka, Postgres and Temporal are reachable only on the Compose network.
It uses the outbox-relay image, which already has every library it needs.

| Path | Does |
| --- | --- |
| `/gw/*` | Proxies to the gateway, headers and body untouched |
| `/lab/orders/{id}/rows` | Read-only queries with the services' own roles (`default_transaction_read_only`) |
| `/lab/orders/{id}/temporal` | The workflow history from Temporal's HTTP API (`temporal:7243`), one row per activity |
| `/lab/kafka` | An in-memory tail of every `smartretail.*` topic, decoded with the platform Avro codec, plus committed offsets per consumer group |
| `/lab/trace?cid=&ids=` | Outbox rows in every database, Kafka messages, `processed_events` rows and Temporal workflows for one request |
| `/lab/flows`, `/lab/workflows`, `/lab/doc?path=` | Review data, recent workflows, any page under `docs/` |
| `/lab/steps` | `steps.py` with each `find` string resolved to a line, so links survive code changes |

`LAB_REPO_ROOT` (set by `make lab`) makes the `vscode://` links. Without it
the page shows `file:line` as text.

## Notes

- The page signs in with the `make seed` defaults (`change-me-demo-password`,
  `change-me-admin-password`). If you changed them in `.env`, type yours.
- The Kafka tail starts from the earliest retained offset and holds the last
  5000 messages in memory; a restart re-reads them.
- `marked` loads from a CDN for the Guide tab. Offline, the guide shows as text.
