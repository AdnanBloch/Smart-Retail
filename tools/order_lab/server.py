"""Order lab: a demo shop and a step-by-step tracer for one order.

A local developer tool, never deployed. It runs as the `order-lab` Compose
service (profile `devtools`, `make lab`) because Kafka, Postgres and Temporal
are reachable only on the Compose network. It does four things:

* serves the page in ``site/`` and proxies ``/gw/*`` to the gateway, so the
  page calls the real API exactly as a browser front end would;
* reads, read-only, the rows one order leaves behind: the idempotency claim,
  the order, its history, its outbox rows, its payment attempts and its
  inventory reservations;
* reads the order's Temporal history over Temporal's HTTP API and turns it
  into one row per activity;
* tails every ``smartretail.*`` Kafka topic into memory, decodes each message
  with the platform's Avro codec, and reports which consumer groups have
  already committed past it.

It resolves code and doc anchors (``steps.py``) to file:line at request time,
so a link stays correct after the code moves. Runs on the outbox-relay image,
which already has asyncpg, httpx, confluent-kafka and ``smartretail_common``.
Standard-library HTTP server: one thread per request, one asyncio loop for I/O.

Walkthrough: docs/order-flow-walkthrough.md
"""

from __future__ import annotations

import asyncio
import base64
import collections
import json
import logging
import mimetypes
import os
import re
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

import asyncpg
import httpx
from flows import COMPOSE, FLOWS
from steps import ACTIVITIES, DOC, STEPS

logging.basicConfig(level=logging.INFO, format="%(asctime)s order-lab %(message)s")
log = logging.getLogger("order-lab")

HERE = Path(__file__).resolve().parent
SITE = HERE / "site"
REPO = Path(os.environ.get("LAB_REPO", "/repo"))  # the repo, mounted read-only
HOST_REPO = os.environ.get("LAB_REPO_ROOT", "").rstrip("/")  # the same path on the host
PORT = int(os.environ.get("LAB_PORT", "8095"))
GATEWAY = os.environ.get("GATEWAY_URL", "http://gateway:8000")
ORDER_DSN = os.environ.get(
    "ORDER_DSN", "postgresql://order_role:order_local@postgres:5432/order_db"
)
INVENTORY_DSN = os.environ.get(
    "INVENTORY_DSN", "postgresql://inventory_role:inventory_local@postgres:5432/inventory_db"
)
# Every service database, read with that service's own role (read-only sessions).
# `outbox` marks the databases that publish events; `dedupe` those whose
# consumers record processed events in `processed_events`.
DATABASES: dict[str, dict[str, Any]] = {
    name: {
        "dsn": os.environ.get(
            f"{name.upper()}_DSN",
            f"postgresql://{name}_role:{name}_local@postgres:5432/{name}_db",
        ),
        "role": f"{name}_role",
        "outbox": name in ("identity", "catalog", "order", "inventory", "assistant"),
        "dedupe": name in ("inventory", "notification", "assistant"),
    }
    for name in ("identity", "catalog", "order", "inventory", "notification", "assistant")
}
DATABASES["order"]["dsn"] = ORDER_DSN
DATABASES["inventory"]["dsn"] = INVENTORY_DSN
KAFKA = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
SCHEMA_REGISTRY = os.environ.get("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
TEMPORAL_HTTP = os.environ.get("TEMPORAL_HTTP_URLS", "http://temporal:7243,http://temporal-ui:8080")
NAMESPACE = os.environ.get("TEMPORAL_NAMESPACE", "smartretail")
LINKS = {
    "temporal_ui": os.environ.get("LAB_TEMPORAL_UI", "http://localhost:8080"),
    "kafka_ui": os.environ.get("LAB_KAFKA_UI", "http://localhost:8090"),
    "adminer": os.environ.get("LAB_ADMINER", "http://localhost:8091"),
    "rabbitmq": os.environ.get("LAB_RABBITMQ", "http://localhost:15672"),
    "minio": os.environ.get("LAB_MINIO", "http://localhost:9001"),
    "api_docs": os.environ.get("LAB_API_DOCS", "http://localhost:8000/docs"),
}
FORWARD_HEADERS = ("authorization", "content-type", "idempotency-key", "x-client-id", "if-match")
DROP_HEADERS = {"content-length", "transfer-encoding", "connection", "content-encoding"}

# --- one asyncio loop for every I/O call ---------------------------------------

LOOP = asyncio.new_event_loop()
threading.Thread(target=LOOP.run_forever, name="lab-loop", daemon=True).start()


def run(coro: Any, timeout: float = 20) -> Any:
    """Runs ``coro`` on the lab's loop from a request thread."""
    return asyncio.run_coroutine_threadsafe(coro, LOOP).result(timeout)


_pools: dict[str, asyncpg.Pool] = {}
_http: httpx.AsyncClient | None = None


async def pool(dsn: str) -> asyncpg.Pool:
    if dsn not in _pools:
        # Read-only at the session level: the lab can look, never change.
        _pools[dsn] = await asyncpg.create_pool(
            dsn,
            min_size=0,
            max_size=4,
            server_settings={
                "default_transaction_read_only": "on",
                "application_name": "order-lab",
            },
        )
    return _pools[dsn]


async def http() -> httpx.AsyncClient:
    global _http
    if _http is None:
        _http = httpx.AsyncClient(timeout=15)
    return _http


async def rows(dsn: str, sql: str, *args: Any) -> list[dict[str, Any]]:
    p = await pool(dsn)
    async with p.acquire() as conn:
        return [dict(r) for r in await conn.fetch(sql, *args)]


# --- code and doc anchors --------------------------------------------------------

_line_cache: dict[tuple[str, str], int | None] = {}


def find_line(rel: str, needle: str) -> int | None:
    """The first line of ``rel`` that contains ``needle``; re-read on each build."""
    key = (rel, needle)
    if key not in _line_cache:
        try:
            lines = (REPO / rel).read_text(encoding="utf-8").splitlines()
        except OSError:
            _line_cache[key] = None
        else:
            _line_cache[key] = next((i for i, text in enumerate(lines, 1) if needle in text), None)
    return _line_cache[key]


def anchor(rel: str, needle: str | None = None, label: str | None = None) -> dict[str, Any]:
    line = find_line(rel, needle) if needle else 1
    where = f"{rel}:{line}" if line else rel
    return {
        "label": label or where,
        "file": rel,
        "line": line,
        "where": where,
        "vscode": f"vscode://file{HOST_REPO}/{rel}:{line or 1}" if HOST_REPO else None,
    }


def doc_anchor(heading: str) -> dict[str, Any]:
    return anchor(DOC, f"## {heading}", label=f"{DOC} — {heading}")


def resolved_steps() -> dict[str, Any]:
    _line_cache.clear()  # pick up edits without a restart
    steps = [
        {
            **{k: v for k, v in s.items() if k not in ("code", "doc")},
            "code": [anchor(c["file"], c.get("find"), c.get("label")) for c in s["code"]],
            "doc": doc_anchor(s["doc"]) if s.get("doc") else None,
        }
        for s in STEPS
    ]
    activities = {
        name: {
            **{k: v for k, v in a.items() if k not in ("code", "doc")},
            "code": [anchor(c["file"], c.get("find"), c.get("label")) for c in a["code"]],
            "doc": doc_anchor(a["doc"]) if a.get("doc") else None,
        }
        for name, a in ACTIVITIES.items()
    }
    return {"steps": steps, "activities": activities, "links": LINKS, "repo": HOST_REPO}


# --- gateway proxy ----------------------------------------------------------------


async def forward(method: str, path: str, headers: dict[str, str], body: bytes | None) -> Any:
    client = await http()
    started = time.perf_counter()
    try:
        r = await client.request(
            method,
            GATEWAY + path,
            content=body,
            headers={k: v for k, v in headers.items() if k.lower() in FORWARD_HEADERS},
        )
    except httpx.HTTPError as exc:
        return (
            502,
            {"content-type": "application/json"},
            json.dumps(
                {"title": "order-lab could not reach the gateway", "detail": str(exc)}
            ).encode(),
            0,
        )
    elapsed = int((time.perf_counter() - started) * 1000)
    out = {k: v for k, v in r.headers.items() if k.lower() not in DROP_HEADERS}
    out["x-lab-elapsed-ms"] = str(elapsed)
    return r.status_code, out, r.content, elapsed


# --- database: everything one order left behind -----------------------------------


async def order_rows(order_id: uuid.UUID) -> dict[str, Any]:
    o, i = ORDER_DSN, INVENTORY_DSN
    sections: dict[str, Any] = {}
    queries = {
        "idempotency_keys": (o, "SELECT * FROM idempotency_keys WHERE order_id = $1"),
        "orders": (
            o,
            "SELECT id, order_number, customer_id, status, payment_status, shipment_status,"
            " failure_reason, version, workflow_id, workflow_run_id, payment_method, total,"
            " currency, payment_reference, shipment_reference, tracking_number, placed_at,"
            " confirmed_at, notified_at, origin_client_id FROM orders WHERE id = $1",
        ),
        "order_items": (
            o,
            "SELECT sku, product_name, variant_options, unit_price, quantity, line_total"
            " FROM order_items WHERE order_id = $1",
        ),
        "order_status_history": (
            o,
            "SELECT * FROM order_status_history WHERE order_id = $1 ORDER BY id",
        ),
        "outbox (order_db)": (
            o,
            "SELECT id, event_type, event_id, correlation_id, causation_id, created_at,"
            " published_at FROM outbox WHERE aggregate_id = $1 ORDER BY id",
        ),
        "payment_attempts": (o, "SELECT * FROM payment_attempts WHERE order_id = $1"),
        "reservations (inventory_db)": (
            i,
            "SELECT * FROM reservations WHERE order_id = $1 ORDER BY created_at",
        ),
        "outbox (inventory_db)": (
            i,
            "SELECT id, event_type, event_id, aggregate_id, created_at, published_at FROM outbox"
            " WHERE payload->>'order_id' = $1::text ORDER BY id",
        ),
    }

    async def one(name: str, dsn: str, sql: str) -> None:
        try:
            arg = str(order_id) if "::text" in sql else order_id  # JSON fields compare as text
            sections[name] = await rows(dsn, sql, arg)
        except Exception as exc:  # a missing table or a down database: say so, keep the rest
            sections[name] = {"error": f"{type(exc).__name__}: {exc}"}

    await asyncio.gather(*(one(n, d, s) for n, (d, s) in queries.items()))
    return {name: sections[name] for name in queries}


async def idempotency_rows(key: str) -> list[dict[str, Any]]:
    return await rows(
        ORDER_DSN,
        "SELECT user_id, key, state, request_hash, order_id, response_status, created_at,"
        " expires_at FROM idempotency_keys WHERE key = $1",
        key,
    )


# --- Temporal: the order's history, one row per activity ---------------------------


def _payloads(container: Any) -> Any:
    """Payloads for display. Temporal's HTTP API already decodes JSON payloads
    into a list; the gRPC-shaped form (``{"payloads": [base64…]}``) is decoded here."""
    if container is None:
        return None
    if isinstance(container, list):
        return container[0] if len(container) == 1 else container
    items = container.get("payloads") or []
    out = []
    for p in items:
        data = p.get("data")
        if data is None:
            out.append(None)
            continue
        try:
            raw = base64.b64decode(data)
            out.append(json.loads(raw))
        except Exception:
            out.append(data)
    return out[0] if len(out) == 1 else out


def _kind(event: dict[str, Any]) -> str:
    t = str(event.get("eventType", ""))
    t = t.removeprefix("EVENT_TYPE_")
    return re.sub(r"(?<!^)(?=[A-Z])", "_", t).upper() if t and not t.isupper() else t


def _attrs(event: dict[str, Any]) -> dict[str, Any]:
    return next((v for k, v in event.items() if k.endswith("EventAttributes")), {}) or {}


def _failure(f: dict[str, Any] | None) -> dict[str, Any] | None:
    if not f:
        return None
    info = f.get("applicationFailureInfo") or {}
    cause = f.get("cause")
    return {
        "message": f.get("message"),
        "type": info.get("type") or (cause or {}).get("applicationFailureInfo", {}).get("type"),
        "non_retryable": info.get("nonRetryable"),
        "cause": _failure(cause) if cause else None,
    }


def summarise_history(events: list[dict[str, Any]]) -> dict[str, Any]:
    steps: list[dict[str, Any]] = []
    by_scheduled: dict[str, dict[str, Any]] = {}
    workflow: dict[str, Any] = {"status": "RUNNING"}
    for e in events:
        kind, a, at = _kind(e), _attrs(e), e.get("eventTime")
        eid = str(e.get("eventId"))
        if kind == "WORKFLOW_EXECUTION_STARTED":
            workflow.update(
                started_at=at,
                input=_payloads(a.get("input")),
                task_queue=(a.get("taskQueue") or {}).get("name"),
            )
            steps.append(
                {"kind": "workflow_started", "at": at, "event_id": eid, "input": workflow["input"]}
            )
        elif kind == "ACTIVITY_TASK_SCHEDULED":
            step = {
                "kind": "activity",
                "activity": (a.get("activityType") or {}).get("name"),
                "event_id": eid,
                "scheduled_at": at,
                "input": _payloads(a.get("input")),
                "status": "scheduled",
                "attempt": 1,
                "retry_policy": a.get("retryPolicy"),
                "start_to_close": a.get("startToCloseTimeout"),
            }
            by_scheduled[eid] = step
            steps.append(step)
        elif kind == "ACTIVITY_TASK_STARTED":
            step = by_scheduled.get(str(a.get("scheduledEventId")))
            if step:
                step.update(
                    status="running",
                    attempt=a.get("attempt", 1),
                    started_at=at,
                    last_failure=_failure(a.get("lastFailure")),
                )
        elif kind in (
            "ACTIVITY_TASK_COMPLETED",
            "ACTIVITY_TASK_FAILED",
            "ACTIVITY_TASK_TIMED_OUT",
            "ACTIVITY_TASK_CANCELED",
        ):
            step = by_scheduled.get(str(a.get("scheduledEventId")))
            if step:
                step["status"] = kind.removeprefix("ACTIVITY_TASK_").lower()
                step["closed_at"] = at
                if "result" in a:
                    step["result"] = _payloads(a.get("result"))
                if a.get("failure"):
                    step["failure"] = _failure(a.get("failure"))
        elif kind == "WORKFLOW_EXECUTION_SIGNALED":
            steps.append(
                {
                    "kind": "signal",
                    "at": at,
                    "event_id": eid,
                    "name": a.get("signalName"),
                    "input": _payloads(a.get("input")),
                }
            )
        elif kind == "WORKFLOW_EXECUTION_CANCEL_REQUESTED":
            steps.append({"kind": "cancel_requested", "at": at, "event_id": eid})
        elif kind.startswith("WORKFLOW_EXECUTION_") and kind != "WORKFLOW_EXECUTION_STARTED":
            workflow.update(
                status=kind.removeprefix("WORKFLOW_EXECUTION_"),
                closed_at=at,
                result=_payloads(a.get("result")),
                failure=_failure(a.get("failure")),
            )
            steps.append(
                {
                    "kind": "workflow_closed",
                    "at": at,
                    "event_id": eid,
                    "status": workflow["status"],
                    "result": workflow.get("result"),
                }
            )
    return {"workflow": workflow, "steps": steps, "event_count": len(events)}


async def temporal_history(workflow_id: str) -> dict[str, Any]:
    client = await http()
    errors = []
    for base in [u.strip() for u in TEMPORAL_HTTP.split(",") if u.strip()]:
        url = f"{base}/api/v1/namespaces/{NAMESPACE}/workflows/{workflow_id}/history"
        events: list[dict[str, Any]] = []
        token: str | None = None
        try:
            while True:
                r = await client.get(
                    url, params={"nextPageToken": token} if token else None, timeout=5
                )
                if r.status_code == 404:
                    return {"found": False, "source": base, "workflow_id": workflow_id}
                r.raise_for_status()
                body = r.json()
                events.extend((body.get("history") or {}).get("events") or [])
                token = body.get("nextPageToken")
                if not token:
                    break
        except Exception as exc:
            errors.append(f"{base}: {type(exc).__name__}: {exc}")
            continue
        return {
            "found": True,
            "source": base,
            "workflow_id": workflow_id,
            **summarise_history(events),
        }
    return {"found": False, "errors": errors, "workflow_id": workflow_id}


# --- Kafka: tail every topic into memory --------------------------------------------

KAFKA_EVENTS: collections.deque[dict[str, Any]] = collections.deque(maxlen=5000)
KAFKA_STATE: dict[str, Any] = {"status": "starting", "error": None, "topics": []}
_groups_cache: dict[str, Any] = {"at": 0.0, "data": {}}


def kafka_tail() -> None:  # pragma: no cover - a background thread against a live broker
    try:
        from confluent_kafka import Consumer

        from smartretail_common.events.schema_registry import HttpSchemaRegistry
        from smartretail_common.events.serde import AvroCodec
    except Exception as exc:
        KAFKA_STATE.update(status="unavailable", error=f"{type(exc).__name__}: {exc}")
        return
    codec = AvroCodec(HttpSchemaRegistry(SCHEMA_REGISTRY))
    while True:
        try:
            consumer = Consumer(
                {
                    "bootstrap.servers": KAFKA,
                    # A fresh group each start: read every retained message, commit nothing.
                    "group.id": f"order-lab-{uuid.uuid4().hex[:8]}",
                    "enable.auto.commit": False,
                    "auto.offset.reset": "earliest",
                    "topic.metadata.refresh.interval.ms": 10000,
                }
            )
            consumer.subscribe(["^smartretail\\..*"])
            KAFKA_STATE.update(status="running", error=None)
            while True:
                msg = consumer.poll(1.0)
                if msg is None:
                    continue
                if msg.error():
                    KAFKA_STATE["error"] = str(msg.error())
                    continue
                KAFKA_EVENTS.append(decode_message(msg, codec))
        except Exception as exc:
            KAFKA_STATE.update(status="reconnecting", error=f"{type(exc).__name__}: {exc}")
            time.sleep(5)


def decode_message(msg: Any, codec: Any) -> dict[str, Any]:
    topic = msg.topic()
    headers = {
        k: (v.decode("utf-8", "replace") if isinstance(v, bytes) else v)
        for k, v in (msg.headers() or [])
    }
    item: dict[str, Any] = {
        "topic": topic,
        "partition": msg.partition(),
        "offset": msg.offset(),
        "timestamp": msg.timestamp()[1],
        "key": msg.key().decode("utf-8", "replace") if msg.key() else None,
        "headers": headers,
        "dlq": topic.endswith(".dlq") or ".dlq" in topic,
    }
    try:
        base_topic = re.sub(r"\.dlq$", "", topic)
        env = run(codec.decode(base_topic, msg.value()), timeout=10)
        item["envelope"] = json.loads(json.dumps(env.__dict__, default=str))
    except Exception as exc:
        item["decode_error"] = f"{type(exc).__name__}: {exc}"
        item["raw"] = (msg.value() or b"")[:300].decode("utf-8", "replace")
    return item


def consumer_groups() -> dict[str, dict[str, dict[str, int]]]:
    """``{group: {topic: {partition: committed offset}}}``, cached for two seconds."""
    if time.monotonic() - _groups_cache["at"] < 2:
        return _groups_cache["data"]
    from confluent_kafka import ConsumerGroupTopicPartitions
    from confluent_kafka.admin import AdminClient

    admin = AdminClient({"bootstrap.servers": KAFKA})
    listed = admin.list_consumer_groups(request_timeout=5).result()
    names = [g.group_id for g in listed.valid if not g.group_id.startswith("order-lab-")]
    data: dict[str, dict[str, dict[str, int]]] = {}
    for name in names:
        try:
            fut = admin.list_consumer_group_offsets([ConsumerGroupTopicPartitions(name)])[name]
            result = fut.result()
        except Exception as exc:  # a group being rebalanced: skip it this round
            log.debug("offsets of %s unavailable: %s", name, exc)
            continue
        for tp in result.topic_partitions or []:
            if tp.offset is not None and tp.offset >= 0:
                data.setdefault(name, {}).setdefault(tp.topic, {})[str(tp.partition)] = tp.offset
    _groups_cache.update(at=time.monotonic(), data=data)
    return data


def kafka_view(match: str | None, limit: int) -> dict[str, Any]:
    # The tail reads topic by topic, so arrival order is not time order.
    items = sorted(KAFKA_EVENTS, key=lambda e: e.get("timestamp") or 0)
    if match:
        items = [
            e
            for e in items
            if e.get("key") == match or match in json.dumps(e.get("envelope") or {}, default=str)
        ]
    items = items[-limit:]
    try:
        groups = consumer_groups()
        groups_error = None
    except Exception as exc:
        groups, groups_error = {}, f"{type(exc).__name__}: {exc}"
    for e in items:
        # A group has processed a message once its committed offset is past it.
        e["consumed_by"] = {
            g: offs[e["topic"]][str(e["partition"])] > e["offset"]
            for g, offs in groups.items()
            if e["topic"] in offs and str(e["partition"]) in offs[e["topic"]]
        }
    return {
        "state": KAFKA_STATE,
        "count": len(KAFKA_EVENTS),
        "events": items,
        "groups_error": groups_error,
    }


# --- any request: everything it caused, by correlation id and entity ids ----------

UUID_RE = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
# Workflow ids derived from an entity id (RFC 0005 Q3, CAT-7).
WORKFLOW_PREFIXES = ("order-{id}", "product-publish-{id}-")


async def list_workflows(query: str | None, limit: int) -> list[dict[str, Any]]:
    client = await http()
    base = TEMPORAL_HTTP.split(",")[0].strip()
    params: dict[str, Any] = {"pageSize": limit}
    if query:
        params["query"] = query
    url = f"{base}/api/v1/namespaces/{NAMESPACE}/workflows"
    r = await client.get(url, params=params, timeout=5)
    r.raise_for_status()
    return [
        {
            "workflow_id": e["execution"]["workflowId"],
            "run_id": e["execution"]["runId"],
            "type": e["type"]["name"],
            "status": str(e.get("status", "")).removeprefix("WORKFLOW_EXECUTION_STATUS_"),
            "started_at": e.get("startTime"),
            "closed_at": e.get("closeTime"),
        }
        for e in r.json().get("executions", [])
    ]


async def trace(cid: str, ids: list[str]) -> dict[str, Any]:
    """Outbox rows, Kafka messages, consumer dedupe rows and workflows for one request."""
    ids = [i for i in dict.fromkeys(ids) if UUID_RE.fullmatch(i)]
    out: dict[str, Any] = {"correlation_id": cid, "ids": ids, "outbox": {}, "processed": {}}

    async def outbox_of(name: str, dsn: str) -> None:
        try:
            out["outbox"][name] = await rows(
                dsn,
                "SELECT id, event_type, event_id, aggregate_type, aggregate_id, correlation_id,"
                " created_at, published_at FROM outbox WHERE correlation_id = $1"
                " OR aggregate_id::text = ANY($2::text[]) ORDER BY id DESC LIMIT 50",
                cid,
                ids,
            )
        except Exception as exc:
            out["outbox"][name] = {"error": f"{type(exc).__name__}: {exc}"}

    await asyncio.gather(*(outbox_of(n, d["dsn"]) for n, d in DATABASES.items() if d["outbox"]))
    event_ids = [
        str(r["event_id"]) for v in out["outbox"].values() if isinstance(v, list) for r in v
    ]

    async def processed_of(name: str, dsn: str) -> None:
        try:
            out["processed"][name] = await rows(
                dsn,
                "SELECT consumer_group, event_id, event_type, processed_at FROM processed_events"
                " WHERE event_id::text = ANY($1::text[]) ORDER BY processed_at",
                event_ids,
            )
        except Exception as exc:
            out["processed"][name] = {"error": f"{type(exc).__name__}: {exc}"}

    await asyncio.gather(*(processed_of(n, d["dsn"]) for n, d in DATABASES.items() if d["dedupe"]))
    wanted = set(event_ids) | {cid}
    out["kafka"] = [
        e
        for e in kafka_view(None, 5000)["events"]
        if (e.get("envelope") or {}).get("event_id") in wanted
        or (e.get("envelope") or {}).get("correlation_id") == cid
        or e.get("key") in ids
    ][-100:]
    workflows: list[dict[str, Any]] = []
    for entity in ids:
        for prefix in WORKFLOW_PREFIXES:
            wid = prefix.format(id=entity)
            try:
                workflows.extend(await list_workflows(f'WorkflowId STARTS_WITH "{wid}"', 10))
            except Exception as exc:  # visibility without STARTS_WITH: skip, say why
                out.setdefault("workflow_errors", []).append(f"{wid}: {exc}")
    for w in workflows:
        hist = await temporal_history(w["workflow_id"])
        w["activities"] = [
            {k: s.get(k) for k in ("activity", "status", "attempt", "failure")}
            for s in hist.get("steps", [])
            if s.get("kind") == "activity"
        ]
    out["workflows"] = workflows
    return out


def flows_view() -> dict[str, Any]:
    _line_cache.clear()
    return {
        "compose": COMPOSE,
        "flows": [{**f, "doc_anchor": anchor(f["doc"], None, f["doc"])} for f in FLOWS],
        "databases": {n: {"role": d["role"]} for n, d in DATABASES.items()},
    }


def read_doc(path: str) -> bytes:
    """Any Markdown page under docs/, nothing else."""
    docs = (REPO / "docs").resolve()
    target = (REPO / path).resolve()
    if docs not in target.parents or target.suffix != ".md":
        raise FileNotFoundError(path)
    return target.read_bytes()


# --- health of every backend the page depends on -----------------------------------


async def health() -> dict[str, Any]:
    out: dict[str, Any] = {}

    async def check(name: str, coro: Any) -> None:
        try:
            await asyncio.wait_for(coro, 4)
            out[name] = "ok"
        except Exception as exc:
            out[name] = f"down: {type(exc).__name__}"

    client = await http()
    await asyncio.gather(
        check("gateway", client.get(GATEWAY + "/health/ready")),
        check("order_db", rows(ORDER_DSN, "SELECT 1")),
        check("inventory_db", rows(INVENTORY_DSN, "SELECT 1")),
    )
    out["kafka_tail"] = KAFKA_STATE["status"] + (
        f" ({KAFKA_STATE['error']})" if KAFKA_STATE.get("error") else ""
    )
    return out


# --- HTTP -------------------------------------------------------------------------


class Handler(BaseHTTPRequestHandler):
    server_version = "order-lab"

    def log_message(self, fmt: str, *args: Any) -> None:  # quieter than the default
        if not self.path.startswith(("/lab/kafka", "/lab/health")):
            log.info("%s %s", self.command, self.path)

    def _send(
        self, status: int, body: bytes, ctype: str, headers: dict[str, str] | None = None
    ) -> None:
        self.send_response(status)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        for k, v in (headers or {}).items():
            if k.lower() != "content-type":
                self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def _json(self, data: Any, status: int = 200) -> None:
        self._send(status, json.dumps(data, default=str).encode(), "application/json")

    def _body(self) -> bytes | None:
        n = int(self.headers.get("Content-Length") or 0)
        return self.rfile.read(n) if n else None

    def _proxy(self) -> None:
        path = self.path[len("/gw") :]
        status, headers, body, _ = run(
            forward(self.command, path, dict(self.headers.items()), self._body())
        )
        self._send(status, body, headers.get("content-type", "application/json"), headers)

    def do_POST(self) -> None:
        if self.path.startswith("/gw/"):
            return self._proxy()
        self._json({"title": "not found"}, 404)

    do_PUT = do_PATCH = do_DELETE = do_POST

    # The page's callers: site/app.js (steps, health, orders, idempotency, kafka, doc)
    # and site/flows.js (flows, trace, workflows).
    def do_GET(self) -> None:
        url = urlparse(self.path)
        q = {k: v[0] for k, v in parse_qs(url.query).items()}
        try:
            if url.path.startswith("/gw/"):
                return self._proxy()
            if url.path == "/lab/steps":
                return self._json(resolved_steps())
            if url.path == "/lab/health":
                return self._json(run(health()))
            if m := re.fullmatch(r"/lab/orders/([0-9a-f-]{36})/rows", url.path):
                return self._json(run(order_rows(uuid.UUID(m[1]))))
            if m := re.fullmatch(r"/lab/orders/([0-9a-f-]{36})/temporal", url.path):
                return self._json(run(temporal_history(f"order-{m[1]}")))
            if url.path == "/lab/idempotency":
                return self._json(run(idempotency_rows(q.get("key", ""))))
            if url.path == "/lab/kafka":
                return self._json(kafka_view(q.get("match"), int(q.get("limit", "200"))))
            if url.path == "/lab/doc":
                body = read_doc(q.get("path", DOC))
                return self._send(200, body, "text/markdown; charset=utf-8")
            if url.path == "/lab/flows":
                return self._json(flows_view())
            if url.path == "/lab/trace":
                ids = [i for i in q.get("ids", "").split(",") if i]
                return self._json(run(trace(q.get("cid", ""), ids), timeout=40))
            if url.path == "/lab/workflows":
                limit = int(q.get("limit", "30"))
                return self._json(run(list_workflows(q.get("query"), limit)))
            return self._static(url.path)
        except FileNotFoundError:
            return self._json({"title": "not found"}, 404)
        except Exception as exc:
            log.exception("request failed")
            return self._json(
                {"title": "order-lab error", "detail": f"{type(exc).__name__}: {exc}"}, 500
            )

    def _static(self, path: str) -> None:
        rel = "index.html" if path in ("", "/") else path.lstrip("/")
        target = (SITE / rel).resolve()
        if SITE not in target.parents or not target.is_file():
            return self._json({"title": "not found"}, 404)
        ctype = mimetypes.guess_type(target.name)[0] or "application/octet-stream"
        self._send(200, target.read_bytes(), ctype)


def main() -> None:
    threading.Thread(target=kafka_tail, name="kafka-tail", daemon=True).start()
    log.info("order lab on http://localhost:%s (gateway %s)", PORT, GATEWAY)
    # All interfaces inside its container; Compose publishes the port on 127.0.0.1 only.
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()  # noqa: S104


if __name__ == "__main__":
    main()
