// Order lab front end. Plain JS, no build. Every API call goes through the lab
// server's /gw proxy to the real gateway, exactly as a shop front end would.
// Guide: docs/order-flow-walkthrough.md (the "Guide" tab renders it).

const $ = (sel) => document.querySelector(sel);
const esc = (v) => String(v ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c]);
const short = (id) => (id ? String(id).slice(0, 8) : "");
const time = (t) => (t ? new Date(t).toLocaleTimeString([], { hour12: false }) + "." + String(new Date(t).getMilliseconds()).padStart(3, "0") : "");
const pretty = (v) => esc(JSON.stringify(v, null, 2));
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

const S = {
  tokens: {}, // { customer, admin }
  creds: {},
  user: null,
  products: [],
  stock: {},
  cart: [],
  meta: null, // steps, activities, links from /lab/steps
  selected: null,
  last: null, // { key, body } of the last checkout sent
  log: [],
};

// --- scenarios: every saga branch the provider fakes can reach -----------------

const SCENARIOS = [
  { id: "happy", label: "Happy path → confirmed", token: "tok_ok", postcode: "10001",
    help: "reserve → awaiting_payment → charge → commit → ship → confirmed → notify. Watch order.created, payment.succeeded, order.confirmed reach Kafka." },
  { id: "decline", label: "Card declined → failed", token: "tok_decline", postcode: "10001",
    help: "charge_payment raises PaymentDeclined (non-retryable: 1 attempt). Compensation: release_inventory only — nothing was charged. failure_reason = PAYMENT_DECLINED." },
  { id: "flaky", label: "Provider fails twice, then OK → confirmed", token: "tok_flaky_2", postcode: "10001",
    help: "charge_payment fails twice with ProviderTransientError; Temporal retries it (1 s, 2 s). Attempt 3 succeeds. payment_attempts shows ONE charge row with attempts = 3." },
  { id: "timeout", label: "Payment times out (ambiguous) → failed, ~1 min", token: "tok_timeout", postcode: "10001",
    help: "The fake sleeps 30 s; start_to_close is 15 s, schedule_to_close 60 s. The charge may or may not have captured, so the saga refunds (keyed to the charge: 'nothing captured') and releases. failure_reason = PAYMENT_TIMEOUT." },
  { id: "reject", label: "Carrier rejects address → refunded", token: "tok_ok", postcode: "00000",
    help: "Fails AFTER commit (past the cancellable point): status refunding → refund_payment → reverse_commit_inventory → failed, failure_reason = FULFILMENT_FAILED." },
  { id: "carrier_timeout", label: "Carrier times out → refunded, ~2 min", token: "tok_ok", postcode: "99999",
    help: "create_shipment times out on every attempt (schedule_to_close 120 s), then the same compensation as a rejected address." },
  { id: "refund_fail", label: "Refund keeps failing → stuck in refunding", token: "tok_refund_fail", postcode: "00000",
    help: "Address rejected, then the refund itself fails. Compensations retry for up to 1 h (they must not give up). The order stays 'refunding' — visible and alertable. Watch the attempt count climb in Temporal." },
  { id: "stock", label: "More than available → failed at reserve", token: "tok_ok", postcode: "10001", overstock: true,
    help: "The first cart line is set above the available stock. reserve_inventory fails with insufficient-stock (non-retryable); nothing to compensate. Stock was NOT checked at checkout: the reservation is the check." },
];

// --- HTTP: the gateway through /gw, the lab's own endpoints under /lab ----------

async function api(method, path, { body, key, as = "customer", headers = {}, quiet = false, note } = {}) {
  const sent = { "Content-Type": "application/json", ...headers };
  if (S.tokens[as]) sent.Authorization = `Bearer ${S.tokens[as]}`;
  if (key) sent["Idempotency-Key"] = key;
  const started = performance.now();
  let res, text;
  try {
    res = await fetch("/gw" + path, { method, headers: sent, body: body === undefined ? undefined : JSON.stringify(body) });
    text = await res.text();
  } catch (err) {
    const entry = { method, path, status: 0, error: String(err), sent, body, at: Date.now(), note };
    if (!quiet) addLog(entry);
    return entry;
  }
  if (res.status === 401 && S.creds[as] && !headers["x-relogin"]) {
    await login(as, S.creds[as], true); // tokens live 15 minutes
    return api(method, path, { body, key, as, headers: { ...headers, "x-relogin": "1" }, quiet, note });
  }
  let json = null;
  try { json = text ? JSON.parse(text) : null; } catch { json = text; }
  const respHeaders = {};
  res.headers.forEach((v, k) => (respHeaders[k] = v));
  const entry = { method, path, status: res.status, sent, body, resp: json, respHeaders, ms: Math.round(performance.now() - started), at: Date.now(), note };
  if (!quiet) addLog(entry);
  return entry;
}

async function lab(path) {
  const r = await fetch(path);
  return r.json();
}

// --- sign in -----------------------------------------------------------------

async function login(as, creds, silent = false) {
  S.creds[as] = creds;
  const r = await api("POST", "/api/v1/auth/login", { body: creds, as: "none", quiet: silent, note: `sign in (${as})` });
  if (r.status !== 200) {
    $("#whoami").textContent = `Sign-in failed (${r.status}). Did you run make seed?`;
    return false;
  }
  S.tokens[as] = r.resp.access_token;
  const claims = JSON.parse(atob(r.resp.access_token.split(".")[1].replace(/-/g, "+").replace(/_/g, "/")));
  if (as === "customer") S.user = claims;
  $("#whoami").innerHTML = [
    S.user ? `Customer <b>${esc(S.creds.customer.email)}</b> (sub ${short(S.user.sub)})` : "",
    S.tokens.merchant ? `· merchant <b>${esc(S.creds.merchant.email)}</b>` : "",
    S.tokens.admin ? "· admin signed in" : "",
  ].join(" ");
  if (!silent && as === "customer") { await loadOrders(); }
  return true;
}

// --- products and cart ---------------------------------------------------------

async function loadProducts() {
  // Oldest first: `make seed`'s demo products (40 units per variant) come before
  // the many small products the e2e suite leaves behind.
  const r = await api("GET", "/api/v1/products?limit=100&sort=created_at", { as: "none", quiet: true });
  const list = (r.resp && r.resp.items) || [];
  const details = await Promise.all(list.map((p) => api("GET", `/api/v1/products/${p.id}`, { as: "none", quiet: true })));
  S.products = details.filter((d) => d.status === 200).map((d) => d.resp);
  renderProducts();
  const first = S.products.slice(0, 10).flatMap((p) => (p.variants || []).map((v) => v.id));
  await Promise.all(first.map(stockOf));
  renderProducts();
}

async function stockOf(variantId) {
  const r = await api("GET", `/api/v1/inventory/${variantId}`, { as: "none", quiet: true });
  S.stock[variantId] = r.status === 200 ? r.resp : null;
  return S.stock[variantId];
}

function renderProducts() {
  const f = $("#filter").value.trim().toLowerCase();
  const rows = S.products
    .filter((p) => !f || p.name.toLowerCase().includes(f) || p.sku.toLowerCase().includes(f))
    .map((p) => {
      const variants = (p.variants || []).filter((v) => v.is_active).map((v) => {
        const price = v.price_override ?? p.base_price;
        const st = S.stock[v.id];
        const avail = st ? `${st.available} avail` : `<a href="#" data-stock="${v.id}">stock?</a>`;
        return `<div class="variant"><span class="sku">${esc(v.sku)} ${esc(Object.values(v.options || {}).join("/"))}</span>
          <span>${esc(price)} ${esc(p.currency)}</span><span class="hint">${avail}</span>
          <input type="number" min="1" value="1" id="q-${v.id}"><button data-add="${v.id}" data-p="${p.id}">Add</button></div>`;
      }).join("");
      return `<div class="product"><b>${esc(p.name)}</b><span class="hint">${esc(p.sku)} · ${esc(p.currency)}</span>${variants}</div>`;
    });
  $("#products").innerHTML = rows.join("") || '<p class="hint">No published products. Run <code>make seed</code>.</p>';
}

function addToCart(productId, variantId) {
  const p = S.products.find((x) => x.id === productId);
  const v = p.variants.find((x) => x.id === variantId);
  const qty = Math.max(1, parseInt($(`#q-${variantId}`).value || "1", 10));
  const line = S.cart.find((l) => l.variant_id === variantId);
  if (line) line.quantity += qty;
  else S.cart.push({ product_id: productId, variant_id: variantId, quantity: qty, label: `${p.name} ${v.sku}`, price: v.price_override ?? p.base_price, currency: p.currency });
  renderCart();
}

function renderCart() {
  $("#cart").innerHTML = S.cart.length
    ? S.cart.map((l, i) => `<div class="cartline"><span>${esc(l.label)}</span><span>${esc(l.price)} ${esc(l.currency)}</span>
        <input type="number" min="1" value="${l.quantity}" data-qty="${i}" style="width:60px"><button data-rm="${i}">✕</button></div>`).join("")
    : '<p class="hint">Cart is empty. Add a product above.</p>';
}

function checkoutBody() {
  return {
    items: S.cart.map(({ product_id, variant_id, quantity }) => ({ product_id, variant_id, quantity })),
    shipping_address: { name: "Lab Customer", line1: "1 Demo Street", city: "Springfield", postal_code: $("#postcode").value.trim(), country: "US" },
    payment_method: $("#token").value.trim(),
  };
}

// --- the Idempotency-Key: owned by the client --------------------------------------
//
// Only the client knows that two requests are the SAME purchase (a retry after
// a timeout, a double click, a page reload). So the client creates the key once
// per checkout intent and reuses it until it has a final answer. If the server
// made the key, a retry after a lost response would get a new key and a second
// order. The server's side (Guide §1, §3, §4): require the key, scope it to the
// user, bind it to the body hash, and store the reply for 24 h.
//
// Intent = this exact cart + address + payment method. Change the cart and it is
// a new purchase, so a new key. Keep the key on 409, 429, 5xx and network errors;
// drop it once the server gave a final answer (202, or a 4xx other than 409/429).

function intentKey(body) {
  const fingerprint = JSON.stringify(body);
  let intent = JSON.parse(sessionStorage.getItem("lab.intent") || "null");
  if (!intent || intent.fingerprint !== fingerprint) {
    intent = { fingerprint, key: crypto.randomUUID(), created: Date.now() };
    sessionStorage.setItem("lab.intent", JSON.stringify(intent));
  }
  return intent.key;
}

function settleIntent(status) {
  const final = status === 202 || (status >= 400 && status < 500 && status !== 409 && status !== 429);
  if (final) sessionStorage.removeItem("lab.intent");
}

async function checkout(body, key, note) {
  if (!S.tokens.customer) { alert("Sign in as a customer first."); return null; }
  if (!body.items.length) { alert("Add something to the cart first."); return null; }
  S.last = { key, body };
  showKey(key);
  const r = await api("POST", "/api/v1/orders", { body, key, headers: { "X-Client-Id": $("#client-id").value }, note });
  settleIntent(r.status);
  await showClaim(key);
  if (r.status === 202 && r.resp && r.resp.order_id) selectOrder(r.resp.order_id);
  loadOrders();
  return r;
}

function showKey(key) {
  $("#idem-key").textContent = key || "(no header sent)";
}

async function showClaim(key) {
  if (!key) { $("#idem-row").textContent = ""; return; }
  const rows = await lab(`/lab/idempotency?key=${encodeURIComponent(key)}`);
  $("#idem-row").innerHTML = Array.isArray(rows) && rows.length
    ? rows.map((r) => `Row in <code>idempotency_keys</code>: state <b>${esc(r.state)}</b>, response ${esc(r.response_status ?? "—")},
        order ${esc(short(r.order_id) || "—")}, hash ${esc(String(r.request_hash).slice(0, 12))}…, expires ${esc(new Date(r.expires_at).toLocaleString())}`).join("<br>")
    : "No row for this key (never claimed, or released after a dependency failure).";
}

const EXPECT = {
  place: "First send: 202 + Location. Pressing it again for the SAME cart reuses the key → replay.",
  retry: "Same key + same body → the stored reply, byte for byte: 202, same order_id, header Idempotency-Replayed: true. No second order.",
  lost: "Request 1 runs but the page ignores its answer (a dropped connection). Request 2 = the client's retry with the same key → replayed 202 with the same order_id.",
  double: "Two requests race for one new key. The database lets exactly one INSERT win. The other gets 409 + Retry-After: 1 (still in progress) or a replayed 202 (already done). One order.",
  burst: "Five at once, one key → one order. Count the 202s and 409s in the HTTP log, then check the orders list.",
  reuse: "Same key, quantity +1 → 422 idempotency-key-reused. The first order is untouched.",
  newkey: "A fresh key for the same cart → a SECOND order. This is why the key must be per intent and kept by the client, not made per request.",
  nokey: "No header → 400 idempotency-key-required. The server never guesses.",
  "cancel-race": "Places with tok_flaky_2 (the charge fails twice and retries for ~3 s), then cancels after 1.5 s, inside that window. The API checks the stage (charging: still cancellable) and sends a signal. When the charge finally succeeds, the saga sees the flag: refund_payment, release_inventory, cancelled. Cancel on a confirmed order instead → 409 past-cancellable-point or order-terminal.",
};

// --- orders --------------------------------------------------------------------

async function loadOrders() {
  if (!S.tokens.customer) return;
  const r = await api("GET", "/api/v1/orders?limit=25", { quiet: true });
  const items = (r.resp && r.resp.items) || [];
  $("#orders").innerHTML = `<table><tr><th>Order</th><th>Status</th><th>Payment</th><th>Shipment</th><th>Total</th><th>Placed</th></tr>${items.map((o) => `
    <tr class="click ${o.order_id === S.selected ? "sel" : ""}" data-order="${o.order_id}"><td>${esc(o.order_number)}</td><td>${statusPill(o.status)}</td>
    <td>${esc(o.payment_status)}</td><td>${esc(o.shipment_status)}</td><td>${esc(o.total)} ${esc(o.currency)}</td><td>${esc(new Date(o.placed_at).toLocaleTimeString())}</td></tr>`).join("")}</table>`;
}

function statusPill(s) {
  const c = { confirmed: "green", shipped: "green", delivered: "green", failed: "red", cancelled: "red", refunding: "violet", pending: "amber", awaiting_payment: "blue" }[s] || "";
  return `<span class="pill ${c}">${esc(s)}</span>`;
}

function selectOrder(id) {
  S.selected = id;
  document.querySelectorAll("#orders tr[data-order]").forEach((tr) => tr.classList.toggle("sel", tr.dataset.order === id));
  switchTab("trace");
  loadTrace();
}

const TERMINAL = new Set(["confirmed", "failed", "cancelled", "delivered"]);

async function loadTrace() {
  const id = S.selected;
  if (!id) return;
  const [detail, rows, temporal, kafka] = await Promise.all([
    api("GET", `/api/v1/orders/${id}`, { quiet: true, as: S.tokens.customer ? "customer" : "admin" }),
    lab(`/lab/orders/${id}/rows`),
    lab(`/lab/orders/${id}/temporal`),
    lab(`/lab/kafka?match=${id}&limit=100`),
  ]);
  if (id !== S.selected) return;
  const open = new Set([...document.querySelectorAll("#observe details[open]")].map((d) => d.dataset.k));
  renderHead(id, detail.resp || {}, rows);
  $("#sub-steps").innerHTML = stepsView(id, rows, temporal, kafka);
  $("#sub-rows").innerHTML = rowsView(rows);
  $("#sub-temporal").innerHTML = temporalView(temporal);
  $("#sub-events").innerHTML = kafkaTable(kafka.events || [], "order");
  document.querySelectorAll("#observe details").forEach((d) => { if (open.has(d.dataset.k)) d.open = true; });
}

function renderHead(id, o, rows) {
  const links = S.meta.links;
  const order = (rows.orders && rows.orders[0]) || {};
  $("#order-head").classList.add("on");
  $("#order-head").innerHTML = `
    <div class="row"><b>${esc(o.order_number || short(id))}</b> ${statusPill(o.status || order.status)}
      <span class="pill">payment ${esc(o.payment?.status || order.payment_status)}</span>
      <span class="pill">shipment ${esc(o.shipment?.status || order.shipment_status)}</span>
      ${order.failure_reason ? `<span class="pill red">${esc(order.failure_reason)}</span>` : ""}
      <span class="pill">version ${esc(order.version)}</span>
      <span class="hint">order_id ${esc(id)}</span></div>
    <div class="row">
      <button data-act="cancel">Cancel order</button>
      <button data-act="shipped" class="ghost">Carrier: shipped</button>
      <button data-act="in_transit" class="ghost">in_transit</button>
      <button data-act="delivered" class="ghost">delivered</button>
      <button data-act="workflow" class="ghost">GET …/workflow (admin)</button>
      <a target="_blank" href="${esc(links.temporal_ui)}/namespaces/smartretail/workflows/order-${esc(id)}">Open in Temporal UI ↗</a>
      <a target="_blank" href="${esc(links.kafka_ui)}/ui/clusters/smartretail/all-topics">Kafka UI ↗</a>
      <a target="_blank" href="${esc(links.adminer)}/?pgsql=postgres&username=order_role&db=order_db&ns=public&select=orders">Adminer ↗</a>
    </div>`;
}

// --- the step trace --------------------------------------------------------------

function codeLinks(item) {
  const code = (item.code || []).map((c) => c.vscode
    ? `<a href="${esc(c.vscode)}" title="${esc(c.where)}">⌘ ${esc(c.label)}</a>`
    : `<span title="set LAB_REPO_ROOT for clickable links">${esc(c.where)}</span>`);
  if (item.doc) {
    code.push(`<a class="why" href="#" data-guide="${esc(item.doc.label.split(" — ")[1])}">Why? (Guide)</a>`);
    if (item.doc.vscode) code.push(`<a class="why" href="${esc(item.doc.vscode)}">doc in VS Code</a>`);
  }
  return `<div class="links">${code.join("")}</div>`;
}

function step(n, cls, title, where, what, extra, item, k) {
  return `<div class="step ${cls}"><div class="n">${n}</div><div>
    <div class="t">${title} <span class="pill">${esc(where)}</span></div>
    <div class="w">${what}</div>
    ${extra ? `<details data-k="${esc(k)}"><summary>details</summary>${extra}</details>` : ""}
    ${item ? codeLinks(item) : ""}</div></div>`;
}

function stepsView(id, rows, temporal, kafka) {
  const meta = S.meta;
  const idem = (rows.idempotency_keys || [])[0];
  const order = (rows.orders || [])[0];
  const items = rows.order_items || [];
  const outbox = Array.isArray(rows["outbox (order_db)"]) ? rows["outbox (order_db)"] : [];
  const history = rows.order_status_history || [];
  const tsteps = temporal.steps || [];
  const firstActivity = tsteps.find((s) => s.kind === "activity");
  const byId = Object.fromEntries(meta.steps.map((s) => [s.id, s]));
  const out = [];
  let n = 0;
  const add = (id, cls, what, extra, title) => {
    const s = byId[id];
    out.push(step(++n, cls, esc(title || s.title), s.where, what, extra, s, id));
  };

  out.push(`<div class="section-title">Request path — synchronous, inside POST /orders</div>`);
  add("client_key", idem ? "done" : "", idem ? `Key <code>${esc(idem.key)}</code> sent as the <code>Idempotency-Key</code> header.` : esc(byId.client_key.what));
  add("gateway", order ? "done" : "", esc(byId.gateway.what));
  add("route", idem ? "done" : "", idem ? `request_hash <code>${esc(String(idem.request_hash).slice(0, 16))}…</code> — SHA-256 of the canonical JSON body.` : esc(byId.route.what),
    idem ? `<pre>${pretty({ key: idem.key, request_hash: idem.request_hash })}</pre>` : "");
  add("claim", idem ? "done" : "", idem ? `Row (user_id, key) owned; now <b>${esc(idem.state)}</b>. ${esc(byId.claim.what)}` : esc(byId.claim.what),
    idem ? `<pre>${pretty(idem)}</pre>` : "");
  add("snapshot", items.length ? "done" : "", items.length ? `${items.length} line(s) frozen from catalog. The client never sends a price.` : esc(byId.snapshot.what),
    items.length ? table(items) : "");
  const created = outbox.find((e) => e.event_type === "order.created");
  add("persist", order ? "done" : "", order
    ? `Order <b>${esc(order.order_number)}</b> pending, history row, outbox row <code>order.created</code>${created ? ` (event ${short(created.event_id)})` : ""}, key completed with response ${esc(idem?.response_status)} — one commit.`
    : esc(byId.persist.what), order ? `<pre>${pretty(order)}</pre>` : "");
  const started = tsteps.find((s) => s.kind === "workflow_started");
  add("start", order?.workflow_run_id ? "done" : order ? "run" : "", order?.workflow_run_id
    ? `Workflow <code>order-${short(id)}…</code> run <code>${short(order.workflow_run_id)}</code> started ${esc(time(started?.at))}. The HTTP reply (202) goes back now; everything below is asynchronous.`
    : order ? "No run id yet: Temporal was unreachable. resume_unstarted_orders (Celery Beat, every minute) starts it after 30 s." : esc(byId.start.what),
    started ? `<pre>${pretty(started.input)}</pre>` : "");

  out.push(`<div class="section-title">Saga — order-worker runs OrderWorkflow.run (asynchronous)</div>`);
  add("worker", firstActivity ? "done" : started ? "run" : "", firstActivity
    ? `Task queue <code>${esc(temporal.workflow?.task_queue)}</code>. Each row below is one <code>workflow.execute_activity</code>, recorded in Temporal history.`
    : esc(byId.worker.what));
  if (!temporal.found) out.push(`<p class="hint">No Temporal history: ${esc((temporal.errors || []).join("; ") || "not started")}</p>`);

  for (const t of tsteps) {
    if (t.kind === "activity") {
      const a = meta.activities[t.activity] || { what: "", code: [] };
      const cls = { completed: "done", failed: "fail", timed_out: "fail", canceled: "fail" }[t.status] || "run";
      const target = t.activity === "set_order_status" && t.input?.status ? ` → ${t.input.status}` : "";
      const tries = t.attempt > 1 ? ` <span class="pill amber">attempt ${t.attempt}</span>` : "";
      const undo = a.compensation ? ` <span class="pill violet">compensation</span>` : "";
      const why = t.failure ? `<div class="w" style="color:var(--red)">✗ ${esc(t.failure.cause?.type || t.failure.type || "")} ${esc(t.failure.cause?.message || t.failure.message)}</div>`
        : t.last_failure ? `<div class="w" style="color:var(--amber)">last failure: ${esc(t.last_failure.cause?.message || t.last_failure.message)}</div>` : "";
      out.push(step(++n, a.compensation && cls === "done" ? "undo" : cls, `${esc(t.activity)}${esc(target)}${tries}${undo}`, `activity · ${t.status}`,
        esc(a.what) + why, `<pre>${pretty({ input: t.input, result: t.result, failure: t.failure, start_to_close: t.start_to_close, retry_policy: t.retry_policy })}</pre>`, a, `act-${t.event_id}`));
    } else if (t.kind === "signal") {
      out.push(step(++n, "done", `signal ${esc(t.name)}`, "Temporal", esc(byId.cancel.what), `<pre>${pretty(t.input)}</pre>`, byId.cancel, `sig-${t.event_id}`));
    } else if (t.kind === "workflow_closed") {
      out.push(step(++n, t.status === "COMPLETED" ? "done" : "fail", `Workflow ${esc(t.status.toLowerCase())} → ${esc(JSON.stringify(t.result))}`, "Temporal", "The saga finished. Its full history stays in Temporal for 7 days.", "", null, "closed"));
    }
  }

  out.push(`<div class="section-title">Events — outbox → relay → Kafka → consumers</div>`);
  const pub = outbox.map((e) => `<span class="pill ${e.published_at ? "green" : "amber"}">${esc(e.event_type)} ${e.published_at ? "✓ published" : "… waiting"}</span>`).join(" ");
  add("relay", outbox.length && outbox.every((e) => e.published_at) ? "done" : outbox.length ? "run" : "",
    `${outbox.length} outbox row(s) in order_db: ${pub || "none"}`, outbox.length ? table(outbox) : "");
  const events = kafka.events || [];
  const consumed = events.map((e) => `<span class="pill">${esc(e.envelope?.event_type || e.topic)}</span> ${chips(e.consumed_by)}`).join("<br>");
  add("consumers", events.length ? "done" : "", events.length ? consumed : "No Kafka messages for this order yet.", "");
  return out.join("");
}

function chips(consumed) {
  const entries = Object.entries(consumed || {});
  if (!entries.length) return '<span class="hint">no group has this topic</span>';
  return entries.map(([g, ok]) => `<span class="pill ${ok ? "green" : "amber"}">${esc(g)} ${ok ? "✓" : "…"}</span>`).join(" ");
}

function table(list) {
  if (!Array.isArray(list)) return `<pre>${pretty(list)}</pre>`;
  if (!list.length) return '<p class="hint">no rows</p>';
  const cols = Object.keys(list[0]);
  const cell = (v) => (v !== null && typeof v === "object" ? `<code>${esc(JSON.stringify(v))}</code>` : esc(v));
  return `<div class="scroll"><table><tr>${cols.map((c) => `<th>${esc(c)}</th>`).join("")}</tr>${list.map((r) => `<tr>${cols.map((c) => `<td>${cell(r[c])}</td>`).join("")}</tr>`).join("")}</table></div>`;
}

function rowsView(rows) {
  return `<p class="hint">Read-only queries the lab server runs. The same tables are in Adminer
    (server <code>postgres</code>, user <code>order_role</code> / <code>inventory_role</code>).</p>` +
    Object.entries(rows).map(([name, list]) => `<div class="section-title">${esc(name)}</div>${list && list.error ? `<p class="hint">${esc(list.error)}</p>` : table(list)}`).join("");
}

function temporalView(t) {
  if (!t.found) return `<p class="hint">Not found. ${esc((t.errors || []).join("; "))}</p>`;
  const list = (t.steps || []).map((s) => ({
    event: s.event_id, kind: s.kind, name: s.activity || s.name || s.status || "", status: s.status || "", attempt: s.attempt || "",
    at: time(s.scheduled_at || s.at), closed: time(s.closed_at), failure: s.failure ? (s.failure.cause?.message || s.failure.message) : "",
  }));
  return `<p class="hint">${t.event_count} history events from ${esc(t.source)}; workflow <b>${esc(t.workflow?.status)}</b>.
    The same history, unabridged, is in the Temporal UI.</p>${table(list)}`;
}

function kafkaTable(events, k) {
  if (!events.length) return '<p class="hint">No messages.</p>';
  return `<table><tr><th>time</th><th>topic</th><th>p/offset</th><th>key</th><th>event</th><th>consumed by</th></tr>${events.slice().reverse().map((e, i) => `
    <tr><td>${esc(time(e.timestamp))}</td><td>${esc(e.topic)}${e.dlq ? ' <span class="pill red">DLQ</span>' : ""}</td><td>${e.partition}/${e.offset}</td>
    <td title="${esc(e.key)}">${esc(short(e.key))}</td><td>${esc(e.envelope?.event_type || e.decode_error || "")}</td><td>${chips(e.consumed_by)}</td></tr>
    <tr><td colspan="6"><details data-k="${k}-${esc(e.topic)}-${e.partition}-${e.offset}"><summary>envelope and headers</summary><pre>${pretty({ headers: e.headers, envelope: e.envelope, raw: e.raw })}</pre></details></td></tr>`).join("")}</table>`;
}

// --- HTTP log ------------------------------------------------------------------

function addLog(e) {
  S.log.unshift(e);
  S.log = S.log.slice(0, 150);
  renderLog();
}

function renderLog() {
  $("#log").innerHTML = S.log.map((e, i) => {
    const h = e.respHeaders || {};
    const marks = [
      e.sent?.["Idempotency-Key"] ? `<span class="pill blue">key ${esc(short(e.sent["Idempotency-Key"]))}…</span>` : "",
      h["idempotency-replayed"] ? '<span class="pill violet">Idempotency-Replayed: true</span>' : "",
      h["retry-after"] ? `<span class="pill amber">Retry-After: ${esc(h["retry-after"])}</span>` : "",
      e.resp?.order_id ? `<span class="pill">order ${esc(short(e.resp.order_id))}</span>` : "",
      e.note ? `<span class="hint">${esc(e.note)}</span>` : "",
    ].join(" ");
    const sent = { ...e.sent };
    if (sent.Authorization) sent.Authorization = "Bearer …";
    const body = e.path === "/api/v1/auth/login" ? { email: e.body?.email, password: "…" } : e.body;
    return `<div class="logitem"><div class="head"><span class="status s${String(e.status)[0]}">${e.status || "ERR"}</span>
      <b>${esc(e.method)}</b> <code>${esc(e.path)}</code> <span class="hint">${esc(time(e.at))} · ${e.ms ?? "—"} ms</span> ${marks}
      ${h["x-request-id"] ? `<button class="ghost tiny" data-xtrace="${i}" title="Everything this request caused, in every service">Trace</button>` : ""}</div>
      <details data-k="log-${e.at}-${i}"><summary>request and response</summary><pre>${pretty({ request: { headers: sent, body }, response: { headers: h, body: e.resp ?? e.error } })}</pre></details></div>`;
  }).join("");
}

// --- Kafka (all topics) ------------------------------------------------------------

async function loadKafka() {
  const k = await lab("/lab/kafka?limit=300");
  const f = $("#kfilter").value.trim().toLowerCase();
  const events = (k.events || []).filter((e) => !f || JSON.stringify([e.topic, e.key, e.envelope?.event_type, e.envelope?.payload]).toLowerCase().includes(f));
  $("#kstate").textContent = `tail ${k.state?.status}${k.state?.error ? " (" + k.state.error + ")" : ""} · ${k.count} messages held · ${k.groups_error || "offsets from every consumer group"}`;
  const open = new Set([...document.querySelectorAll("#kafka details[open]")].map((d) => d.dataset.k));
  $("#kafka").innerHTML = kafkaTable(events.slice(-200), "all");
  document.querySelectorAll("#kafka details").forEach((d) => { if (open.has(d.dataset.k)) d.open = true; });
}

// --- the guide ----------------------------------------------------------------------

const ORDER_DOC = "docs/order-flow-walkthrough.md";

async function loadGuide(path = ORDER_DOC) {
  S.doc = path;
  if ($("#doc-pick") && $("#doc-pick").value !== path) $("#doc-pick").value = path;
  if ($("#doc-vscode") && S.meta?.repo) $("#doc-vscode").href = `vscode://file${S.meta.repo}/${path}:1`;
  const md = await (await fetch(`/lab/doc?path=${encodeURIComponent(path)}`)).text();
  const el = $("#guide");
  if (window.marked) {
    el.innerHTML = marked.parse(md);
    el.querySelectorAll("a[href]").forEach((a) => {
      const href = a.getAttribute("href");
      if (/^(https?:|#|vscode:)/.test(href)) return;
      // Repo-relative code links in the doc open in VS Code at the line.
      const [path, frag] = href.split("#");
      const parts = (S.doc.replace(/[^/]+$/, "") + path).split("/");
      const stack = [];
      for (const p of parts) { if (p === "..") stack.pop(); else if (p && p !== ".") stack.push(p); }
      const line = frag && /^L(\d+)/.test(frag) ? frag.match(/^L(\d+)/)[1] : "1";
      if (S.meta.repo) a.href = `vscode://file${S.meta.repo}/${stack.join("/")}:${line}`;
    });
  } else {
    el.innerHTML = `<pre>${esc(md)}</pre>`;
  }
}

async function openGuide(heading, path = ORDER_DOC) {
  if (S.doc !== path) await loadGuide(path);
  switchTab("guide");
  const h = [...document.querySelectorAll("#guide h2, #guide h3")].find((x) => x.textContent.trim() === heading.trim());
  if (h) {
    h.scrollIntoView({ behavior: "smooth", block: "start" });
    h.classList.add("flash");
    setTimeout(() => h.classList.remove("flash"), 1500);
  }
}

// --- wiring -------------------------------------------------------------------------

function switchTab(name) {
  document.querySelectorAll(".tabs button").forEach((b) => b.classList.toggle("on", b.dataset.tab === name));
  document.querySelectorAll(".tab").forEach((t) => t.classList.toggle("on", t.id === `tab-${name}`));
  if (name === "kafka") loadKafka();
  if (name === "workflows" && window.loadWorkflows) window.loadWorkflows();
}

async function health() {
  const h = await lab("/lab/health").catch(() => ({ lab: "down" }));
  $("#health").innerHTML = Object.entries(h).map(([k, v]) => `<span class="${String(v).startsWith("ok") || String(v).startsWith("running") ? "ok" : "bad"}" title="${esc(v)}">${esc(k)}</span>`).join("");
}

function applyScenario() {
  const s = SCENARIOS.find((x) => x.id === $("#scenario").value);
  $("#token").value = s.token;
  $("#postcode").value = s.postcode;
  $("#scenario-help").textContent = s.help;
}

async function overstock() {
  if (!S.cart.length) return;
  const st = await stockOf(S.cart[0].variant_id);
  if (st) S.cart[0].quantity = Math.min(999, st.available + 1);
  renderCart();
  renderProducts();
}

async function onClick(ev) {
  if (window.flowsClick && (await window.flowsClick(ev))) return;
  const t = ev.target.closest("[data-add],[data-rm],[data-order],[data-act],[data-guide],[data-stock],.tabs button,.subtabs button");
  if (!t) return;
  if (t.dataset.add) return addToCart(t.dataset.p, t.dataset.add);
  if (t.dataset.rm) { S.cart.splice(+t.dataset.rm, 1); return renderCart(); }
  if (t.dataset.order) return selectOrder(t.dataset.order);
  if (t.dataset.stock) { ev.preventDefault(); await stockOf(t.dataset.stock); return renderProducts(); }
  if (t.dataset.guide) { ev.preventDefault(); return openGuide(t.dataset.guide, t.dataset.doc || ORDER_DOC); }
  if (t.dataset.tab) return switchTab(t.dataset.tab);
  if (t.dataset.sub) {
    document.querySelectorAll(".subtabs button").forEach((b) => b.classList.toggle("on", b === t));
    document.querySelectorAll(".sub").forEach((s) => s.classList.toggle("on", s.id === `sub-${t.dataset.sub}`));
    return;
  }
  if (t.dataset.act) {
    const id = S.selected;
    if (t.dataset.act === "cancel") await api("POST", `/api/v1/orders/${id}/cancel`, { body: { reason: "order lab" } });
    else if (t.dataset.act === "workflow") await api("GET", `/api/v1/orders/${id}/workflow`, { as: "admin" });
    else await api("POST", `/api/v1/orders/${id}/shipment/status`, { as: "admin", body: { status: t.dataset.act } });
    if (!S.tokens.admin && t.dataset.act !== "cancel") alert("Sign in as admin first (left panel).");
    switchTab("requests");
    loadTrace();
    loadOrders();
  }
}

function bind() {
  document.addEventListener("click", onClick);
  document.addEventListener("change", (ev) => {
    if (ev.target.dataset.qty) { S.cart[+ev.target.dataset.qty].quantity = Math.max(1, +ev.target.value); }
  });
  $("#filter").addEventListener("input", renderProducts);
  $("#kfilter").addEventListener("input", loadKafka);
  $("#login").onclick = () => login("customer", { email: $("#who").value, password: $("#pw").value });
  $("#login-admin").onclick = () => login("admin", { email: $("#admin-email").value, password: $("#admin-pw").value });
  $("#refresh-orders").onclick = loadOrders;
  $("#scenario").onchange = async () => { applyScenario(); if (SCENARIOS.find((s) => s.id === $("#scenario").value).overstock) await overstock(); };
  $("#scenario").innerHTML = SCENARIOS.map((s) => `<option value="${s.id}">${esc(s.label)}</option>`).join("");
  applyScenario();

  const expect = (name) => ($("#expect").textContent = "Expect: " + EXPECT[name]);
  $("#place").onclick = () => { expect("place"); const b = checkoutBody(); return checkout(b, intentKey(b), "place order"); };
  $("#retry").onclick = () => {
    expect("retry");
    if (!S.last?.key) return alert("Place an order first.");
    return checkout(S.last.body, S.last.key, "retry: same key, same body");
  };
  $("#lost").onclick = async () => {
    expect("lost");
    const b = checkoutBody();
    const key = intentKey(b);
    showKey(key);
    S.last = { key, body: b };
    await api("POST", "/api/v1/orders", { body: b, key, note: "request 1 — response 'lost' (the page ignores it)" });
    await sleep(300);
    return checkout(b, key, "request 2 — the client's retry, same key");
  };
  const parallel = async (n, note) => {
    const b = checkoutBody();
    const key = crypto.randomUUID();
    S.last = { key, body: b };
    showKey(key);
    await Promise.all(Array.from({ length: n }, (_, i) => api("POST", "/api/v1/orders", { body: b, key, note: `${note} ${i + 1}/${n}` })));
    await showClaim(key);
    const latest = S.log.find((e) => e.resp?.order_id);
    if (latest) selectOrder(latest.resp.order_id);
    loadOrders();
    switchTab("requests");
  };
  $("#double").onclick = () => { expect("double"); return parallel(2, "double click"); };
  $("#burst").onclick = () => { expect("burst"); return parallel(5, "burst"); };
  $("#reuse").onclick = () => {
    expect("reuse");
    if (!S.last?.key) return alert("Place an order first.");
    const b = structuredClone(S.last.body);
    b.items[0].quantity += 1;
    return api("POST", "/api/v1/orders", { body: b, key: S.last.key, note: "same key, other body" }).then(() => switchTab("requests"));
  };
  $("#newkey").onclick = () => { expect("newkey"); const b = S.last?.body || checkoutBody(); return checkout(b, crypto.randomUUID(), "new key, same cart"); };
  $("#nokey").onclick = () => { expect("nokey"); return api("POST", "/api/v1/orders", { body: checkoutBody(), note: "no Idempotency-Key" }).then(() => switchTab("requests")); };
  $("#cancel-race").onclick = async () => {
    expect("cancel-race");
    $("#token").value = "tok_flaky_2";
    const b = checkoutBody();
    const r = await checkout(b, intentKey(b), "place (tok_flaky_2)");
    if (r?.status === 202) {
      await sleep(1500); // the flaky charge retries from ~0.1 s to ~3 s: land inside it
      await api("POST", `/api/v1/orders/${r.resp.order_id}/cancel`, { body: { reason: "changed my mind" }, note: "cancel while charging" });
    }
  };
}

async function main() {
  bind();
  renderCart();
  S.meta = await lab("/lab/steps");
  const L = S.meta.links;
  $("#tools").innerHTML = [["Temporal UI", L.temporal_ui], ["Kafka UI", L.kafka_ui], ["Adminer (Postgres)", L.adminer], ["RabbitMQ", L.rabbitmq], ["MinIO", L.minio], ["API docs", L.api_docs]]
    .map(([n, u]) => `<a target="_blank" href="${esc(u)}">${n} ↗</a>`).join("");
  health();
  setInterval(health, 15000);
  if (window.flowsInit) await window.flowsInit();
  loadGuide();
  await loadProducts();
  await login("customer", { email: $("#who").value, password: $("#pw").value });
  // Poll the selected order and the Kafka tab while they are on screen.
  setInterval(() => { if ($("#auto").checked && S.selected && $("#tab-trace").classList.contains("on")) loadTrace(); }, 2500);
  setInterval(() => { if ($("#tab-kafka").classList.contains("on")) loadKafka(); }, 3000);
  setInterval(() => { if ($("#auto").checked) loadOrders(); }, 5000);
}

main();
