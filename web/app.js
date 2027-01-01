const EVENT_ID = "11111111-1111-1111-1111-111111111111";
let activeReservationId = "";

const el = (id) => document.getElementById(id);

function uid(prefix) {
  return `${prefix}-${Date.now()}-${Math.random().toString(16).slice(2, 8)}`;
}

function logLine(message, level = "info") {
  const row = document.createElement("div");
  row.className = `log-line log-${level}`;
  const ts = new Date().toLocaleTimeString();
  row.textContent = `[${ts}] ${message}`;
  el("log").prepend(row);
}

function setActiveReservation(id) {
  activeReservationId = id || "";
  el("active-res-id").textContent = activeReservationId
    ? activeReservationId.slice(0, 8) + "..."
    : "none";
}

function connectSSE() {
  const badge = el("sse-badge");
  const source = new EventSource(`/events/${EVENT_ID}/stream`);

  source.onopen = () => {
    badge.textContent = "SSE: live";
    badge.className = "badge badge-ok";
    logLine("Connected to Redis Pub/Sub SSE stream.", "ok");
  };

  source.addEventListener("seats", (event) => {
    el("metric-seats").textContent = event.data;
    logLine(`SSE push -> available_seats = ${event.data}`, "info");
    refreshState();
  });

  source.onerror = () => {
    badge.textContent = "SSE: reconnecting...";
    badge.className = "badge badge-muted";
  };
}

async function refreshState() {
  const res = await fetch("/demo/state");
  if (!res.ok) return;
  const data = await res.json();

  el("instance-badge").textContent = `instance: ${data.instance_id}`;
  el("event-name").textContent = data.event.name;
  el("metric-seats").textContent = data.event.available_seats;
  el("m-held").textContent = data.reservations.held;
  el("m-paid").textContent = data.reservations.paid;
  el("m-expired").textContent = data.reservations.expired;
  el("m-pending").textContent = data.outbox.pending;
  el("m-published").textContent = data.outbox.published;
  el("m-retry").textContent = data.outbox.max_retry;
  el("m-webhooks").textContent = data.processed_webhooks;

  renderRecent(data.reservations.recent || []);
}

function renderRecent(rows) {
  const tbody = el("recent-body");
  if (!rows.length) {
    tbody.innerHTML = `<tr><td colspan="4" class="empty">No reservations yet.</td></tr>`;
    return;
  }
  tbody.innerHTML = rows
    .map(
      (r) => `
      <tr class="clickable" data-id="${r.id}" title="Click to select this reservation">
        <td><code>${r.id.slice(0, 8)}</code></td>
        <td>${r.user_id}</td>
        <td>${r.seats}</td>
        <td><span class="pill ${statusClass(r.status)}">${r.status}</span></td>
      </tr>`
    )
    .join("");

  tbody.querySelectorAll("tr.clickable").forEach((tr) => {
    tr.addEventListener("click", () => {
      setActiveReservation(tr.dataset.id);
      logLine(`Selected reservation ${tr.dataset.id.slice(0, 8)}...`, "info");
    });
  });
}

function statusClass(status) {
  if (status === "PAID") return "pill-ok";
  if (status === "HELD") return "pill-warn";
  return "pill-muted";
}

async function resetDemo() {
  const res = await fetch("/demo/reset", { method: "POST" });
  if (res.ok) {
    setActiveReservation("");
    logLine("Reset seeded event back to 5 seats.", "ok");
    await refreshState();
  }
}

async function runSingleHold() {
  const res = await fetch("/reservations", {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      "X-User-ID": "user-a",
      "Idempotency-Key": uid("idem-single"),
    },
    body: JSON.stringify({
      event_id: EVENT_ID,
      user_email: "user-a@example.com",
      seats: 1,
    }),
  });
  const data = await res.json();
  if (res.status === 201) {
    setActiveReservation(data.id);
    logLine(`POST /reservations -> 201 Created (id=${data.id.slice(0, 8)}...)`, "ok");
  } else {
    logLine(`POST /reservations -> ${res.status} (${data.error || "error"})`, "warn");
  }
  await refreshState();
}

async function runIDORCheck() {
  if (!activeReservationId) {
    logLine("Create or click a reservation first to test IDOR.", "warn");
    return;
  }

  const ownerRes = await fetch(`/reservations/${activeReservationId}`, {
    headers: { "X-User-ID": "user-a" },
  });
  const ownerBody = await ownerRes.json();
  logLine(
    `GET /reservations/${activeReservationId.slice(0, 8)} as user-a -> ${ownerRes.status} (ticket_code=${ownerBody.ticket_code || "hidden"})`,
    ownerRes.status === 200 ? "ok" : "warn"
  );

  const otherRes = await fetch(`/reservations/${activeReservationId}`, {
    headers: { "X-User-ID": "user-b" },
  });
  logLine(
    `GET /reservations/${activeReservationId.slice(0, 8)} as user-b -> ${otherRes.status} (anti-enumeration)`,
    otherRes.status === 404 ? "ok" : "err"
  );
}

async function runOversellBurst() {
  await resetDemo();
  logLine("Firing 100 concurrent POST /reservations requests...", "info");

  const requests = Array.from({ length: 100 }, (_, i) =>
    fetch("/reservations", {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "X-User-ID": `burst-user-${i}`,
        "Idempotency-Key": uid(`idem-burst-${i}`),
      },
      body: JSON.stringify({
        event_id: EVENT_ID,
        user_email: `burst-${i}@example.com`,
        seats: 1,
      }),
    }).then((r) => r.status)
  );

  const statuses = await Promise.all(requests);
  const created = statuses.filter((s) => s === 201).length;
  const conflict = statuses.filter((s) => s === 409).length;
  const other = statuses.length - created - conflict;

  logLine(
    `100-req burst done -> 201: ${created}, 409: ${conflict}, other: ${other}`,
    created === 5 && conflict === 95 ? "ok" : "err"
  );
  await refreshState();
}

async function runWebhookDemo(mode) {
  if (!activeReservationId) {
    logLine("Hold or select a reservation first before sending webhooks.", "warn");
    return;
  }

  const res = await fetch("/demo/webhooks/simulate", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ mode, reservation_id: activeReservationId }),
  });
  const data = await res.json();
  const statuses = (data.statuses || []).join(", ");
  const level =
    mode === "tampered" || mode === "expired"
      ? data.statuses?.[0] === 401 ? "ok" : "err"
      : data.statuses?.every((s) => s === 200) ? "ok" : "warn";

  logLine(`Webhook [${mode}] (${data.webhook_id}) -> HTTP [${statuses}]`, level);
  await refreshState();
}

async function runRateLimitBurst() {
  const user = uid("spam");
  const counts = {};
  for (let i = 1; i <= 12; i++) {
    const res = await fetch("/reservations", {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "X-User-ID": user,
        "Idempotency-Key": uid(`idem-rl-${i}`),
      },
      body: JSON.stringify({
        event_id: EVENT_ID,
        user_email: "spam@example.com",
        seats: 1,
      }),
    });
    counts[res.status] = (counts[res.status] || 0) + 1;
  }
  const summary = Object.entries(counts)
    .map(([code, n]) => `${code}: ${n}`)
    .join(", ");
  logLine(`Rate limit burst (12 reqs, limit 10/10s) -> ${summary}`, counts[429] > 0 ? "ok" : "warn");
  await refreshState();
}

function bindEvents() {
  el("btn-reset").addEventListener("click", resetDemo);
  el("btn-hold").addEventListener("click", runSingleHold);
  el("btn-idor").addEventListener("click", runIDORCheck);
  el("btn-oversell").addEventListener("click", runOversellBurst);
  el("btn-wh-valid").addEventListener("click", () => runWebhookDemo("valid"));
  el("btn-wh-tampered").addEventListener("click", () => runWebhookDemo("tampered"));
  el("btn-wh-expired").addEventListener("click", () => runWebhookDemo("expired"));
  el("btn-wh-dup").addEventListener("click", () => runWebhookDemo("duplicate"));
  el("btn-ratelimit").addEventListener("click", runRateLimitBurst);
  el("btn-clear-log").addEventListener("click", () => {
    el("log").innerHTML = "";
  });
}

bindEvents();
refreshState();
connectSSE();
setInterval(refreshState, 3000);
