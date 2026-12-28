// Everything shown comes from the API, and some of it (URLs, response bodies) was chosen
// by someone else. So text only ever goes in through textContent, never as HTML.

const keyForm = document.getElementById("key-form");
const keyInput = document.getElementById("key");
const statusFilter = document.getElementById("status");
const notice = document.getElementById("notice");
const rows = document.getElementById("rows");
const more = document.getElementById("more");

const endpointUrls = new Map();
let nextBefore = null;
let generation = 0; // lets a newer load discard the answers to an older one

function element(tag, text, className) {
  const node = document.createElement(tag);
  if (text !== undefined) node.textContent = text;
  if (className) node.className = className;
  return node;
}

async function api(path, options = {}) {
  const key = sessionStorage.getItem("apiKey");
  const response = await fetch(path, {
    ...options,
    headers: { Authorization: `Bearer ${key}` },
  });
  const body = await response.json();
  if (!response.ok) throw new Error(body.error.message);
  return body;
}

function show(error) {
  notice.textContent = error.message;
}

async function load() {
  const mine = ++generation;
  rows.replaceChildren();
  more.hidden = true;
  nextBefore = null;
  notice.textContent = "Loading...";
  try {
    const endpoints = await api("/v1/endpoints");
    for (const endpoint of endpoints.data) endpointUrls.set(endpoint.id, endpoint.url);
    await loadPage(mine);
  } catch (error) {
    if (mine === generation) show(error);
  }
}

async function loadPage(mine) {
  const query = new URLSearchParams({ limit: "50" });
  if (statusFilter.value) query.set("status", statusFilter.value);
  if (nextBefore) query.set("before", nextBefore);
  const page = await api(`/v1/deliveries?${query}`);
  if (mine !== generation) return;

  for (const delivery of page.data) rows.append(row(delivery));
  nextBefore = page.next_before;
  more.hidden = nextBefore === null;
  notice.textContent = rows.children.length ? "" : "No deliveries.";
}

function row(delivery) {
  const tr = element("tr");

  const open = element("button", delivery.id.slice(0, 8), "link");
  open.type = "button";
  open.title = "Show attempts";
  open.addEventListener("click", () => toggle(tr, delivery.id).catch(show));
  const id = element("td", undefined, "id");
  id.append(open);

  const actions = element("td");
  if (delivery.status !== "pending") {
    const replay = element("button", "Replay");
    replay.type = "button";
    replay.addEventListener("click", async () => {
      replay.disabled = true;
      try {
        await api(`/v1/deliveries/${delivery.id}/replay`, { method: "POST" });
        await load();
      } catch (error) {
        replay.disabled = false;
        show(error);
      }
    });
    actions.append(replay);
  }

  tr.append(
    id,
    element("td", delivery.status, delivery.status),
    element("td", endpointUrls.get(delivery.endpoint_id) ?? delivery.endpoint_id, "endpoint"),
    element("td", String(delivery.attempt_count)),
    element("td", new Date(delivery.created_at).toLocaleString()),
    actions,
  );
  return tr;
}

async function toggle(tr, deliveryId) {
  if (tr.nextElementSibling?.classList.contains("details")) {
    tr.nextElementSibling.remove();
    return;
  }
  const delivery = await api(`/v1/deliveries/${deliveryId}`);
  if (tr.nextElementSibling?.classList.contains("details")) return; // clicked twice

  const cell = element("td");
  cell.colSpan = 6;
  if (delivery.attempts.length === 0) cell.append(element("p", "No attempts yet."));
  for (const attempt of delivery.attempts) {
    const result = attempt.status_code ?? attempt.error;
    const when = new Date(attempt.created_at).toLocaleString();
    cell.append(element("div", `#${attempt.attempt_no}  ${result}  ${attempt.latency_ms} ms  ${when}`));
    if (attempt.response_body) cell.append(element("pre", attempt.response_body));
  }
  const details = element("tr", undefined, "details");
  details.append(cell);
  tr.after(details);
}

keyForm.addEventListener("submit", (event) => {
  event.preventDefault();
  sessionStorage.setItem("apiKey", keyInput.value.trim()); // gone when the tab closes
  load();
});

statusFilter.addEventListener("change", () => {
  if (sessionStorage.getItem("apiKey")) load();
});

more.addEventListener("click", () => loadPage(generation).catch(show));

if (sessionStorage.getItem("apiKey")) {
  keyInput.value = sessionStorage.getItem("apiKey");
  load();
}
