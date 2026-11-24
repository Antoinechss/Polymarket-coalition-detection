"use strict";

// What each color means. The hex values live in style.css.
const NODE_ROLES = [
  { role: "wallet", label: "Wallet that bet", token: "--node-wallet" },
  { role: "shared", label: "Shared address", token: "--node-shared" },
  { role: "funder", label: "Funder or cash-out address", token: "--node-funder" },
  { role: "hub", label: "Service (exchange, bridge…)", token: "--node-hub", toggle: true },
];
const LINK_KINDS = [
  { kind: "direct", label: "Direct transfer", token: "--link-direct" },
  { kind: "relay_in", label: "Bridged in through Relay", token: "--link-relay-in" },
  { kind: "relay_out", label: "Cashed out through Relay", token: "--link-relay-out" },
  { kind: "parent", label: "Funder's funder", token: "--link-parent" },
];
const REFRESH_MS = 10000;

const state = {
  tokenId: new URLSearchParams(location.search).get("token_id"),
  version: null,
  data: null,
  showHubs: false,
  kinds: new Set(LINK_KINDS.map((k) => k.kind)),
  positions: new Map(), // Keeps nodes where they are when new data arrives
  fitPending: true,     // Frame the whole graph once, after a market is first drawn
  selectedGroup: null,  // Key of the linked group being highlighted
  groupNumbers: new Map(),
};

const el = document.getElementById("graph");
const marketSelect = document.getElementById("market");
const statusEl = document.getElementById("status");

// ---------- small helpers ----------

const color = (token) => getComputedStyle(document.documentElement).getPropertyValue(token).trim();
const usd = new Intl.NumberFormat("en-US", { style: "currency", currency: "USD", maximumFractionDigits: 0 });
const when = (ts) => new Date(ts * 1000).toISOString().slice(0, 16).replace("T", " ") + " UTC";
const short = (address) => (address.length > 14 ? `${address.slice(0, 6)}…${address.slice(-4)}` : address);
const escapeHtml = (value) =>
  String(value ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c]);

const outsideSelection = (item) => state.selectedGroup !== null && item.group !== state.selectedGroup;

function nodeToken(node) {
  if (outsideSelection(node)) return "--dimmed";
  if (node.role === "hub") return "--node-hub";
  if (node.shared) return "--node-shared";
  return node.role === "wallet" ? "--node-wallet" : "--node-funder";
}

function openUrl(url) {
  if (url) window.open(url, "_blank", "noopener");
}

// ---------- tooltips ----------

function nodeTooltip(node) {
  const rows = [];
  if (node.role === "wallet") {
    rows.push(`Bet ${usd.format(node.buy_usdc)} on this outcome (rank ${node.rank} by size)`);
    if (!node.traced) rows.push("Funding not traced yet");
    if (node.partial) rows.push("Very large history: only the transfers closest to the bet were read");
  }
  if (node.group) rows.push(`Linked group #${state.groupNumbers.get(node.group)}`);
  if (node.label) rows.push(escapeHtml(node.label));
  if (node.funds) rows.push(`Funded ${node.funds} mapped wallet(s), directly or one step away`);
  if (node.cashouts) rows.push(`Received cash-outs from ${node.cashouts} mapped wallet(s)`);
  if (node.sent_usd) rows.push(`Sent ${usd.format(node.sent_usd)} on this map`);
  if (node.received_usd) rows.push(`Received ${usd.format(node.received_usd)} on this map`);
  rows.push(`Chain: ${escapeHtml(node.chain)}`);
  const title = NODE_ROLES.find((r) => r.role === (node.shared ? "shared" : node.role)).label;
  return `<div class="tip-title">${title}</div><div class="tip-mono">${escapeHtml(node.id)}</div>` +
    rows.map((r) => `<div class="tip-row">${r}</div>`).join("");
}

function linkTooltip(link) {
  const kind = LINK_KINDS.find((k) => k.kind === link.kind).label;
  const [, otherChain] = link.via.split(":");
  const route = link.via.startsWith("relay:") && link.via !== "relay:unresolved" ? ` (other side: ${escapeHtml(otherChain)})` : "";
  const period = link.first_ts === link.last_ts ? when(link.first_ts) : `${when(link.first_ts)} → ${when(link.last_ts)}`;
  return `<div class="tip-title">${kind}${route}</div>` +
    `<div class="tip-row">${usd.format(link.amount_usd)} in ${link.transfers} transfer(s)</div>` +
    `<div class="tip-row">${period}</div>` +
    `<div class="tip-row tip-mono">${escapeHtml(short(link.source.id ?? link.source))} → ${escapeHtml(short(link.target.id ?? link.target))}</div>`;
}

// ---------- the 3D graph ----------

const Graph = ForceGraph3D()(el)
  .nodeId("id")
  .nodeVal((n) => (n.role === "wallet" ? Math.max(1, n.buy_usdc / 500) : 1)) // Volume follows money
  .nodeColor((n) => color(nodeToken(n)))
  .nodeOpacity(0.9)
  .nodeLabel(nodeTooltip)
  .linkColor((l) => color(outsideSelection(l) ? "--dimmed" : LINK_KINDS.find((k) => k.kind === l.kind).token))
  .linkWidth((l) => Math.min(2.5, Math.max(0.3, Math.log10(l.amount_usd + 1) / 2)))
  .linkOpacity(0.6)
  .linkDirectionalArrowLength(3)
  .linkDirectionalArrowRelPos(1)
  .linkLabel(linkTooltip)
  .onNodeClick((n) => openUrl(n.url))
  .onLinkClick((l) => openUrl(l.tx_url))
  .onNodeHover((n) => { el.style.cursor = n ? "pointer" : ""; })
  .onLinkHover((l) => { el.style.cursor = l ? "pointer" : ""; })
  .onEngineStop(() => {
    // Only the first time: refreshes must not move the camera while someone is exploring
    if (state.fitPending && Graph.graphData().nodes.length) {
      state.fitPending = false;
      Graph.zoomToFit(600, 40);
    }
  })
  .cooldownTime(6000)
  .showNavInfo(false);

function refreshColors() {
  Graph.nodeColor(Graph.nodeColor()); // Re-reads the CSS colors and the selection
  Graph.linkColor(Graph.linkColor());
}

function applyTheme() {
  Graph.backgroundColor(color("--surface"));
  refreshColors();
  renderLegends();
}

new ResizeObserver(() => Graph.width(el.clientWidth).height(el.clientHeight)).observe(el);
matchMedia("(prefers-color-scheme: dark)").addEventListener("change", applyTheme);

function showMessage(text) {
  let box = el.querySelector(".message");
  if (!text) {
    box?.remove();
    return;
  }
  if (!box) {
    box = document.createElement("div");
    box.className = "message";
    el.appendChild(box);
  }
  box.textContent = text;
}

function render() {
  const data = state.data;
  if (!data) return;

  state.groupNumbers = new Map(data.groups.map((g) => [g.key, g.number]));
  if (!state.groupNumbers.has(state.selectedGroup)) state.selectedGroup = null; // Group merged or gone

  const shownNodes = data.nodes.filter((n) => n.role !== "hub" || state.showHubs);
  const shownIds = new Set(shownNodes.map((n) => n.id));
  const links = data.links
    .filter((l) => state.kinds.has(l.kind) && shownIds.has(l.source) && shownIds.has(l.target))
    .map((l) => ({ ...l }));
  const linked = new Set(links.flatMap((l) => [l.source, l.target]));
  const nodes = shownNodes
    .filter((n) => n.role === "wallet" || linked.has(n.id))
    .map((n) => Object.assign(state.positions.get(n.id) || {}, n));
  nodes.forEach((n) => state.positions.set(n.id, n));

  Graph.graphData({ nodes, links });
  renderStats(data.stats);
  renderGroups(data.groups);
  renderShared(data.shared);
}

// ---------- side panel ----------

function renderStats(stats) {
  const items = [
    ["Wallets mapped", `${stats.traced} / ${stats.wallets}`],
    ["Linked groups", stats.groups],
    ["Shared addresses", stats.shared],
    ["Money flows", stats.links],
    ["Partial histories", stats.partial],
    ["Services", stats.hubs],
  ];
  const list = document.getElementById("stats");
  list.replaceChildren(...items.map(([label, value]) => {
    const box = document.createElement("div");
    const dt = document.createElement("dt");
    const dd = document.createElement("dd");
    dt.textContent = label;
    dd.textContent = value;
    box.append(dt, dd);
    return box;
  }));
}

function legendItem(token, label, isLine, checkbox) {
  const li = document.createElement("li");
  const wrapper = document.createElement(checkbox ? "label" : "span");
  wrapper.className = "item";
  const swatch = document.createElement("span");
  swatch.className = isLine ? "swatch line" : "swatch";
  swatch.style.background = color(token);
  swatch.setAttribute("aria-hidden", "true");
  const text = document.createElement("span");
  text.textContent = label;
  if (checkbox) wrapper.append(checkbox);
  wrapper.append(swatch, text);
  li.append(wrapper);
  return li;
}

function checkbox(checked, onChange) {
  const box = document.createElement("input");
  box.type = "checkbox";
  box.checked = checked;
  box.addEventListener("change", () => onChange(box.checked));
  return box;
}

function renderLegends() {
  document.getElementById("node-legend").replaceChildren(...NODE_ROLES.map((r) =>
    legendItem(r.token, r.label, false, r.toggle ? checkbox(state.showHubs, (on) => { state.showHubs = on; render(); }) : null)));

  document.getElementById("link-legend").replaceChildren(...LINK_KINDS.map((k) =>
    legendItem(k.token, k.label, true, checkbox(state.kinds.has(k.kind), (on) => {
      on ? state.kinds.add(k.kind) : state.kinds.delete(k.kind);
      render();
    }))));
}

function focusNode(id) {
  const node = Graph.graphData().nodes.find((n) => n.id === id);
  if (!node || node.x === undefined) return;
  const distance = 120;
  const ratio = 1 + distance / (Math.hypot(node.x, node.y, node.z) || 1);
  Graph.cameraPosition({ x: node.x * ratio, y: node.y * ratio, z: node.z * ratio }, node, 1200);
}

function emptyRow(body) {
  const row = document.createElement("tr");
  const cell = document.createElement("td");
  cell.colSpan = 3;
  cell.className = "empty";
  cell.textContent = "None yet";
  row.append(cell);
  body.replaceChildren(row);
}

function selectGroup(key) {
  state.selectedGroup = state.selectedGroup === key ? null : key; // A second click clears it
  refreshColors();
  renderGroups(state.data.groups);
  if (state.selectedGroup !== null) Graph.zoomToFit(800, 60, (n) => n.group === key);
}

function renderGroups(groups) {
  const body = document.getElementById("groups");
  document.getElementById("show-all").hidden = state.selectedGroup === null;
  if (!groups.length) {
    emptyRow(body);
    return;
  }
  body.replaceChildren(...groups.map((g) => {
    const row = document.createElement("tr");
    const name = document.createElement("td");
    const button = document.createElement("button");
    button.type = "button";
    button.textContent = `#${g.number}`;
    button.title = `Highlight group #${g.number}: ${g.wallets.map(short).join(", ")}`;
    button.setAttribute("aria-pressed", String(g.key === state.selectedGroup));
    button.addEventListener("click", () => selectGroup(g.key));
    name.append(button);
    const count = document.createElement("td");
    count.textContent = g.wallets.length;
    const bet = document.createElement("td");
    bet.textContent = usd.format(g.buy_usdc);
    row.append(name, count, bet);
    return row;
  }));
}

function renderShared(shared) {
  const body = document.getElementById("shared");
  if (!shared.length) {
    emptyRow(body);
    return;
  }
  body.replaceChildren(...shared.map((s) => {
    const row = document.createElement("tr");
    const name = document.createElement("td");
    const button = document.createElement("button");
    button.type = "button";
    button.textContent = short(s.id);
    button.title = `Show ${s.id} in the graph`;
    button.addEventListener("click", () => focusNode(s.id));
    name.append(button);
    const funds = document.createElement("td");
    funds.textContent = s.funds || "–";
    const cashouts = document.createElement("td");
    cashouts.textContent = s.cashouts || "–";
    row.append(name, funds, cashouts);
    return row;
  }));
}

// ---------- data loading ----------

async function loadMarkets() {
  const response = await fetch("/markets");
  if (!response.ok) throw new Error((await response.json()).detail);
  const markets = await response.json();

  if (!markets.length) {
    showMessage("No market mapped yet. Run the backfill or the resolver service.");
    return;
  }
  if (!state.tokenId || !markets.some((m) => m.token_id === state.tokenId)) {
    state.tokenId = markets[0].token_id;
  }
  marketSelect.replaceChildren(...markets.map((m) => {
    const option = document.createElement("option");
    option.value = m.token_id;
    const name = m.title ? `${m.title} · ${m.outcome}` : `Token ${short(m.token_id)}`;
    option.textContent = `${name} (${m.traced}/${m.wallets} mapped)`;
    option.selected = m.token_id === state.tokenId;
    return option;
  }));
}

async function loadGraph() {
  if (!state.tokenId) return;
  const response = await fetch(`/graph?token_id=${encodeURIComponent(state.tokenId)}`);
  if (!response.ok) throw new Error((await response.json()).detail);
  const data = await response.json();
  if (data.version !== state.version) {
    state.version = data.version;
    state.data = data;
    showMessage(null);
    render();
  }
}

async function refresh() {
  try {
    await loadMarkets();
    await loadGraph();
    statusEl.textContent = `Updated ${new Date().toLocaleTimeString()} · refreshes every 10 s`;
  } catch (error) {
    statusEl.textContent = `Could not refresh: ${error.message}`;
  }
}

marketSelect.addEventListener("change", () => {
  state.tokenId = marketSelect.value;
  state.version = null;
  state.positions.clear();
  state.fitPending = true;
  state.selectedGroup = null;
  history.replaceState(null, "", `?token_id=${encodeURIComponent(state.tokenId)}`);
  refresh();
});

document.getElementById("show-all").addEventListener("click", () => selectGroup(state.selectedGroup));

applyTheme();
refresh();
setInterval(refresh, REFRESH_MS);
