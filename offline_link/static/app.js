const $ = (id) => document.getElementById(id);

const CLIENT_KEY = "offline_link_client_v1";

let me = null;
let peers = [];
let selectedTo = "";
let clientId = localStorage.getItem(CLIENT_KEY);

function ensureClientId() {
  if (!clientId) {
    clientId =
      (crypto.randomUUID && crypto.randomUUID()) ||
      `web-${Date.now()}-${Math.random().toString(16).slice(2)}`;
    localStorage.setItem(CLIENT_KEY, clientId);
  }
  return clientId;
}

async function api(path, options = {}) {
  const headers = new Headers(options.headers || {});
  headers.set("X-Client-Id", ensureClientId());
  if (options.body && !(options.body instanceof FormData) && !headers.has("Content-Type")) {
    headers.set("Content-Type", "application/json");
  }
  const res = await fetch(path, { ...options, headers });
  if (!res.ok) {
    const err = await res.json().catch(() => ({}));
    throw new Error(err.error || res.statusText);
  }
  return res.json();
}

function shortId(id) {
  return id ? `${id.slice(0, 8)}…` : "";
}

function fmtTime(ts) {
  try {
    return new Date(ts * 1000).toLocaleString();
  } catch {
    return "";
  }
}

function escapeHtml(str) {
  return String(str || "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;");
}

async function registerIfNeeded() {
  ensureClientId();
  const savedName = localStorage.getItem("offline_link_name");
  me = await api("/api/register", {
    method: "POST",
    body: JSON.stringify({
      device_id: clientId,
      display_name: savedName || undefined,
    }),
  });
  localStorage.setItem("offline_link_name", me.display_name);
}

async function loadMe() {
  me = await api("/api/me");
  $("displayName").value = me.display_name || "";
  $("isHub").checked = !!me.is_hub;
  $("isFerry").checked = !!me.is_ferry;
  $("ferryCorridor").value = me.ferry_corridor || "";
  $("deviceId").textContent = `This device ID: ${me.device_id}`;
}

async function loadStatus() {
  const status = await api("/api/status");
  const active = status.active;
  const transports = status.transports || [];
  const wifi = transports.find((t) => t.name === "wifi_lan");
  const bt = transports.find((t) => t.name === "bluetooth_ble");
  const btText = bt ? (bt.available ? "BT on" : "BT off") : "BT n/a";
  const wifiDown = wifi && !wifi.available;
  const help = $("noWifiHelp");
  // Keep iPhone/no-cellular instructions visible; emphasize when Wi‑Fi is down
  if (help) {
    help.classList.remove("hidden");
    help.classList.toggle("warn-strong", !!wifiDown);
  }

  if (active && active.available !== false && active.score > 0) {
    $("linkStatus").textContent = `Best: ${active.label} · ${status.online_clients || 0} online · ${btText}`;
    const match = (active.detail || "").match(/(\d+\.\d+\.\d+\.\d+):(\d+)/);
    if (match && $("phoneUrl")) {
      $("phoneUrl").textContent = `Phone URL (same hotspot/Wi‑Fi): http://${match[1]}:${match[2]}`;
    } else if ($("phoneUrl") && wifiDown) {
      $("phoneUrl").textContent = "Wi‑Fi/LAN down — use phone hotspot (steps below), then reopen the new URL.";
    }
  } else {
    $("linkStatus").textContent = `No IP link · ${btText}`;
    if ($("phoneUrl")) {
      $("phoneUrl").textContent = "Turn on phone hotspot, join it from this Mac, then refresh for a new URL.";
    }
  }
}

async function loadPeers() {
  const data = await api("/api/peers");
  peers = data.peers || [];
  const list = $("peerList");
  const select = $("toId");
  list.innerHTML = "";
  select.innerHTML = "";

  if (!peers.length) {
    $("peerEmpty").style.display = "block";
    $("peerEmpty").textContent =
      "No other devices yet. Open this same URL on another phone/laptop and set a different name.";
  } else {
    $("peerEmpty").style.display = "none";
  }

  for (const peer of peers) {
    const li = document.createElement("li");
    if (peer.device_id === selectedTo) li.classList.add("active");
    li.innerHTML = `
      <div class="name">${escapeHtml(peer.display_name)}
        ${peer.online === false ? '<span class="badge">OFFLINE</span>' : '<span class="badge">ONLINE</span>'}
        ${peer.transport === "bluetooth_ble" || peer.link_label === "Bluetooth LE" ? '<span class="badge">BT</span>' : ""}
        ${peer.is_hub ? '<span class="badge">HUB</span>' : ""}
        ${peer.is_ferry ? '<span class="badge">FERRY</span>' : ""}
      </div>
      <div class="mono muted">${shortId(peer.device_id)} · ${escapeHtml(peer.link_label)}</div>
    `;
    li.onclick = () => {
      selectedTo = peer.device_id;
      select.value = peer.device_id;
      loadPeers();
    };
    list.appendChild(li);

    const opt = document.createElement("option");
    opt.value = peer.device_id;
    opt.textContent = `${peer.display_name} (${shortId(peer.device_id)})`;
    select.appendChild(opt);
  }

  if (selectedTo && peers.some((p) => p.device_id === selectedTo)) {
    select.value = selectedTo;
  } else if (peers[0]) {
    selectedTo = peers[0].device_id;
    select.value = selectedTo;
  }

  select.onchange = () => {
    selectedTo = select.value;
    loadPeers();
  };
}

async function loadMessages() {
  const data = await api("/api/messages");
  const inbox = $("inbox");
  const outbox = $("outbox");
  inbox.innerHTML = "";
  outbox.innerHTML = "";

  const inboxItems = data.inbox || [];
  if (!inboxItems.length) {
    inbox.innerHTML = `<li class="empty">No messages for this device yet. Messages sent to your name appear here.</li>`;
  }
  for (const msg of inboxItems) {
    const li = document.createElement("li");
    li.className = "bubble in";
    const body =
      msg.kind === "file"
        ? `File: ${msg.payload.filename || "?"} (${msg.payload.size || 0} bytes) → ${msg.payload.saved_as || ""}`
        : msg.payload.text || "(empty)";
    li.innerHTML = `
      <div class="msg-meta">Received · ${escapeHtml(msg.kind)} · <span class="mono">${shortId(msg.from_id)}</span></div>
      <div class="msg-body">${escapeHtml(body)}</div>
      <div class="msg-time">${fmtTime(msg.created_at)}</div>
    `;
    inbox.appendChild(li);
  }

  const outboxItems = (data.outbox || []).filter((m) => m.kind !== "ack");
  if (!outboxItems.length) {
    outbox.innerHTML = `<li class="empty">Messages you send from this device appear here.</li>`;
  }
  for (const msg of outboxItems) {
    const li = document.createElement("li");
    li.className = "bubble out";
    const body = msg.preview || "(no text)";
    li.innerHTML = `
      <div class="msg-meta">Sent · ${escapeHtml(msg.kind)} · <span class="mono">${shortId(msg.to_id)}</span></div>
      <div class="msg-body">${escapeHtml(body)}</div>
      <div class="status">${escapeHtml(msg.status)} — ${escapeHtml(msg.detail || "")}</div>
      <div class="msg-time">${fmtTime(msg.updated_at || msg.created_at)}</div>
    `;
    outbox.appendChild(li);
  }
}

async function openSharingSettings() {
  try {
    const res = await api("/api/open-sharing-settings", { method: "POST", body: "{}" });
    if (!res.ok) alert(res.error || "Could not open Sharing settings");
  } catch (err) {
    alert(err.message || "Could not open Sharing settings");
  }
}

async function saveIdentity() {
  const name = $("displayName").value.trim();
  me = await api("/api/me", {
    method: "POST",
    body: JSON.stringify({
      display_name: name,
      is_hub: $("isHub").checked,
      is_ferry: $("isFerry").checked,
      ferry_corridor: $("ferryCorridor").value,
    }),
  });
  localStorage.setItem("offline_link_name", me.display_name);
  await loadMe();
  await loadPeers();
}

async function sendMessage() {
  const to_id = $("toId").value;
  const text = $("text").value.trim();
  if (!to_id || !text) return alert("Pick another device and write a message.");
  await api("/api/messages", {
    method: "POST",
    body: JSON.stringify({
      to_id,
      text,
      urgent: $("urgent").checked,
    }),
  });
  $("text").value = "";
  await loadMessages();
}

async function sendFile() {
  const to_id = $("toId").value;
  const file = $("fileInput").files[0];
  if (!to_id || !file) return alert("Pick another device and a file.");
  const form = new FormData();
  form.append("to_id", to_id);
  form.append("file", file);
  const res = await fetch("/api/files", {
    method: "POST",
    headers: { "X-Client-Id": ensureClientId() },
    body: form,
  });
  if (!res.ok) {
    const err = await res.json().catch(() => ({}));
    return alert(err.error || "Upload failed");
  }
  $("fileInput").value = "";
  await loadMessages();
}

function connectWs() {
  const proto = location.protocol === "https:" ? "wss" : "ws";
  const ws = new WebSocket(
    `${proto}://${location.host}/ws?client_id=${encodeURIComponent(ensureClientId())}`
  );
  ws.onmessage = async () => {
    await Promise.all([loadPeers(), loadMessages(), loadStatus()]);
  };
  ws.onclose = () => setTimeout(connectWs, 2000);
}

async function boot() {
  $("saveIdentity").onclick = saveIdentity;
  $("sendMsg").onclick = sendMessage;
  $("sendFile").onclick = sendFile;
  $("refreshPeers").onclick = loadPeers;
  if ($("openSharing")) $("openSharing").onclick = openSharingSettings;
  await registerIfNeeded();
  await loadMe();
  await loadStatus();
  await loadPeers();
  await loadMessages();
  connectWs();
  setInterval(() => {
    loadStatus();
    loadPeers();
    loadMessages();
  }, 4000);
}

boot().catch((err) => {
  console.error(err);
  alert("Failed to start Offline Link UI: " + err.message);
});
