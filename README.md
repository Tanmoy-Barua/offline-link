# Offline Link

Local-first messenger and file sharer that works **without internet**.

It picks the **best available local link** (Wi‑Fi / LAN / phone hotspot), discovers nearby Offline Link nodes, and can **relay messages through other users** (mesh jump / store-and-forward) toward an exact destination.

## Features (v1)

- Best-link status (Wi‑Fi / LAN / hotspot / Bluetooth LE)
- Peer discovery on the local network **and** nearby Bluetooth
- Per-phone/browser identity (not one shared account)
- Chat to a chosen device ID
- File send (up to 8MB; prefer Wi‑Fi for large files)
- Multi-hop relay with dedup, hop limits, and queue
- Hub / ferry roles for faster city routing
- Urgent text replication (extra copies)
- Outbox statuses: queued → relaying → in_transit → delivered (via ACK)

### iPhone with cellular data OFF (no Personal Hotspot)

Apple does not allow Personal Hotspot without cellular. Use the **Mac as the Wi‑Fi host** instead:

1. Mac: **System Settings → General → Sharing → Internet Sharing** → share **to Wi‑Fi** (set name/password) → turn it ON.
2. iPhone: Wi‑Fi ON, cellular OFF → join the Mac’s Wi‑Fi.
3. iPhone Safari: open the Offline Link URL shown on the Mac (e.g. `http://192.168.x.x:8765`).

No internet required — only a local Wi‑Fi link between Mac and phones.

### When Wi‑Fi is turned off

The phone browser URL (`http://192.168…`) **needs a local network**. Switching Wi‑Fi fully off cuts that link.

Bluetooth LE still links nearby **Offline Link apps on computers** without Wi‑Fi. A native iPhone Bluetooth/Multipeer app would be needed for zero-Wi‑Fi iPhone messaging.

## Quick start

```bash
cd ~/Projects/offline-link
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python run.py
```

Allow **Bluetooth** if macOS/Windows asks. Disable with `python run.py --no-bluetooth`.

Open the printed URL (example `http://192.168.x.x:8765`) on this machine or any phone on the **same Wi‑Fi / hotspot**.

### Bluetooth notes

- Works between computers running Offline Link (BLE, roughly **~10 meters**).
- Connectivity manager prefers **Wi‑Fi when available**, then falls back to Bluetooth.
- Phone **browsers** cannot fully run the BLE mesh yet — phones should join via Wi‑Fi/hotspot URL. Native phone Bluetooth apps can come later.
- On macOS: System Settings → Privacy & Security → Bluetooth → allow Terminal/Python if prompted.

### Two nodes on one computer (mesh demo)

```bash
# Terminal 1
python run.py --port 8765 --discovery-port 8766 --data-dir ./data/a

# Terminal 2
python run.py --port 8775 --discovery-port 8766 --data-dir ./data/b
```

Open both UIs, set different names, send a message from A to B.

### Three-node relay idea

Run three instances with unique `--port` / `--data-dir` values sharing the same `--discovery-port`. Mark the middle one as a **Hub**. Send from A to C; if A and C are isolated in a real deployment, B relays. On one machine they all see each other directly; true multi-hop shines across separate networks/hotspots as the user base grows.

## Offline test

1. Turn on a phone **hotspot** (cellular data can be off).
2. Join that hotspot from other devices.
3. Run Offline Link on one laptop; open its LAN URL on phones.
4. Disable internet / leave airplane mode with Wi‑Fi to hotspot on — messaging still works.

## How city jumps work

Messages are addressed to a destination device ID. Intermediate Offline Link users store and forward packets. Hubs, ferries, contact history, and urgent replicas reduce waiting. City-to-city delivery still needs people/devices between you — denser hubs make it faster.

## Project layout

- `run.py` — start the node
- `offline_link/connectivity.py` — best-link manager
- `offline_link/transports/` — Wi‑Fi/LAN transport
- `offline_link/mesh/` — packets, SQLite store, router
- `offline_link/server.py` — HTTP + WebSocket API
- `offline_link/static/` — web UI

## Notes

- Bluetooth / LoRa transports are not shipped yet; the transport interface is ready for them.
- Relayed payloads are not end-to-end encrypted in v1 — do not send secrets yet.
- Discovery uses UDP broadcast; some guest Wi‑Fi networks block client-to-client traffic.
