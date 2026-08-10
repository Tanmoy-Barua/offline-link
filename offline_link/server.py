from __future__ import annotations

import base64
import json
import time
import uuid
from pathlib import Path
from typing import Any

from aiohttp import WSMsgType, web

from offline_link.connectivity import ConnectivityManager
from offline_link.identity import Identity, IdentityStore
from offline_link.mesh.packet import MeshPacket
from offline_link.mesh.router import MeshRouter
from offline_link.mesh.store import MeshStore
from offline_link.transports.bluetooth_ble import BluetoothBleTransport
from offline_link.transports.wifi_lan import WifiLanTransport


STATIC_DIR = Path(__file__).resolve().parent / "static"


class AppState:
    def __init__(
        self,
        identity: Identity,
        identity_store: IdentityStore,
        connectivity: ConnectivityManager,
        store: MeshStore,
        router: MeshRouter,
        data_dir: Path,
        http_port: int,
    ) -> None:
        self.identity = identity
        self.identity_store = identity_store
        self.connectivity = connectivity
        self.store = store
        self.router = router
        self.data_dir = data_dir
        self.http_port = http_port
        # client_id -> websocket (one primary socket per browser/phone)
        self.client_sockets: dict[str, web.WebSocketResponse] = {}
        self.online_clients: dict[str, float] = {}

    async def broadcast(self, event: dict[str, Any], only_owner: str | None = None) -> None:
        dead: list[str] = []
        payload = json.dumps(event)
        target_owner = only_owner or event.get("owner_id")
        for client_id, ws in list(self.client_sockets.items()):
            if target_owner and client_id != target_owner and event.get("type") not in {"peers", "hello"}:
                # peers/hello go to everyone; inbox/outbox only to owner
                if event.get("type") in {"inbox", "outbox", "ack"}:
                    continue
            try:
                await ws.send_str(payload)
            except ConnectionError:
                dead.append(client_id)
        for client_id in dead:
            self.client_sockets.pop(client_id, None)
            self.online_clients.pop(client_id, None)


def create_app(
    *,
    data_dir: Path,
    http_port: int = 8765,
    discovery_port: int = 8766,
    enable_bluetooth: bool = True,
) -> web.Application:
    data_dir.mkdir(parents=True, exist_ok=True)
    identity_store = IdentityStore(data_dir / "identity.json")
    identity = identity_store.load_or_create()
    store = MeshStore(data_dir / "mesh.db")

    state_box: dict[str, AppState] = {}
    contact_cache: list[dict] = []

    def sync_contacts() -> list[dict]:
        return list(contact_cache)

    async def on_peer(peer) -> None:
        st = state_box.get("state")
        if st is not None:
            await st.router.note_peer(peer)
            contact_cache[:] = await st.store.recent_contacts()
            await st.broadcast({"type": "peers"})

    transport = WifiLanTransport(
        identity=identity,
        http_port=http_port,
        discovery_port=discovery_port,
        contact_provider=sync_contacts,
        on_peer=on_peer,
    )

    async def on_bt_packet(payload: dict[str, Any]) -> None:
        st = state_box.get("state")
        if st is not None:
            await st.router.ingest(payload)

    bt_transport = BluetoothBleTransport(
        identity=identity,
        on_packet=on_bt_packet,
        on_peer=on_peer,
        enabled=enable_bluetooth,
    )
    connectivity = ConnectivityManager([transport, bt_transport])

    async def on_event(event: dict[str, Any]) -> None:
        st = state_box.get("state")
        if st is not None:
            await st.broadcast(event)

    async def is_local_client(device_id: str) -> bool:
        st = state_box.get("state")
        if st is None:
            return False
        if device_id in st.online_clients:
            return True
        return (await st.store.get_client(device_id)) is not None

    router = MeshRouter(
        identity=identity,
        connectivity=connectivity,
        store=store,
        downloads_dir=data_dir / "downloads",
        on_event=on_event,
        is_local_client=is_local_client,
    )
    state = AppState(
        identity=identity,
        identity_store=identity_store,
        connectivity=connectivity,
        store=store,
        router=router,
        data_dir=data_dir,
        http_port=http_port,
    )
    state_box["state"] = state

    app = web.Application(client_max_size=20 * 1024 * 1024)
    app["state"] = state

    async def on_startup(_app: web.Application) -> None:
        await store.start()
        # Ensure host itself is registered as a client mailbox too
        await store.upsert_client(
            identity.device_id,
            identity.display_name + " (host)",
            is_hub=True,
        )
        contact_cache[:] = await store.recent_contacts()
        await connectivity.start()
        await router.start()

    async def on_cleanup(_app: web.Application) -> None:
        await router.stop()
        await connectivity.stop()
        await store.stop()

    app.on_startup.append(on_startup)
    app.on_cleanup.append(on_cleanup)

    async def require_client(request: web.Request) -> dict[str, Any]:
        st: AppState = request.app["state"]
        client_id = request.headers.get("X-Client-Id") or request.rel_url.query.get("client_id")
        if not client_id:
            raise web.HTTPBadRequest(text='{"error":"X-Client-Id required"}')
        client = await st.store.get_client(client_id)
        if client is None:
            # Auto-register unknown clients with a temp name
            client = await st.store.upsert_client(
                client_id,
                f"Device-{client_id[:4].upper()}",
            )
        st.online_clients[client_id] = time.time()
        return client

    routes = web.RouteTableDef()

    @routes.get("/")
    async def index(_request: web.Request) -> web.FileResponse:
        return web.FileResponse(STATIC_DIR / "index.html")

    @routes.post("/api/register")
    async def register(request: web.Request) -> web.Response:
        st: AppState = request.app["state"]
        body = await request.json()
        client_id = str(body.get("device_id") or "").strip() or str(uuid.uuid4())
        name = str(body.get("display_name") or f"Device-{client_id[:4].upper()}")[:64]
        client = await st.store.upsert_client(
            client_id,
            name,
            is_hub=bool(body.get("is_hub")),
            is_ferry=bool(body.get("is_ferry")),
            ferry_corridor=str(body.get("ferry_corridor") or ""),
        )
        st.online_clients[client_id] = time.time()
        await st.broadcast({"type": "peers"})
        return web.json_response(client)

    @routes.get("/api/me")
    async def get_me(request: web.Request) -> web.Response:
        client = await require_client(request)
        return web.json_response(client)

    @routes.post("/api/me")
    async def update_me(request: web.Request) -> web.Response:
        st: AppState = request.app["state"]
        client = await require_client(request)
        body = await request.json()
        updated = await st.store.upsert_client(
            client["device_id"],
            str(body.get("display_name") or client["display_name"])[:64],
            is_hub=bool(body.get("is_hub", client["is_hub"])),
            is_ferry=bool(body.get("is_ferry", client["is_ferry"])),
            ferry_corridor=str(body.get("ferry_corridor") or client.get("ferry_corridor") or ""),
        )
        # If this browser is the host machine identity, keep transport name loosely synced
        if updated["device_id"] == st.identity.device_id:
            st.identity.display_name = updated["display_name"]
            st.identity.is_hub = updated["is_hub"]
            st.identity.is_ferry = updated["is_ferry"]
            st.identity.ferry_corridor = updated["ferry_corridor"]
            st.identity_store.save(st.identity)
            transport.identity = st.identity
        await st.broadcast({"type": "peers"})
        return web.json_response(updated)

    @routes.post("/api/open-sharing-settings")
    async def open_sharing_settings(request: web.Request) -> web.Response:
        await require_client(request)
        import subprocess
        import sys

        if sys.platform != "darwin":
            return web.json_response(
                {"ok": False, "error": "Sharing settings helper is macOS-only"},
                status=400,
            )
        # Opens System Settings → General → Sharing on modern macOS
        candidates = [
            [
                "open",
                "x-apple.systempreferences:com.apple.Sharing-Settings.extension",
            ],
            ["open", "/System/Library/PreferencePanes/SharingPref.prefPane"],
            ["open", "x-apple.systempreferences:com.apple.preferences.sharing"],
        ]
        last_err = ""
        for cmd in candidates:
            try:
                subprocess.Popen(cmd)  # noqa: S603
                return web.json_response({"ok": True})
            except Exception as exc:
                last_err = str(exc)
        return web.json_response({"ok": False, "error": last_err or "Could not open settings"}, status=500)

    @routes.get("/api/status")
    async def get_status(request: web.Request) -> web.Response:
        st: AppState = request.app["state"]
        await require_client(request)
        await st.connectivity.refresh()
        snap = st.connectivity.snapshot()
        snap["online_clients"] = len(st.online_clients)
        return web.json_response(snap)

    @routes.get("/api/peers")
    async def get_peers(request: web.Request) -> web.Response:
        st: AppState = request.app["state"]
        me = await require_client(request)
        peers = []

        # Other phones/browsers registered on this hub
        for client in await st.store.list_clients():
            if client["device_id"] == me["device_id"]:
                continue
            online = client["device_id"] in st.online_clients
            peers.append(
                {
                    "device_id": client["device_id"],
                    "display_name": client["display_name"],
                    "host": "hub",
                    "http_port": st.http_port,
                    "transport": "local_hub",
                    "is_hub": client["is_hub"],
                    "is_ferry": client["is_ferry"],
                    "ferry_corridor": client["ferry_corridor"],
                    "recent_contacts": [],
                    "last_seen": st.online_clients.get(client["device_id"], client["updated_at"]),
                    "link_label": "Online here" if online else "Offline (same hub)",
                    "online": online,
                }
            )

        # LAN mesh nodes (other Offline Link processes)
        for peer in st.connectivity.get_peers():
            if peer.device_id == me["device_id"]:
                continue
            if any(p["device_id"] == peer.device_id for p in peers):
                continue
            d = peer.to_dict()
            d["online"] = True
            peers.append(d)

        return web.json_response({"peers": peers})

    @routes.get("/api/messages")
    async def get_messages(request: web.Request) -> web.Response:
        st: AppState = request.app["state"]
        me = await require_client(request)
        inbox = await st.store.list_inbox(me["device_id"])
        outbox = await st.store.list_outbox(me["device_id"])
        return web.json_response({"inbox": inbox, "outbox": outbox})

    @routes.post("/api/messages")
    async def post_message(request: web.Request) -> web.Response:
        st: AppState = request.app["state"]
        me = await require_client(request)
        body = await request.json()
        to_id = str(body.get("to_id") or "").strip()
        text = str(body.get("text") or "").strip()
        urgent = bool(body.get("urgent", False))
        if not to_id or not text:
            return web.json_response({"error": "to_id and text required"}, status=400)
        if to_id == me["device_id"]:
            return web.json_response({"error": "Cannot message yourself"}, status=400)
        packet = MeshPacket.make_chat(
            from_id=me["device_id"],
            to_id=to_id,
            text=text,
            urgent=urgent,
        )
        await st.router.submit_local(packet, owner_id=me["device_id"])
        return web.json_response({"ok": True, "message_id": packet.message_id})

    @routes.post("/api/files")
    async def post_file(request: web.Request) -> web.Response:
        st: AppState = request.app["state"]
        me = await require_client(request)
        reader = await request.multipart()
        to_id = ""
        filename = "file.bin"
        content = b""
        while True:
            part = await reader.next()
            if part is None:
                break
            if part.name == "to_id":
                to_id = (await part.text()).strip()
            elif part.name == "file":
                filename = Path(part.filename or "file.bin").name
                content = await part.read(decode=False)
        if not to_id or not content:
            return web.json_response({"error": "to_id and file required"}, status=400)
        if len(content) > 8 * 1024 * 1024:
            return web.json_response({"error": "Max file size is 8MB in v1 mesh"}, status=400)
        packet = MeshPacket.make_file(
            from_id=me["device_id"],
            to_id=to_id,
            filename=filename,
            content_b64=base64.b64encode(content).decode("ascii"),
            size=len(content),
        )
        await st.router.submit_local(packet, owner_id=me["device_id"])
        return web.json_response({"ok": True, "message_id": packet.message_id})

    @routes.post("/api/mesh/ingest")
    async def mesh_ingest(request: web.Request) -> web.Response:
        st: AppState = request.app["state"]
        body = await request.json()
        peer = None
        host = request.remote or ""
        for candidate in st.connectivity.get_peers():
            if candidate.host == host:
                peer = candidate
                break
        result = await st.router.ingest(body, via_peer=peer)
        return web.json_response(result)

    @routes.get("/ws")
    async def websocket(request: web.Request) -> web.WebSocketResponse:
        st: AppState = request.app["state"]
        client_id = request.rel_url.query.get("client_id")
        if not client_id:
            raise web.HTTPBadRequest(text="client_id required")
        await st.store.upsert_client(
            client_id,
            (await st.store.get_client(client_id) or {}).get("display_name")
            or f"Device-{client_id[:4].upper()}",
        )
        ws = web.WebSocketResponse(heartbeat=20)
        await ws.prepare(request)
        st.client_sockets[client_id] = ws
        st.online_clients[client_id] = time.time()
        await st.broadcast({"type": "peers"})
        await ws.send_str(json.dumps({"type": "hello", "owner_id": client_id}))
        try:
            async for msg in ws:
                if msg.type == WSMsgType.TEXT:
                    st.online_clients[client_id] = time.time()
                    continue
                if msg.type in (WSMsgType.ERROR, WSMsgType.CLOSE):
                    break
        finally:
            if st.client_sockets.get(client_id) is ws:
                st.client_sockets.pop(client_id, None)
            st.online_clients.pop(client_id, None)
            await st.broadcast({"type": "peers"})
        return ws

    routes.static("/static", STATIC_DIR)
    app.router.add_routes(routes)
    return app
