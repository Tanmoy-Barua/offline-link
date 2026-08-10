from __future__ import annotations

import asyncio
import base64
import time
from pathlib import Path
from typing import Any, Awaitable, Callable

from offline_link.connectivity import ConnectivityManager
from offline_link.identity import Identity
from offline_link.mesh.packet import MeshPacket
from offline_link.mesh.store import MeshStore
from offline_link.transports.base import PeerInfo


BroadcastFn = Callable[[dict[str, Any]], Awaitable[None]]
LocalClientCheck = Callable[[str], Awaitable[bool] | bool]


class MeshRouter:
    """Destination-addressed store-and-forward with hub/contact-aware routing."""

    URGENT_REPLICAS = 3

    def __init__(
        self,
        identity: Identity,
        connectivity: ConnectivityManager,
        store: MeshStore,
        downloads_dir: Path,
        on_event: BroadcastFn | None = None,
        is_local_client: LocalClientCheck | None = None,
    ) -> None:
        self.identity = identity
        self.connectivity = connectivity
        self.store = store
        self.downloads_dir = downloads_dir
        self.downloads_dir.mkdir(parents=True, exist_ok=True)
        self.on_event = on_event
        self.is_local_client = is_local_client
        self._task: asyncio.Task | None = None
        self._running = False

    async def start(self) -> None:
        self._running = True
        self._task = asyncio.create_task(self._forward_loop(), name="mesh-forward")

    async def stop(self) -> None:
        self._running = False
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None

    async def _emit(self, event: dict[str, Any]) -> None:
        if self.on_event:
            await self.on_event(event)

    async def _client_known(self, device_id: str) -> bool:
        if self.is_local_client is None:
            return False
        result = self.is_local_client(device_id)
        if asyncio.iscoroutine(result):
            return bool(await result)
        return bool(result)

    async def submit_local(self, packet: MeshPacket, owner_id: str | None = None) -> MeshPacket:
        owner = owner_id or packet.from_id or self.identity.device_id
        preview = ""
        if packet.kind == "chat":
            preview = str(packet.payload.get("text") or "")
        elif packet.kind == "file":
            preview = f"File: {packet.payload.get('filename') or 'file'}"
        await self.store.mark_seen(packet.message_id)

        # Local web/phone clients on this host: deliver immediately
        if await self._client_known(packet.to_id) or packet.to_id == self.identity.device_id:
            await self.store.set_outbox_status(
                packet.message_id,
                owner,
                packet.to_id,
                packet.kind,
                "delivered",
                "Delivered on this hub",
                preview=preview,
            )
            await self._deliver(packet, via_peer=None, owner_id=packet.to_id)
            await self._emit({"type": "outbox", "owner_id": owner, "message_id": packet.message_id})
            return packet

        await self.store.set_outbox_status(
            packet.message_id,
            owner,
            packet.to_id,
            packet.kind,
            "queued",
            "Waiting for a relay path",
            preview=preview,
        )
        await self.store.enqueue(packet)
        await self._try_forward(packet, owner_id=owner)
        await self._emit({"type": "outbox", "owner_id": owner, "message_id": packet.message_id})
        return packet

    async def ingest(self, raw: dict[str, Any], via_peer: PeerInfo | None = None) -> dict[str, Any]:
        packet = MeshPacket.from_dict(raw)
        if await self.store.has_seen(packet.message_id):
            return {"ok": True, "action": "duplicate"}

        await self.store.mark_seen(packet.message_id)

        if via_peer is not None:
            await self.store.touch_contact(via_peer.device_id, via_peer.display_name)
            if packet.path_hint:
                await self.store.set_path_hint(packet.from_id, via_peer.device_id)

        if packet.to_id == self.identity.device_id or await self._client_known(packet.to_id):
            await self._deliver(packet, via_peer, owner_id=packet.to_id)
            return {"ok": True, "action": "delivered"}

        if packet.hop_count >= packet.max_hops or packet.expires_at < time.time():
            return {"ok": True, "action": "expired"}

        packet.hop_count += 1
        if via_peer is not None and via_peer.device_id not in packet.path_hint:
            packet.path_hint.append(via_peer.device_id)

        await self.store.enqueue(packet)
        await self.store.set_outbox_status(
            packet.message_id,
            self.identity.device_id,
            packet.to_id,
            packet.kind,
            "relaying",
            f"Hop {packet.hop_count}",
        )
        await self._try_forward(packet, exclude={via_peer.device_id} if via_peer else None)
        await self._emit({"type": "relay", "message_id": packet.message_id})
        return {"ok": True, "action": "queued"}

    async def _deliver(
        self,
        packet: MeshPacket,
        via_peer: PeerInfo | None,
        owner_id: str | None = None,
    ) -> None:
        owner = owner_id or self.identity.device_id
        if packet.kind == "ack":
            for_id = str(packet.payload.get("for_message_id") or "")
            if for_id:
                await self.store.set_outbox_status(
                    for_id,
                    owner,
                    packet.from_id,
                    "chat",
                    "delivered",
                    "ACK received",
                )
            await self._emit({"type": "ack", "owner_id": owner, "for_message_id": for_id})
            return

        if packet.kind == "file":
            filename = Path(str(packet.payload.get("filename") or "file.bin")).name
            target = self.downloads_dir / f"{packet.message_id[:8]}_{filename}"
            content = base64.b64decode(packet.payload.get("content_b64") or "")
            target.write_bytes(content)
            packet.payload = {
                "filename": filename,
                "size": len(content),
                "saved_as": str(target.name),
            }

        await self.store.save_inbox(packet, owner_id=owner, status="delivered")
        await self.store.touch_contact(packet.from_id, packet.from_id)
        if via_peer is not None:
            await self.store.set_path_hint(packet.from_id, via_peer.device_id)

        if packet.kind != "ack":
            ack = MeshPacket.make_ack(
                from_id=owner,
                to_id=packet.from_id,
                for_message_id=packet.message_id,
            )
            asyncio.create_task(
                self.submit_local(ack, owner_id=owner),
                name=f"ack-{packet.message_id[:8]}",
            )

        await self._emit(
            {
                "type": "inbox",
                "owner_id": owner,
                "message": {
                    "message_id": packet.message_id,
                    "from_id": packet.from_id,
                    "kind": packet.kind,
                    "created_at": packet.created_at,
                    "payload": packet.payload,
                    "status": "delivered",
                },
            }
        )

    def _score_peer(self, peer: PeerInfo, packet: MeshPacket, hint: str | None) -> int:
        score = 0
        if hint and peer.device_id == hint:
            score += 100
        if peer.is_hub:
            score += 40
        if peer.is_ferry:
            score += 35
        for contact in peer.recent_contacts:
            if contact.get("device_id") == packet.to_id:
                score += 50
                break
        age = max(0.0, time.time() - peer.last_seen)
        score += max(0, 10 - int(age))
        return score

    async def _try_forward(
        self,
        packet: MeshPacket,
        exclude: set[str] | None = None,
        owner_id: str | None = None,
    ) -> int:
        owner = owner_id or self.identity.device_id
        exclude = set(exclude or set())
        exclude.add(self.identity.device_id)
        exclude.update(packet.path_hint)

        peers = [p for p in self.connectivity.get_peers() if p.device_id not in exclude]
        if not peers:
            await self.store.set_outbox_status(
                packet.message_id,
                owner,
                packet.to_id,
                packet.kind,
                "queued",
                "No neighbors yet",
            )
            return 0

        direct = [p for p in peers if p.device_id == packet.to_id]
        if direct:
            chosen = direct[:1]
        else:
            hint = await self.store.get_path_hint(packet.to_id)
            ranked = sorted(
                peers,
                key=lambda p: self._score_peer(p, packet, hint),
                reverse=True,
            )
            limit = self.URGENT_REPLICAS if packet.urgent and packet.kind == "chat" else 1
            chosen = ranked[:limit]
            hubs = [p for p in ranked if p.is_hub or p.is_ferry]
            for hub in hubs[:1]:
                if hub not in chosen:
                    chosen.append(hub)

        sent = 0
        for peer in chosen:
            ok = await self.connectivity.send_to_peer(peer, packet.to_dict())
            if ok:
                sent += 1
                await self.store.set_path_hint(packet.to_id, peer.device_id)
                await self.store.set_outbox_status(
                    packet.message_id,
                    owner,
                    packet.to_id,
                    packet.kind,
                    "relaying",
                    f"Sent via {peer.display_name}",
                )

        if sent:
            await self.store.set_outbox_status(
                packet.message_id,
                owner,
                packet.to_id,
                packet.kind,
                "in_transit",
                "Handed to destination or relay",
            )
            await self.store.dequeue(packet.message_id)

        return sent

    async def _forward_loop(self) -> None:
        while self._running:
            try:
                await self.connectivity.refresh()
                for packet in await self.store.queued_packets():
                    await self._try_forward(packet)
            except asyncio.CancelledError:
                raise
            except Exception:
                pass
            await asyncio.sleep(2.0)

    async def note_peer(self, peer: PeerInfo) -> None:
        await self.store.touch_contact(peer.device_id, peer.display_name)
