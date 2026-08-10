from __future__ import annotations

import time
from typing import Any

from offline_link.transports.base import PeerInfo, Transport, TransportStatus


class ConnectivityManager:
    """Probes transports and picks the best available link."""

    def __init__(self, transports: list[Transport]) -> None:
        self.transports = transports
        self._last_status: list[TransportStatus] = []
        self._active: Transport | None = None

    async def start(self) -> None:
        for transport in self.transports:
            await transport.start()
        await self.refresh()

    async def stop(self) -> None:
        for transport in self.transports:
            await transport.stop()

    async def refresh(self) -> TransportStatus | None:
        statuses: list[TransportStatus] = []
        best: Transport | None = None
        best_score = -1
        for transport in self.transports:
            status = await transport.probe()
            statuses.append(status)
            if status.available and status.score > best_score:
                best = transport
                best_score = status.score
        self._last_status = sorted(statuses, key=lambda s: s.score, reverse=True)
        self._active = best
        return self.active_status()

    def active_status(self) -> TransportStatus | None:
        if not self._last_status:
            return None
        for status in self._last_status:
            if status.available:
                return status
        return self._last_status[0]

    def all_status(self) -> list[TransportStatus]:
        return list(self._last_status)

    def get_peers(self) -> list[PeerInfo]:
        peers: dict[str, PeerInfo] = {}
        # Prefer higher-score transport peer records
        ordered = sorted(
            self.transports,
            key=lambda t: next(
                (s.score for s in self._last_status if s.name == t.name),
                getattr(t, "score", 0),
            ),
            reverse=True,
        )
        for transport in ordered:
            for peer in transport.get_peers():
                if peer.device_id not in peers:
                    peers[peer.device_id] = peer
        return sorted(peers.values(), key=lambda p: (-int(p.is_hub), p.display_name.lower()))

    def find_peer(self, device_id: str) -> PeerInfo | None:
        for peer in self.get_peers():
            if peer.device_id == device_id:
                return peer
        return None

    async def send_to_peer(self, peer: PeerInfo, payload: dict[str, Any]) -> bool:
        # Prefer the transport that discovered this peer
        for transport in self.transports:
            if transport.name == peer.transport:
                return await transport.send_raw(peer, payload)
        if self._active is not None:
            return await self._active.send_raw(peer, payload)
        return False

    def snapshot(self) -> dict[str, Any]:
        active = self.active_status()
        return {
            "active": active.to_dict() if active else None,
            "transports": [s.to_dict() for s in self.all_status()],
            "peer_count": len(self.get_peers()),
            "checked_at": time.time(),
        }
