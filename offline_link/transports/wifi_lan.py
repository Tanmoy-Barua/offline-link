from __future__ import annotations

import asyncio
import json
import socket
import time
from typing import Any, Callable, Awaitable

import aiohttp
from aiohttp import ClientTimeout

from offline_link.identity import Identity
from offline_link.transports.base import PeerInfo, Transport, TransportStatus


DISCOVERY_MAGIC = "OFFLINE_LINK_V1"


def _local_ip() -> str:
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sock.connect(("8.8.8.8", 80))
        return sock.getsockname()[0]
    except OSError:
        return "127.0.0.1"
    finally:
        sock.close()


def _usable_lan_ip() -> str | None:
    """Return a real LAN/hotspot IPv4, or None if Wi‑Fi/link is down."""
    import subprocess

    for iface in ("en0", "en1", "en2", "bridge100", "ap1"):
        try:
            ip = subprocess.check_output(
                ["ipconfig", "getifaddr", iface],
                text=True,
                stderr=subprocess.DEVNULL,
            ).strip()
            if ip and not ip.startswith("127."):
                return ip
        except Exception:
            continue
    ip = _local_ip()
    if ip.startswith("127."):
        return None
    return ip


def _is_private(ip: str) -> bool:
    return (
        ip.startswith("10.")
        or ip.startswith("192.168.")
        or ip.startswith("172.")
        or ip.startswith("127.")
        or ip.startswith("169.254.")
    )


class WifiLanTransport(Transport):
    name = "wifi_lan"
    score = 100

    def __init__(
        self,
        identity: Identity,
        http_port: int,
        discovery_port: int = 8766,
        contact_provider: Callable[[], list[dict[str, Any]]] | None = None,
        on_peer: Callable[[PeerInfo], Awaitable[None] | None] | None = None,
    ) -> None:
        self.identity = identity
        self.http_port = http_port
        self.discovery_port = discovery_port
        self.contact_provider = contact_provider or (lambda: [])
        self.on_peer = on_peer
        self._peers: dict[str, PeerInfo] = {}
        self._tasks: list[asyncio.Task] = []
        self._udp: asyncio.DatagramTransport | None = None
        self._running = False
        self._session: aiohttp.ClientSession | None = None

    async def start(self) -> None:
        if self._running:
            return
        self._running = True
        self._session = aiohttp.ClientSession(timeout=ClientTimeout(total=15))
        loop = asyncio.get_running_loop()
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        if hasattr(socket, "SO_REUSEPORT"):
            try:
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
            except OSError:
                pass
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        sock.bind(("0.0.0.0", self.discovery_port))
        self._udp, _protocol = await loop.create_datagram_endpoint(
            lambda: _DiscoveryProtocol(self._on_datagram),
            sock=sock,
        )
        self._tasks = [
            asyncio.create_task(self._announce_loop(), name="announce"),
            asyncio.create_task(self._prune_loop(), name="prune"),
        ]

    async def stop(self) -> None:
        self._running = False
        for task in self._tasks:
            task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
        if self._udp is not None:
            self._udp.close()
            self._udp = None
        if self._session is not None:
            await self._session.close()
            self._session = None

    async def probe(self) -> TransportStatus:
        ip = _usable_lan_ip()
        if not ip:
            return TransportStatus(
                name=self.name,
                available=False,
                score=0,
                label="Wi-Fi / LAN down",
                detail="No local network. Use phone hotspot or Bluetooth between Offline Link apps.",
            )
        if ip.startswith("169.254."):
            label = "Link-local / ad-hoc"
            score = 70
            detail = f"Interface {ip}:{self.http_port}"
        elif _is_private(ip):
            label = "Wi-Fi / LAN / Hotspot"
            score = 100
            detail = f"Local address {ip}:{self.http_port}"
        else:
            label = "IP network"
            score = 90
            detail = f"Address {ip}:{self.http_port}"
        return TransportStatus(
            name=self.name,
            available=True,
            score=score,
            label=label,
            detail=detail,
        )

    def get_peers(self) -> list[PeerInfo]:
        now = time.time()
        return [p for p in self._peers.values() if now - p.last_seen < 20]

    async def send_raw(self, peer: PeerInfo, payload: dict[str, Any]) -> bool:
        if self._session is None:
            return False
        url = f"http://{peer.host}:{peer.http_port}/api/mesh/ingest"
        try:
            async with self._session.post(url, json=payload) as resp:
                return resp.status < 300
        except Exception:
            return False

    async def _announce_loop(self) -> None:
        while self._running:
            await self._broadcast_announce()
            await asyncio.sleep(2.0)

    async def _prune_loop(self) -> None:
        while self._running:
            now = time.time()
            stale = [pid for pid, peer in self._peers.items() if now - peer.last_seen > 25]
            for pid in stale:
                self._peers.pop(pid, None)
            await asyncio.sleep(5.0)

    async def _broadcast_announce(self) -> None:
        if self._udp is None:
            return
        payload = {
            "magic": DISCOVERY_MAGIC,
            "device_id": self.identity.device_id,
            "display_name": self.identity.display_name,
            "http_port": self.http_port,
            "is_hub": self.identity.is_hub,
            "is_ferry": self.identity.is_ferry,
            "ferry_corridor": self.identity.ferry_corridor,
            "recent_contacts": self.contact_provider()[:20],
            "ts": time.time(),
        }
        data = json.dumps(payload).encode("utf-8")
        # Broadcast + localhost for multi-instance testing on one machine
        for target in ("255.255.255.255", "127.0.0.1"):
            try:
                self._udp.sendto(data, (target, self.discovery_port))
            except OSError:
                pass

    def _on_datagram(self, data: bytes, addr: tuple[str, int]) -> None:
        try:
            payload = json.loads(data.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return
        if payload.get("magic") != DISCOVERY_MAGIC:
            return
        device_id = payload.get("device_id")
        if not device_id or device_id == self.identity.device_id:
            return
        host = addr[0]
        # Prefer real LAN address over loopback when we learn both
        existing = self._peers.get(device_id)
        if existing and existing.host not in ("127.0.0.1", "::1") and host in ("127.0.0.1", "::1"):
            host = existing.host
        peer = PeerInfo(
            device_id=device_id,
            display_name=str(payload.get("display_name") or "Unknown"),
            host=host,
            http_port=int(payload.get("http_port") or 8765),
            transport=self.name,
            is_hub=bool(payload.get("is_hub")),
            is_ferry=bool(payload.get("is_ferry")),
            ferry_corridor=str(payload.get("ferry_corridor") or ""),
            recent_contacts=list(payload.get("recent_contacts") or []),
            last_seen=time.time(),
            link_label="Wi-Fi / LAN" if not host.startswith("127.") else "Local loopback",
        )
        self._peers[device_id] = peer
        if self.on_peer:
            result = self.on_peer(peer)
            if asyncio.iscoroutine(result):
                asyncio.create_task(result)


class _DiscoveryProtocol(asyncio.DatagramProtocol):
    def __init__(self, callback: Callable[[bytes, tuple[str, int]], None]) -> None:
        self._callback = callback

    def datagram_received(self, data: bytes, addr: tuple[str, int]) -> None:
        self._callback(data, addr)
