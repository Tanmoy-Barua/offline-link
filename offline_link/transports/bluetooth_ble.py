from __future__ import annotations

import asyncio
import json
import struct
import time
from typing import Any, Awaitable, Callable

from offline_link.identity import Identity
from offline_link.transports.base import PeerInfo, Transport, TransportStatus

SERVICE_UUID = "c3ff0001-1a2b-4c5d-8e9f-0a1b2c3d4e5f"
RX_CHAR_UUID = "c3ff0002-1a2b-4c5d-8e9f-0a1b2c3d4e5f"
TX_CHAR_UUID = "c3ff0003-1a2b-4c5d-8e9f-0a1b2c3d4e5f"
INFO_CHAR_UUID = "c3ff0004-1a2b-4c5d-8e9f-0a1b2c3d4e5f"

CHUNK_MAGIC = 0x4F4C4348  # OLCH
CHUNK_SIZE = 160

PacketHandler = Callable[[dict[str, Any]], Awaitable[None] | None]


class BluetoothBleTransport(Transport):
    """BLE transport: advertise + scan + chunked GATT message transfer."""

    name = "bluetooth_ble"
    score = 55

    def __init__(
        self,
        identity: Identity,
        on_packet: PacketHandler | None = None,
        on_peer: Callable[[PeerInfo], Awaitable[None] | None] | None = None,
        enabled: bool = True,
    ) -> None:
        self.identity = identity
        self.on_packet = on_packet
        self.on_peer = on_peer
        self.enabled = enabled
        self._peers: dict[str, PeerInfo] = {}
        self._addr_by_device: dict[str, str] = {}
        self._tasks: list[asyncio.Task] = []
        self._running = False
        self._available = False
        self._detail = "Bluetooth not started"
        self._server = None
        self._reassembly: dict[str, dict[str, Any]] = {}

    async def start(self) -> None:
        if not self.enabled:
            self._detail = "Bluetooth disabled"
            return
        try:
            import bleak  # noqa: F401
            import bless  # noqa: F401
        except Exception as exc:
            self._available = False
            self._detail = f"Bluetooth libraries missing: {exc}"
            return

        self._running = True
        advertise_error = None
        try:
            await self._start_peripheral()
        except Exception as exc:
            advertise_error = exc
            self._server = None

        try:
            self._tasks.append(asyncio.create_task(self._scan_loop(), name="bt-scan"))
            self._tasks.append(asyncio.create_task(self._prune_loop(), name="bt-prune"))
            self._available = True
            if advertise_error:
                self._detail = f"Bluetooth scan on (advertise failed: {advertise_error})"
            else:
                self._detail = "Bluetooth LE advertising + scanning (~10m)"
        except Exception as exc:
            self._available = False
            self._detail = f"Bluetooth unavailable: {exc}"
            self._running = False

    async def stop(self) -> None:
        self._running = False
        for task in self._tasks:
            task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
        if self._server is not None:
            try:
                await self._server.stop()
            except Exception:
                pass
            self._server = None

    async def probe(self) -> TransportStatus:
        if not self.enabled:
            return TransportStatus(
                name=self.name,
                available=False,
                score=0,
                label="Bluetooth off",
                detail=self._detail,
            )
        # Slightly boost score so BT wins when Wi‑Fi/LAN is down
        score = self.score if self._available else 0
        return TransportStatus(
            name=self.name,
            available=self._available,
            score=score,
            label="Bluetooth LE" if self._available else "Bluetooth unavailable",
            detail=self._detail,
        )

    def get_peers(self) -> list[PeerInfo]:
        now = time.time()
        return [p for p in self._peers.values() if now - p.last_seen < 45]

    async def send_raw(self, peer: PeerInfo, payload: dict[str, Any]) -> bool:
        address = self._addr_by_device.get(peer.device_id) or peer.host
        if not address or address in {"hub", "127.0.0.1"}:
            return False
        if peer.transport not in {self.name, "bluetooth_ble"} and ":" not in str(address) and "-" not in str(address):
            # likely an IP host, not BLE
            if address.replace(".", "").isdigit() is False and "." in address:
                return False
        try:
            from bleak import BleakClient

            data = json.dumps(payload, separators=(",", ":")).encode("utf-8")
            async with BleakClient(address, timeout=12.0) as client:
                if not client.is_connected:
                    return False
                await self._write_chunked(client, RX_CHAR_UUID, data)
            return True
        except Exception:
            return False

    def _info_bytes(self) -> bytearray:
        info = {
            "device_id": self.identity.device_id,
            "display_name": self.identity.display_name,
            "is_hub": self.identity.is_hub,
            "is_ferry": self.identity.is_ferry,
            "ferry_corridor": self.identity.ferry_corridor,
            "magic": "OFFLINE_LINK_BT",
        }
        return bytearray(json.dumps(info).encode("utf-8"))

    async def _start_peripheral(self) -> None:
        from bless import (  # type: ignore
            BlessServer,
            GATTAttributePermissions,
            GATTCharacteristicProperties,
        )

        loop = asyncio.get_running_loop()
        name = f"OL-{self.identity.display_name[:10]}"
        server = BlessServer(name=name, loop=loop)

        def read_request(characteristic, **_kwargs):
            uuid = str(getattr(characteristic, "uuid", "")).lower()
            if uuid == INFO_CHAR_UUID.lower():
                return self._info_bytes()
            return characteristic.value or bytearray(b"OL")

        def write_request(characteristic, value, **_kwargs):
            characteristic.value = value
            raw = bytes(value or b"")
            asyncio.run_coroutine_threadsafe(self._on_rx_bytes("gatt", raw), loop)

        server.read_request_func = read_request
        server.write_request_func = write_request

        await server.add_new_service(SERVICE_UUID)

        write_flags = (
            GATTCharacteristicProperties.write
            | GATTCharacteristicProperties.write_without_response
        )
        read_flags = (
            GATTCharacteristicProperties.read | GATTCharacteristicProperties.notify
        )
        info_flags = GATTCharacteristicProperties.read
        rw_perm = (
            GATTAttributePermissions.readable | GATTAttributePermissions.writeable
        )
        r_perm = GATTAttributePermissions.readable

        await server.add_new_characteristic(
            SERVICE_UUID,
            RX_CHAR_UUID,
            write_flags,
            None,
            GATTAttributePermissions.writeable,
        )
        await server.add_new_characteristic(
            SERVICE_UUID,
            TX_CHAR_UUID,
            GATTCharacteristicProperties.read,
            None,
            r_perm,
        )
        await server.add_new_characteristic(
            SERVICE_UUID,
            INFO_CHAR_UUID,
            info_flags,
            None,
            r_perm,
        )

        await server.start()
        self._server = server

    async def _scan_loop(self) -> None:
        from bleak import BleakClient, BleakScanner

        while self._running:
            try:
                discovered = await BleakScanner.discover(timeout=5.0, return_adv=True)
                if isinstance(discovered, dict):
                    for _addr, pair in discovered.items():
                        device, adv = pair if isinstance(pair, tuple) else (pair, None)
                        await self._consider_device(device, adv, BleakClient)
                else:
                    for device in discovered:
                        await self._consider_device(device, None, BleakClient)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._detail = f"Bluetooth scan error: {exc}"
            await asyncio.sleep(3.0)

    async def _consider_device(self, device: Any, adv: Any, bleak_client_cls: Any) -> None:
        address = getattr(device, "address", None)
        name = getattr(device, "name", None) or ""
        uuids: list[str] = []
        if adv is not None:
            uuids = [str(u).lower() for u in (getattr(adv, "service_uuids", None) or [])]
            if not name:
                name = getattr(adv, "local_name", None) or ""
        if SERVICE_UUID.lower() not in uuids and not str(name).startswith("OL-"):
            return
        if not address:
            return

        info = None
        try:
            async with bleak_client_cls(address, timeout=8.0) as client:
                raw = await client.read_gatt_char(INFO_CHAR_UUID)
                info = json.loads(bytes(raw).decode("utf-8"))
        except Exception:
            if str(name).startswith("OL-"):
                info = {
                    "device_id": f"bt-{str(address).replace(':', '').replace('-', '').lower()}",
                    "display_name": str(name)[3:] or "BT Peer",
                    "is_hub": False,
                    "is_ferry": False,
                }
            else:
                return

        if not info or info.get("device_id") == self.identity.device_id:
            return

        device_id = str(info["device_id"])
        self._addr_by_device[device_id] = address
        peer = PeerInfo(
            device_id=device_id,
            display_name=str(info.get("display_name") or name or "BT Peer"),
            host=address,
            http_port=0,
            transport=self.name,
            is_hub=bool(info.get("is_hub")),
            is_ferry=bool(info.get("is_ferry")),
            ferry_corridor=str(info.get("ferry_corridor") or ""),
            recent_contacts=list(info.get("recent_contacts") or []),
            last_seen=time.time(),
            link_label="Bluetooth LE",
        )
        self._peers[device_id] = peer
        if self.on_peer:
            result = self.on_peer(peer)
            if asyncio.iscoroutine(result):
                await result

    async def _prune_loop(self) -> None:
        while self._running:
            now = time.time()
            stale = [pid for pid, peer in self._peers.items() if now - peer.last_seen > 50]
            for pid in stale:
                self._peers.pop(pid, None)
            await asyncio.sleep(8.0)

    async def _write_chunked(self, client: Any, char_uuid: str, data: bytes) -> None:
        total = max(1, (len(data) + CHUNK_SIZE - 1) // CHUNK_SIZE)
        for index in range(total):
            piece = data[index * CHUNK_SIZE : (index + 1) * CHUNK_SIZE]
            frame = struct.pack("!IHH", CHUNK_MAGIC, index, total) + piece
            await client.write_gatt_char(char_uuid, frame, response=True)
            await asyncio.sleep(0.02)

    async def _on_rx_bytes(self, peer_key: str, raw: bytes) -> None:
        if len(raw) < 8:
            return
        magic, index, total = struct.unpack("!IHH", raw[:8])
        if magic != CHUNK_MAGIC:
            try:
                payload = json.loads(raw.decode("utf-8"))
            except Exception:
                return
            await self._dispatch_packet(payload)
            return

        bucket = self._reassembly.setdefault(peer_key, {"total": total, "parts": {}})
        bucket["parts"][index] = raw[8:]
        bucket["total"] = total
        if len(bucket["parts"]) < total:
            return
        data = b"".join(bucket["parts"][i] for i in range(total))
        self._reassembly.pop(peer_key, None)
        try:
            payload = json.loads(data.decode("utf-8"))
        except Exception:
            return
        await self._dispatch_packet(payload)

    async def _dispatch_packet(self, payload: dict[str, Any]) -> None:
        if self.on_packet:
            result = self.on_packet(payload)
            if asyncio.iscoroutine(result):
                await result
