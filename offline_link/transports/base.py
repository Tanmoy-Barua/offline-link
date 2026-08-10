from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any


@dataclass
class PeerInfo:
    device_id: str
    display_name: str
    host: str
    http_port: int
    transport: str
    is_hub: bool = False
    is_ferry: bool = False
    ferry_corridor: str = ""
    recent_contacts: list[dict[str, Any]] = field(default_factory=list)
    last_seen: float = 0.0
    link_label: str = "Wi-Fi / LAN"

    def to_dict(self) -> dict[str, Any]:
        return {
            "device_id": self.device_id,
            "display_name": self.display_name,
            "host": self.host,
            "http_port": self.http_port,
            "transport": self.transport,
            "is_hub": self.is_hub,
            "is_ferry": self.is_ferry,
            "ferry_corridor": self.ferry_corridor,
            "recent_contacts": self.recent_contacts,
            "last_seen": self.last_seen,
            "link_label": self.link_label,
        }


@dataclass
class TransportStatus:
    name: str
    available: bool
    score: int
    label: str
    detail: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "available": self.available,
            "score": self.score,
            "label": self.label,
            "detail": self.detail,
        }


class Transport(ABC):
    name: str
    score: int

    @abstractmethod
    async def start(self) -> None:
        ...

    @abstractmethod
    async def stop(self) -> None:
        ...

    @abstractmethod
    async def probe(self) -> TransportStatus:
        ...

    @abstractmethod
    def get_peers(self) -> list[PeerInfo]:
        ...

    @abstractmethod
    async def send_raw(self, peer: PeerInfo, payload: dict[str, Any]) -> bool:
        ...
