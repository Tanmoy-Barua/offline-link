from __future__ import annotations

import json
import uuid
from dataclasses import asdict, dataclass
from pathlib import Path


@dataclass
class Identity:
    device_id: str
    display_name: str
    is_hub: bool = False
    is_ferry: bool = False
    ferry_corridor: str = ""

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict) -> "Identity":
        return cls(
            device_id=data["device_id"],
            display_name=data.get("display_name") or "Anonymous",
            is_hub=bool(data.get("is_hub", False)),
            is_ferry=bool(data.get("is_ferry", False)),
            ferry_corridor=str(data.get("ferry_corridor") or ""),
        )


class IdentityStore:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def load_or_create(self) -> Identity:
        if self.path.exists():
            data = json.loads(self.path.read_text(encoding="utf-8"))
            return Identity.from_dict(data)
        identity = Identity(
            device_id=str(uuid.uuid4()),
            display_name=f"Node-{str(uuid.uuid4())[:4].upper()}",
        )
        self.save(identity)
        return identity

    def save(self, identity: Identity) -> None:
        self.path.write_text(
            json.dumps(identity.to_dict(), indent=2),
            encoding="utf-8",
        )
