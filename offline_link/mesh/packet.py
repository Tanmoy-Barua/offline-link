from __future__ import annotations

import time
import uuid
from dataclasses import asdict, dataclass, field
from typing import Any


PRIORITY_ACK = 0
PRIORITY_TEXT = 1
PRIORITY_FILE = 2


@dataclass
class MeshPacket:
    message_id: str
    from_id: str
    to_id: str
    kind: str  # chat | ack | file
    priority: int
    urgent: bool
    hop_count: int
    max_hops: int
    created_at: float
    expires_at: float
    payload: dict[str, Any] = field(default_factory=dict)
    path_hint: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "MeshPacket":
        return cls(
            message_id=str(data["message_id"]),
            from_id=str(data["from_id"]),
            to_id=str(data["to_id"]),
            kind=str(data.get("kind") or "chat"),
            priority=int(data.get("priority", PRIORITY_TEXT)),
            urgent=bool(data.get("urgent", False)),
            hop_count=int(data.get("hop_count", 0)),
            max_hops=int(data.get("max_hops", 32)),
            created_at=float(data.get("created_at") or time.time()),
            expires_at=float(data.get("expires_at") or (time.time() + 7 * 86400)),
            payload=dict(data.get("payload") or {}),
            path_hint=list(data.get("path_hint") or []),
        )

    @classmethod
    def make_chat(
        cls,
        *,
        from_id: str,
        to_id: str,
        text: str,
        urgent: bool = False,
        max_hops: int = 32,
        ttl_seconds: int = 7 * 86400,
    ) -> "MeshPacket":
        now = time.time()
        return cls(
            message_id=str(uuid.uuid4()),
            from_id=from_id,
            to_id=to_id,
            kind="chat",
            priority=PRIORITY_TEXT,
            urgent=urgent,
            hop_count=0,
            max_hops=max_hops,
            created_at=now,
            expires_at=now + ttl_seconds,
            payload={"text": text},
        )

    @classmethod
    def make_file(
        cls,
        *,
        from_id: str,
        to_id: str,
        filename: str,
        content_b64: str,
        size: int,
        urgent: bool = False,
    ) -> "MeshPacket":
        now = time.time()
        return cls(
            message_id=str(uuid.uuid4()),
            from_id=from_id,
            to_id=to_id,
            kind="file",
            priority=PRIORITY_FILE,
            urgent=urgent,
            hop_count=0,
            max_hops=24,
            created_at=now,
            expires_at=now + 3 * 86400,
            payload={
                "filename": filename,
                "content_b64": content_b64,
                "size": size,
            },
        )

    @classmethod
    def make_ack(cls, *, from_id: str, to_id: str, for_message_id: str) -> "MeshPacket":
        now = time.time()
        return cls(
            message_id=str(uuid.uuid4()),
            from_id=from_id,
            to_id=to_id,
            kind="ack",
            priority=PRIORITY_ACK,
            urgent=True,
            hop_count=0,
            max_hops=32,
            created_at=now,
            expires_at=now + 2 * 86400,
            payload={"for_message_id": for_message_id},
        )
