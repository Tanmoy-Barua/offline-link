from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any

import aiosqlite

from offline_link.mesh.packet import MeshPacket


class MeshStore:
    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._db: aiosqlite.Connection | None = None

    async def start(self) -> None:
        self._db = await aiosqlite.connect(self.db_path)
        self._db.row_factory = aiosqlite.Row
        await self._db.executescript(
            """
            CREATE TABLE IF NOT EXISTS seen (
                message_id TEXT PRIMARY KEY,
                seen_at REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS queue (
                message_id TEXT PRIMARY KEY,
                priority INTEGER NOT NULL,
                created_at REAL NOT NULL,
                packet_json TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS inbox (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                message_id TEXT NOT NULL,
                owner_id TEXT NOT NULL DEFAULT '',
                from_id TEXT NOT NULL,
                kind TEXT NOT NULL,
                created_at REAL NOT NULL,
                payload_json TEXT NOT NULL,
                status TEXT NOT NULL,
                UNIQUE(owner_id, message_id)
            );
            CREATE TABLE IF NOT EXISTS outbox_status (
                message_id TEXT NOT NULL,
                owner_id TEXT NOT NULL DEFAULT '',
                to_id TEXT NOT NULL,
                kind TEXT NOT NULL,
                status TEXT NOT NULL,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL,
                detail TEXT NOT NULL DEFAULT '',
                preview TEXT NOT NULL DEFAULT '',
                PRIMARY KEY(owner_id, message_id)
            );
            CREATE TABLE IF NOT EXISTS contacts (
                device_id TEXT PRIMARY KEY,
                display_name TEXT NOT NULL,
                last_seen REAL NOT NULL,
                seen_count INTEGER NOT NULL DEFAULT 1
            );
            CREATE TABLE IF NOT EXISTS path_hints (
                target_id TEXT PRIMARY KEY,
                next_hop_id TEXT NOT NULL,
                updated_at REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS clients (
                device_id TEXT PRIMARY KEY,
                display_name TEXT NOT NULL,
                is_hub INTEGER NOT NULL DEFAULT 0,
                is_ferry INTEGER NOT NULL DEFAULT 0,
                ferry_corridor TEXT NOT NULL DEFAULT '',
                updated_at REAL NOT NULL
            );
            """
        )
        for stmt in (
            "ALTER TABLE inbox ADD COLUMN owner_id TEXT NOT NULL DEFAULT ''",
            "ALTER TABLE outbox_status ADD COLUMN owner_id TEXT NOT NULL DEFAULT ''",
            "ALTER TABLE outbox_status ADD COLUMN preview TEXT NOT NULL DEFAULT ''",
        ):
            try:
                await self._db.execute(stmt)
            except Exception:
                pass
        await self._db.commit()

    async def stop(self) -> None:
        if self._db is not None:
            await self._db.close()
            self._db = None

    @property
    def db(self) -> aiosqlite.Connection:
        if self._db is None:
            raise RuntimeError("MeshStore not started")
        return self._db

    async def upsert_client(self, device_id: str, display_name: str, **flags: Any) -> dict[str, Any]:
        now = time.time()
        await self.db.execute(
            """
            INSERT INTO clients(device_id, display_name, is_hub, is_ferry, ferry_corridor, updated_at)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(device_id) DO UPDATE SET
                display_name=excluded.display_name,
                is_hub=excluded.is_hub,
                is_ferry=excluded.is_ferry,
                ferry_corridor=excluded.ferry_corridor,
                updated_at=excluded.updated_at
            """,
            (
                device_id,
                display_name[:64],
                1 if flags.get("is_hub") else 0,
                1 if flags.get("is_ferry") else 0,
                str(flags.get("ferry_corridor") or "")[:80],
                now,
            ),
        )
        await self.db.commit()
        return await self.get_client(device_id)  # type: ignore[return-value]

    async def get_client(self, device_id: str) -> dict[str, Any] | None:
        cur = await self.db.execute(
            "SELECT device_id, display_name, is_hub, is_ferry, ferry_corridor, updated_at FROM clients WHERE device_id = ?",
            (device_id,),
        )
        row = await cur.fetchone()
        if not row:
            return None
        return {
            "device_id": row["device_id"],
            "display_name": row["display_name"],
            "is_hub": bool(row["is_hub"]),
            "is_ferry": bool(row["is_ferry"]),
            "ferry_corridor": row["ferry_corridor"],
            "updated_at": row["updated_at"],
        }

    async def list_clients(self) -> list[dict[str, Any]]:
        cur = await self.db.execute(
            "SELECT device_id, display_name, is_hub, is_ferry, ferry_corridor, updated_at FROM clients ORDER BY display_name"
        )
        rows = await cur.fetchall()
        return [
            {
                "device_id": r["device_id"],
                "display_name": r["display_name"],
                "is_hub": bool(r["is_hub"]),
                "is_ferry": bool(r["is_ferry"]),
                "ferry_corridor": r["ferry_corridor"],
                "updated_at": r["updated_at"],
            }
            for r in rows
        ]

    async def has_seen(self, message_id: str) -> bool:
        cur = await self.db.execute(
            "SELECT 1 FROM seen WHERE message_id = ?", (message_id,)
        )
        row = await cur.fetchone()
        return row is not None

    async def mark_seen(self, message_id: str) -> None:
        await self.db.execute(
            "INSERT OR IGNORE INTO seen(message_id, seen_at) VALUES (?, ?)",
            (message_id, time.time()),
        )
        await self.db.commit()

    async def enqueue(self, packet: MeshPacket) -> None:
        await self.db.execute(
            """
            INSERT OR REPLACE INTO queue(message_id, priority, created_at, packet_json)
            VALUES (?, ?, ?, ?)
            """,
            (
                packet.message_id,
                packet.priority,
                packet.created_at,
                json.dumps(packet.to_dict()),
            ),
        )
        await self.db.commit()

    async def dequeue(self, message_id: str) -> None:
        await self.db.execute("DELETE FROM queue WHERE message_id = ?", (message_id,))
        await self.db.commit()

    async def queued_packets(self) -> list[MeshPacket]:
        cur = await self.db.execute(
            "SELECT packet_json FROM queue ORDER BY priority ASC, created_at ASC"
        )
        rows = await cur.fetchall()
        packets: list[MeshPacket] = []
        now = time.time()
        for row in rows:
            packet = MeshPacket.from_dict(json.loads(row["packet_json"]))
            if packet.expires_at < now:
                await self.dequeue(packet.message_id)
                continue
            packets.append(packet)
        return packets

    async def save_inbox(
        self, packet: MeshPacket, owner_id: str, status: str = "delivered"
    ) -> None:
        await self.db.execute(
            """
            INSERT OR IGNORE INTO inbox(message_id, owner_id, from_id, kind, created_at, payload_json, status)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                packet.message_id,
                owner_id,
                packet.from_id,
                packet.kind,
                packet.created_at,
                json.dumps(packet.payload),
                status,
            ),
        )
        await self.db.commit()

    async def list_inbox(self, owner_id: str, limit: int = 200) -> list[dict[str, Any]]:
        cur = await self.db.execute(
            """
            SELECT message_id, from_id, kind, created_at, payload_json, status
            FROM inbox WHERE owner_id = ? ORDER BY created_at DESC LIMIT ?
            """,
            (owner_id, limit),
        )
        rows = await cur.fetchall()
        return [
            {
                "message_id": r["message_id"],
                "from_id": r["from_id"],
                "kind": r["kind"],
                "created_at": r["created_at"],
                "payload": json.loads(r["payload_json"]),
                "status": r["status"],
            }
            for r in rows
        ]

    async def set_outbox_status(
        self,
        message_id: str,
        owner_id: str,
        to_id: str,
        kind: str,
        status: str,
        detail: str = "",
        preview: str | None = None,
    ) -> None:
        now = time.time()
        preview_val = "" if preview is None else preview
        await self.db.execute(
            """
            INSERT INTO outbox_status(message_id, owner_id, to_id, kind, status, created_at, updated_at, detail, preview)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(owner_id, message_id) DO UPDATE SET
                status=excluded.status,
                updated_at=excluded.updated_at,
                detail=excluded.detail,
                preview=CASE
                    WHEN excluded.preview = '' THEN outbox_status.preview
                    ELSE excluded.preview
                END
            """,
            (message_id, owner_id, to_id, kind, status, now, now, detail, preview_val),
        )
        await self.db.commit()

    async def list_outbox(self, owner_id: str, limit: int = 200) -> list[dict[str, Any]]:
        cur = await self.db.execute(
            """
            SELECT message_id, to_id, kind, status, created_at, updated_at, detail, preview
            FROM outbox_status WHERE owner_id = ? ORDER BY updated_at DESC LIMIT ?
            """,
            (owner_id, limit),
        )
        rows = await cur.fetchall()
        return [dict(r) for r in rows]

    async def touch_contact(self, device_id: str, display_name: str) -> None:
        now = time.time()
        await self.db.execute(
            """
            INSERT INTO contacts(device_id, display_name, last_seen, seen_count)
            VALUES (?, ?, ?, 1)
            ON CONFLICT(device_id) DO UPDATE SET
                display_name=excluded.display_name,
                last_seen=excluded.last_seen,
                seen_count=seen_count + 1
            """,
            (device_id, display_name, now),
        )
        await self.db.commit()

    async def recent_contacts(self, limit: int = 20) -> list[dict[str, Any]]:
        cur = await self.db.execute(
            """
            SELECT device_id, display_name, last_seen, seen_count
            FROM contacts ORDER BY last_seen DESC LIMIT ?
            """,
            (limit,),
        )
        return [dict(r) for r in await cur.fetchall()]

    async def set_path_hint(self, target_id: str, next_hop_id: str) -> None:
        await self.db.execute(
            """
            INSERT INTO path_hints(target_id, next_hop_id, updated_at)
            VALUES (?, ?, ?)
            ON CONFLICT(target_id) DO UPDATE SET
                next_hop_id=excluded.next_hop_id,
                updated_at=excluded.updated_at
            """,
            (target_id, next_hop_id, time.time()),
        )
        await self.db.commit()

    async def get_path_hint(self, target_id: str) -> str | None:
        cur = await self.db.execute(
            "SELECT next_hop_id FROM path_hints WHERE target_id = ?",
            (target_id,),
        )
        row = await cur.fetchone()
        return str(row["next_hop_id"]) if row else None
