from __future__ import annotations

import secrets
import time
from dataclasses import dataclass
from enum import Enum
from pathlib import Path

import aiosqlite


class TokenState(str, Enum):
    PENDING = "pending"
    IN_FLIGHT = "in_flight"
    USED = "used"


@dataclass(slots=True)
class ReplayTokenRecord:
    msg_id: int
    expires_at: int
    state: TokenState


class SqliteReplayTokenStore:
    def __init__(self, db_path: str | Path = "data/replay_tokens.db") -> None:
        self._db_path = Path(db_path)
        self._db: aiosqlite.Connection | None = None

    async def init(self) -> None:
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        self._db = await aiosqlite.connect(self._db_path)
        await self._db.execute("PRAGMA journal_mode=WAL;")
        await self._db.execute("PRAGMA synchronous=NORMAL;")
        await self._db.execute("PRAGMA busy_timeout=5000;")
        await self._db.executescript(
            """
            CREATE TABLE IF NOT EXISTS replay_tokens (
                nonce TEXT PRIMARY KEY,
                msg_id BIGINT NOT NULL,
                expires_at INTEGER NOT NULL,
                state TEXT NOT NULL CHECK (state IN ('pending', 'in_flight', 'used')),
                created_at INTEGER NOT NULL,
                updated_at INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_replay_tokens_expires_at ON replay_tokens (expires_at);
            CREATE INDEX IF NOT EXISTS idx_replay_tokens_state_updated ON replay_tokens (state, updated_at);
            """
        )
        await self._db.commit()

    async def close(self) -> None:
        if self._db is not None:
            await self._db.close()
            self._db = None

    def _require_db(self) -> aiosqlite.Connection:
        if self._db is None:
            raise RuntimeError("SqliteReplayTokenStore.init() chaqirilmagan")
        return self._db

    async def recover_stuck_in_flight(self, stale_after_seconds: int = 600) -> int:
        db = self._require_db()
        now = int(time.time())
        cur = await db.execute(
            "UPDATE replay_tokens SET state = 'used', updated_at = ? WHERE state = 'in_flight' AND updated_at <= ?",
            (now, now - stale_after_seconds),
        )
        await db.commit()
        return cur.rowcount

    async def issue(self, msg_id: int, ttl_seconds: int = 300) -> tuple[str, int]:
        db = self._require_db()
        now = int(time.time())
        expires_at = now + ttl_seconds
        nonce = secrets.token_urlsafe(8)
        await db.execute(
            "INSERT INTO replay_tokens (nonce, msg_id, expires_at, state, created_at, updated_at) VALUES (?, ?, ?, 'pending', ?, ?)",
            (nonce, msg_id, expires_at, now, now),
        )
        await db.commit()
        return nonce, expires_at

    async def get(self, nonce: str) -> ReplayTokenRecord | None:
        db = self._require_db()
        cur = await db.execute("SELECT msg_id, expires_at, state FROM replay_tokens WHERE nonce = ?", (nonce,))
        row = await cur.fetchone()
        return ReplayTokenRecord(int(row[0]), int(row[1]), TokenState(row[2])) if row else None

    async def claim_for_execution(self, nonce: str, now: int | None = None) -> tuple[bool, str]:
        db = self._require_db()
        ts = int(time.time()) if now is None else now
        await db.execute("BEGIN IMMEDIATE")
        try:
            cur = await db.execute("SELECT expires_at, state FROM replay_tokens WHERE nonce = ?", (nonce,))
            row = await cur.fetchone()
            if row is None:
                await db.commit()
                return False, "not_found"
            expires_at, state = int(row[0]), str(row[1])
            if ts > expires_at:
                await db.execute("UPDATE replay_tokens SET state = 'used', updated_at = ? WHERE nonce = ?", (ts, nonce))
                await db.commit()
                return False, "expired"
            if state == TokenState.USED.value:
                await db.commit()
                return False, "already_used"
            if state == TokenState.IN_FLIGHT.value:
                await db.commit()
                return False, "in_flight"
            upd = await db.execute(
                "UPDATE replay_tokens SET state = 'in_flight', updated_at = ? WHERE nonce = ? AND state = 'pending'",
                (ts, nonce),
            )
            await db.commit()
            return (True, "ok") if upd.rowcount == 1 else (False, "in_flight")
        except Exception:
            await db.rollback()
            raise

    async def mark_used(self, nonce: str) -> None:
        db = self._require_db()
        await db.execute("UPDATE replay_tokens SET state = 'used', updated_at = ? WHERE nonce = ?", (int(time.time()), nonce))
        await db.commit()

    async def release_on_error(self, nonce: str) -> None:
        db = self._require_db()
        await db.execute(
            "UPDATE replay_tokens SET state = 'pending', updated_at = ? WHERE nonce = ? AND state = 'in_flight'",
            (int(time.time()), nonce),
        )
        await db.commit()

    async def consume_cancel(self, nonce: str, now: int | None = None) -> tuple[bool, str]:
        db = self._require_db()
        ts = int(time.time()) if now is None else now
        await db.execute("BEGIN IMMEDIATE")
        try:
            cur = await db.execute("SELECT expires_at, state FROM replay_tokens WHERE nonce = ?", (nonce,))
            row = await cur.fetchone()
            if row is None:
                await db.commit()
                return False, "not_found"
            expires_at, state = int(row[0]), str(row[1])
            if ts > expires_at:
                await db.execute("UPDATE replay_tokens SET state = 'used', updated_at = ? WHERE nonce = ?", (ts, nonce))
                await db.commit()
                return False, "expired"
            if state in (TokenState.USED.value, TokenState.IN_FLIGHT.value):
                await db.commit()
                return False, "already_used" if state == TokenState.USED.value else "in_flight"
            await db.execute("UPDATE replay_tokens SET state = 'used', updated_at = ? WHERE nonce = ?", (ts, nonce))
            await db.commit()
            return True, "cancelled"
        except Exception:
            await db.rollback()
            raise

    async def cleanup(self, expired_grace_seconds: int = 86_400, used_retention_seconds: int = 604_800, batch_limit: int = 1_000) -> int:
        db = self._require_db()
        now = int(time.time())
        cur = await db.execute(
            """
            DELETE FROM replay_tokens
            WHERE nonce IN (
                SELECT nonce FROM replay_tokens
                WHERE (state = 'pending' AND expires_at <= ?)
                   OR (state = 'used' AND updated_at <= ?)
                LIMIT ?
            )
            """,
            (now - expired_grace_seconds, now - used_retention_seconds, batch_limit),
        )
        await db.commit()
        return cur.rowcount
