from __future__ import annotations

import asyncio
import logging
import time
from collections import defaultdict, deque
from dataclasses import dataclass
from typing import Awaitable, Callable

logger = logging.getLogger(__name__)

FlushFn = Callable[[list[tuple[int, int]]], Awaitable[None]]


@dataclass(slots=True)
class RetryBatch:
    items: list[tuple[int, int]]
    attempts: int = 0
    next_retry_at: float = 0.0


class SearchCountBuffer:
    def __init__(
        self,
        flush_fn: FlushFn,
        interval_seconds: float = 120.0,
        max_batch: int = 500,
        dedup_ttl_seconds: float = 300.0,
        max_seen_entries: int = 50_000,
        max_retries: int = 5,
        base_backoff_seconds: float = 5.0,
        max_backoff_seconds: float = 120.0,
        dead_letter_limit: int = 200,
    ) -> None:
        self._flush_fn = flush_fn
        self._interval = interval_seconds
        self._max_batch = max_batch
        self._dedup_ttl = dedup_ttl_seconds
        self._max_seen = max_seen_entries
        self._max_retries = max_retries
        self._base_backoff = base_backoff_seconds
        self._max_backoff = max_backoff_seconds
        self._dead_letter_limit = dead_letter_limit

        self._counts: dict[int, int] = defaultdict(int)
        self._seen: dict[tuple[int, int], float] = {}
        self._retry_queue: deque[RetryBatch] = deque()
        self._dead_letter: deque[RetryBatch] = deque(maxlen=dead_letter_limit)
        self._dropped_batches: int = 0

        self._lock = asyncio.Lock()
        self._flush_lock = asyncio.Lock()
        self._task: asyncio.Task | None = None
        self._stop_event = asyncio.Event()

    @property
    def dead_letter_count(self) -> int:
        return len(self._dead_letter)

    @property
    def dropped_batches_count(self) -> int:
        return self._dropped_batches

    def _purge_expired_locked(self, now: float) -> None:
        expired = [k for k, exp in self._seen.items() if exp <= now]
        for k in expired:
            del self._seen[k]

        overflow = len(self._seen) - self._max_seen
        if overflow > 0:
            oldest = sorted(self._seen.items(), key=lambda item: item[1])[:overflow]
            for k, _ in oldest:
                self._seen.pop(k, None)

    def _compute_backoff(self, attempts: int) -> float:
        return min(self._base_backoff * (2 ** max(0, attempts - 1)), self._max_backoff)

    async def record(self, book_id: int, user_id: int | None = None, delta: int = 1) -> bool:
        now = time.monotonic()
        should_flush = False

        async with self._lock:
            if user_id is not None:
                key = (user_id, book_id)
                exp = self._seen.get(key)
                if exp is not None and exp > now:
                    return False
                self._seen[key] = now + self._dedup_ttl
                if len(self._seen) > self._max_seen:
                    self._purge_expired_locked(now)

            self._counts[book_id] += delta
            if len(self._counts) >= self._max_batch:
                should_flush = True

        if should_flush:
            await self.flush()
        return True

    async def _send_with_retry(self, batch: RetryBatch, force_retry: bool = False) -> None:
        now = time.monotonic()
        try:
            await self._flush_fn(batch.items)
        except Exception as exc:
            batch.attempts += 1
            if self._dead_letter_limit == 0:
                self._dropped_batches += 1
                logger.warning("Batch dropped (dead_letter_limit=0): %s", exc)
                return

            if batch.attempts > self._max_retries:
                async with self._lock:
                    if len(self._dead_letter) >= self._dead_letter_limit:
                        self._dropped_batches += 1
                    self._dead_letter.append(batch)
                logger.error("Batch moved to dead-letter after %d attempts: %s", batch.attempts, exc)
                return

            backoff = 0.0 if force_retry else self._compute_backoff(batch.attempts)
            batch.next_retry_at = now + backoff
            async with self._lock:
                self._retry_queue.append(batch)
            logger.warning("Flush failed (%d/%d), retry in %.1fs: %s", batch.attempts, self._max_retries, backoff, exc)

    async def flush(self, force_retries: bool = False) -> None:
        async with self._flush_lock:
            now = time.monotonic()
            due_retries: list[RetryBatch] = []
            current_batch: list[tuple[int, int]] = []

            async with self._lock:
                if self._counts:
                    current_batch = list(self._counts.items())
                    self._counts.clear()
                    self._purge_expired_locked(now)

                remaining: deque[RetryBatch] = deque()
                while self._retry_queue:
                    entry = self._retry_queue.popleft()
                    if force_retries or entry.next_retry_at <= now:
                        due_retries.append(entry)
                    else:
                        remaining.append(entry)
                self._retry_queue = remaining

            for entry in due_retries:
                await self._send_with_retry(entry, force_retry=force_retries)

            if current_batch:
                await self._send_with_retry(RetryBatch(items=current_batch), force_retry=force_retries)

    async def drain_dead_letter(self) -> list[RetryBatch]:
        async with self._lock:
            items = list(self._dead_letter)
            self._dead_letter.clear()
        return items

    async def start(self) -> None:
        if self._task is None:
            self._stop_event.clear()
            self._task = asyncio.create_task(self._loop())

    async def stop(self) -> None:
        self._stop_event.set()
        if self._task is not None:
            await self._task
            self._task = None
        for _ in range(max(1, self._max_retries)):
            async with self._lock:
                has_work = bool(self._counts or self._retry_queue)
            if not has_work:
                break
            await self.flush(force_retries=True)

    async def _loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=self._interval)
            except asyncio.TimeoutError:
                await self.flush(force_retries=False)


async def flush_search_counts_pg(pool, batch: list[tuple[int, int]]) -> None:
    if not batch:
        return
    book_ids = [b_id for b_id, _ in batch]
    deltas = [cnt for _, cnt in batch]
    async with pool.acquire() as conn:
        await conn.execute(
            """
            UPDATE books AS b
            SET search_count = b.search_count + v.delta
            FROM UNNEST($1::bigint[], $2::bigint[]) AS v(book_id, delta)
            WHERE b.id = v.book_id
            """,
            book_ids,
            deltas,
        )
