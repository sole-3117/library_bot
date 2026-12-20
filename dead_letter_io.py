from __future__ import annotations

import asyncio
import json
import os
import time
from pathlib import Path

from search_buffer import FlushFn, RetryBatch, SearchCountBuffer


def _serialize_batch(batch: RetryBatch, now_epoch: float) -> str:
    return json.dumps(
        {
            "saved_at": now_epoch,
            "attempts": batch.attempts,
            "items": [[int(b), int(d)] for b, d in batch.items],
        },
        separators=(",", ":"),
    )


def _deserialize_batch(line: str) -> RetryBatch | None:
    raw = line.strip()
    if not raw:
        return None
    data = json.loads(raw)
    items = [(int(b), int(d)) for b, d in data.get("items", []) if int(d) != 0]
    if not items:
        return None
    return RetryBatch(items=items, attempts=int(data.get("attempts", 0)), next_retry_at=0.0)


async def dump_dead_letter_jsonl(buffer: SearchCountBuffer, path: str | Path, merge_with_existing: bool = True) -> int:
    batches = await buffer.drain_dead_letter()
    if not batches:
        return 0

    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    now_epoch = time.time()

    def _write_sync() -> int:
        existing = (
            [ln for ln in target.read_text(encoding="utf-8").splitlines() if ln.strip()]
            if merge_with_existing and target.exists()
            else []
        )
        new_lines = [_serialize_batch(b, now_epoch) for b in batches]
        tmp_path = target.with_suffix(target.suffix + ".tmp")
        with tmp_path.open("w", encoding="utf-8") as fh:
            for ln in existing + new_lines:
                fh.write(ln + "\n")
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, target)
        return len(new_lines)

    return await asyncio.to_thread(_write_sync)


async def load_dead_letter_jsonl(buffer: SearchCountBuffer, path: str | Path, consume_file: bool = True) -> dict[str, int]:
    target = Path(path)
    if not target.exists():
        return {"loaded": 0, "corrupt": 0}

    def _read_sync() -> tuple[list[RetryBatch], list[str]]:
        loaded, corrupt = [], []
        for ln in target.read_text(encoding="utf-8").splitlines():
            if not ln.strip():
                continue
            try:
                batch = _deserialize_batch(ln)
                if batch is not None:
                    batch.attempts = 0
                    loaded.append(batch)
            except Exception:
                corrupt.append(ln)
        return loaded, corrupt

    loaded, corrupt = await asyncio.to_thread(_read_sync)
    if loaded:
        async with buffer._lock:
            for batch in reversed(loaded):
                buffer._retry_queue.appendleft(batch)

    def _cleanup_sync() -> None:
        if corrupt:
            bad_path = target.with_suffix(target.suffix + ".bad.jsonl")
            with bad_path.open("a", encoding="utf-8") as fh:
                for ln in corrupt:
                    fh.write(ln + "\n")
        if consume_file:
            if corrupt:
                tmp_path = target.with_suffix(target.suffix + ".tmp")
                tmp_path.write_text("\n".join(corrupt) + "\n", encoding="utf-8")
                os.replace(tmp_path, target)
            else:
                target.unlink(missing_ok=True)

    await asyncio.to_thread(_cleanup_sync)
    return {"loaded": len(loaded), "corrupt": len(corrupt)}


async def replay_dead_letter_jsonl(path: str | Path, flush_fn: FlushFn, chunk_size: int = 500) -> dict[str, int]:
    target = Path(path)
    if not target.exists():
        return {"batches": 0, "books": 0, "corrupt": 0}

    merged: dict[int, int] = {}
    batches_count = 0
    corrupt_count = 0

    for ln in target.read_text(encoding="utf-8").splitlines():
        if not ln.strip():
            continue
        try:
            batch = _deserialize_batch(ln)
            if batch is None:
                continue
            batches_count += 1
            for b_id, delta in batch.items:
                merged[b_id] = merged.get(b_id, 0) + delta
        except Exception:
            corrupt_count += 1

    entries = list(merged.items())
    for i in range(0, len(entries), chunk_size):
        await flush_fn(entries[i : i + chunk_size])

    return {"batches": batches_count, "books": len(entries), "corrupt": corrupt_count}
