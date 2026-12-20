from __future__ import annotations

import asyncio
import os
import time
from dataclasses import dataclass
from pathlib import Path

from aiogram import F, Router
from aiogram.filters import BaseFilter, Command
from aiogram.types import CallbackQuery, InlineKeyboardButton, InlineKeyboardMarkup, Message

from dead_letter_io import _deserialize_batch, replay_dead_letter_jsonl
from replay_tokens_sqlite import SqliteReplayTokenStore
from search_buffer import FlushFn, SearchCountBuffer

router = Router()
_replay_lock = asyncio.Lock()
REPLAY_CONFIRM_TTL_SECONDS = 300


class AdminFilter(BaseFilter):
    def __init__(self, admin_ids: set[int]) -> None:
        self.admin_ids = admin_ids

    async def __call__(self, event: Message | CallbackQuery) -> bool:
        user = event.from_user
        return bool(user and user.id in self.admin_ids)


@dataclass(slots=True)
class JsonlStats:
    exists: bool
    size_bytes: int
    batches: int
    unique_books: int
    total_delta: int
    corrupt_lines: int


def inspect_jsonl_sync(path: Path) -> JsonlStats:
    if not path.exists():
        return JsonlStats(False, 0, 0, 0, 0, 0)
    totals: dict[int, int] = {}
    batches = corrupt = 0
    for ln in path.read_text(encoding="utf-8").splitlines():
        if not ln.strip():
            continue
        try:
            batch = _deserialize_batch(ln)
            if batch is None:
                continue
            batches += 1
            for b_id, d in batch.items:
                totals[b_id] = totals.get(b_id, 0) + d
        except Exception:
            corrupt += 1
    return JsonlStats(True, path.stat().st_size, batches, len(totals), sum(totals.values()), corrupt)


def dl_replay_kb(nonce: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text="✅ Ha, replay qil", callback_data=f"dl_replay:yes:{nonce}"),
                InlineKeyboardButton(text="❌ Bekor qilish", callback_data=f"dl_replay:no:{nonce}"),
            ]
        ]
    )


def parse_nonce_callback(data: str) -> tuple[str, str] | None:
    parts = data.split(":")
    if len(parts) != 3 or parts[0] != "dl_replay" or parts[1] not in {"yes", "no"} or not parts[2]:
        return None
    return parts[1], parts[2]


async def _run_replay(dead_letter_path: Path, flush_fn: FlushFn) -> tuple[bool, str]:
    if not dead_letter_path.exists():
        return False, "ℹ️ JSONL dead-letter fayl topilmadi."
    raw_lines = await asyncio.to_thread(lambda: [ln for ln in dead_letter_path.read_text(encoding="utf-8").splitlines() if ln.strip()])
    valid, corrupt = [], []
    for ln in raw_lines:
        try:
            if _deserialize_batch(ln) is not None:
                valid.append(ln)
        except Exception:
            corrupt.append(ln)
    if not valid:
        return False, f"⚠️ Yuboriladigan sogʻlom batch yoʻq. Buzilgan qatorlar: {len(corrupt)}."

    staging = dead_letter_path.with_suffix(dead_letter_path.suffix + f".replay.{os.getpid()}.tmp")
    await asyncio.to_thread(lambda: staging.write_text("\n".join(valid) + "\n", encoding="utf-8"))
    try:
        res = await replay_dead_letter_jsonl(staging, flush_fn, chunk_size=500)
    except Exception as exc:
        await asyncio.to_thread(lambda: staging.unlink(missing_ok=True))
        return False, f"❌ Replay xatosi (fayl oʻchirilmadi): `{exc}`"

    def _cleanup() -> None:
        staging.unlink(missing_ok=True)
        if corrupt:
            bad = dead_letter_path.with_suffix(dead_letter_path.suffix + ".bad.jsonl")
            with bad.open("a", encoding="utf-8") as fh:
                for ln in corrupt:
                    fh.write(ln + "\n")
            tmp = dead_letter_path.with_suffix(dead_letter_path.suffix + ".tmp")
            tmp.write_text("\n".join(corrupt) + "\n", encoding="utf-8")
            os.replace(tmp, dead_letter_path)
        else:
            dead_letter_path.unlink(missing_ok=True)

    await asyncio.to_thread(_cleanup)
    return True, (
        "✅ *Replay yakunlandi*\n"
        f"• Batchlar: {res['batches']}\n"
        f"• Yangilangan kitoblar: {res['books']}\n"
        f"• Buzilgan qatorlar: {res['corrupt']}"
    )


@router.message(Command("dl_status"))
async def dl_status_cmd(message: Message, search_buffer: SearchCountBuffer, dead_letter_path: Path) -> None:
    stats = await asyncio.to_thread(inspect_jsonl_sync, dead_letter_path)
    async with search_buffer._lock:
        ram_pending = len(search_buffer._counts)
        ram_retry = len(search_buffer._retry_queue)
        ram_dl = len(search_buffer._dead_letter)
        dropped = search_buffer._dropped_batches_count

    file_block = (
        f"Fayl: `{dead_letter_path}` (mavjud emas)"
        if not stats.exists
        else (
            f"Fayl: `{dead_letter_path}` ({stats.size_bytes} bayt)\n"
            f"• Batchlar: {stats.batches}\n• Kitoblar: {stats.unique_books}\n"
            f"• Delta: {stats.total_delta}\n• Buzilgan: {stats.corrupt_lines}"
        )
    )
    await message.answer(
        f"📊 *Dead-Letter holati*\n\n*RAM:* pending={ram_pending}, retry={ram_retry}, dl={ram_dl}, dropped={dropped}\n\n*Disk:*\n{file_block}",
        parse_mode="Markdown",
    )


@router.message(Command("dl_replay"))
async def dl_replay_cmd(message: Message, dead_letter_path: Path, token_store: SqliteReplayTokenStore) -> None:
    if _replay_lock.locked():
        await message.answer("⏳ Replay allaqachon bajarilmoqda, kuting.")
        return
    stats = await asyncio.to_thread(inspect_jsonl_sync, dead_letter_path)
    if not stats.exists or stats.batches == 0:
        await message.answer("ℹ️ Qayta yuborish uchun tayyor JSONL batch topilmadi.")
        return

    nonce, _ = await token_store.issue(message.message_id, ttl_seconds=REPLAY_CONFIRM_TTL_SECONDS)
    await message.answer(
        f"⚠️ *Replay tasdigʻi* ({REPLAY_CONFIRM_TTL_SECONDS // 60} daqiqa, 1 martalik)\n\n"
        f"• Batchlar: {stats.batches}\n• Kitoblar: {stats.unique_books}\n"
        f"• Delta: {stats.total_delta}\n• Buzilgan: {stats.corrupt_lines}",
        reply_markup=dl_replay_kb(nonce),
        parse_mode="Markdown",
    )


@router.callback_query(F.data.startswith("dl_replay:no:"))
async def dl_replay_no_cb(callback: CallbackQuery, token_store: SqliteReplayTokenStore) -> None:
    parsed = parse_nonce_callback(callback.data or "")
    if not parsed:
        await callback.answer("Notoʻgʻri tugma", show_alert=True)
        return
    _, nonce = parsed
    ok, reason = await token_store.consume_cancel(nonce)
    if not ok:
        await callback.answer(f"Bloklandi: {reason}", show_alert=True)
        return
    if callback.message:
        await callback.message.edit_text("🛑 Replay bekor qilindi.")
    await callback.answer("Bekor qilindi")


@router.callback_query(F.data.startswith("dl_replay:yes:"))
async def dl_replay_yes_cb(
    callback: CallbackQuery,
    search_buffer: SearchCountBuffer,
    dead_letter_path: Path,
    flush_fn: FlushFn,
    token_store: SqliteReplayTokenStore,
) -> None:
    parsed = parse_nonce_callback(callback.data or "")
    if not parsed:
        await callback.answer("Notoʻgʻri tugma", show_alert=True)
        return
    _, nonce = parsed
    claimed, reason = await token_store.claim_for_execution(nonce)
    if not claimed:
        await callback.answer(f"Bloklandi: {reason}", show_alert=True)
        return

    if _replay_lock.locked():
        await token_store.release_on_error(nonce)
        await callback.answer("Boshqa replay ishlamoqda", show_alert=True)
        return

    async with _replay_lock:
        rec = await token_store.get(nonce)
        if rec is None or int(time.time()) > rec.expires_at:
            await token_store.mark_used(nonce)
            if callback.message:
                await callback.message.edit_text("⌛ Muddat tugadi (bloklandi).")
            await callback.answer("Muddat tugagan", show_alert=True)
            return

        if callback.message:
            await callback.message.edit_text("♻️ Bazaga qayta yuborilmoqda...", reply_markup=None)
        await callback.answer()

        ok, report = await _run_replay(dead_letter_path, flush_fn)
        if ok:
            await token_store.mark_used(nonce)
            report += f"\n• RAM dead-letter qoldigʻi: {search_buffer.dead_letter_count}"
        else:
            await token_store.release_on_error(nonce)

        if callback.message:
            await callback.message.edit_text(report, parse_mode="Markdown")
