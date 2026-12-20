from __future__ import annotations

import asyncpg
from aiogram import F, Router
from aiogram.filters import Command, CommandStart
from aiogram.types import CallbackQuery, InlineKeyboardButton, InlineKeyboardMarkup, Message

from ratings import upsert_rating_pg
from search_buffer import SearchCountBuffer

router = Router()


def book_actions_kb(book_id: int, current_avg: float, current_count: int) -> InlineKeyboardMarkup:
    stars = [
        InlineKeyboardButton(text=f"{i}⭐", callback_data=f"rate:{book_id}:{i}")
        for i in range(1, 6)
    ]
    return InlineKeyboardMarkup(
        inline_keyboard=[
            stars,
            [
                InlineKeyboardButton(
                    text=f"📊 Reyting: {current_avg:.2f} ({current_count})",
                    callback_data="noop",
                )
            ],
        ]
    )


def _format_book_caption(row: asyncpg.Record) -> str:
    return (
        f"📖 *{row['title']}*\n"
        f"✍️ Muallif: {row['author']}\n"
        f"⭐ Reyting: *{float(row['rating_avg']):.2f}* ({int(row['rating_count'])} ta baho)\n"
        f"🔎 Qidiruvlar: {int(row['search_count'])}"
    )


@router.message(CommandStart())
async def start_cmd(message: Message) -> None:
    await message.answer(
        "📚 *Kutubxona botiga xush kelibsiz!*\n\n"
        "• Kitob nomi yoki muallifini yozing — faylni topib yuboraman.\n"
        "• `/top` — eng mashhur va yuqori baholangan kitoblar.\n"
        "• Har bir kitob ostidagi `1⭐–5⭐` tugmalari bilan baho bering.",
        parse_mode="Markdown",
    )


@router.message(Command("top"))
async def top_books_cmd(message: Message, pool: asyncpg.Pool) -> None:
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT id, title, author, rating_avg, rating_count, search_count
            FROM books
            WHERE status = 'active'
            ORDER BY rating_avg DESC, search_count DESC
            LIMIT 10
            """
        )

    if not rows:
        await message.answer("ℹ️ Hozircha faol kitoblar topilmadi.")
        return

    lines = ["🏆 *TOP-10 Kitoblar*\n"]
    for idx, r in enumerate(rows, start=1):
        lines.append(
            f"{idx}. *{r['title']}* — {r['author']} "
            f"(`{float(r['rating_avg']):.2f}⭐`, {int(r['search_count'])} qidiruv)"
        )
    await message.answer("\n".join(lines), parse_mode="Markdown")


@router.message(F.text, ~F.text.startswith("/"))
async def search_book_msg(
    message: Message,
    pool: asyncpg.Pool,
    search_buffer: SearchCountBuffer,
) -> None:
    query = (message.text or "").strip()
    if len(query) < 2:
        await message.answer("Kamida 2 ta belgi kiriting.")
        return

    pattern = f"%{query.lower()}%"
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT id, file_id, title, author, rating_avg, rating_count, search_count
            FROM books
            WHERE status = 'active'
              AND (
                  LOWER(search_text) LIKE $1
                  OR LOWER(title) LIKE $1
                  OR LOWER(author) LIKE $1
              )
            ORDER BY rating_avg DESC, search_count DESC
            LIMIT 5
            """,
            pattern,
        )

    if not rows:
        await message.answer(f"🔍 `{query}` boʻyicha kitob topilmadi.", parse_mode="Markdown")
        return

    user_id = message.from_user.id if message.from_user else None
    for row in rows:
        book_id = int(row["id"])
        await search_buffer.record(book_id=book_id, user_id=user_id, delta=1)
        await message.answer_document(
            document=row["file_id"],
            caption=_format_book_caption(row),
            reply_markup=book_actions_kb(
                book_id=book_id,
                current_avg=float(row["rating_avg"]),
                current_count=int(row["rating_count"]),
            ),
            parse_mode="Markdown",
        )


@router.callback_query(F.data == "noop")
async def noop_cb(callback: CallbackQuery) -> None:
    await callback.answer()


@router.callback_query(F.data.startswith("rate:"))
async def rate_book_cb(callback: CallbackQuery, pool: asyncpg.Pool) -> None:
    if not callback.from_user or not callback.data:
        await callback.answer("Foydalanuvchi aniqlanmadi", show_alert=True)
        return

    parts = callback.data.split(":")
    if len(parts) != 3:
        await callback.answer("Notoʻgʻri baho formati", show_alert=True)
        return

    try:
        book_id = int(parts[1])
        score = int(parts[2])
    except ValueError:
        await callback.answer("Notoʻgʻri qiymat", show_alert=True)
        return

    if not (1 <= score <= 5):
        await callback.answer("Baho 1 dan 5 gacha boʻlishi kerak", show_alert=True)
        return

    async with pool.acquire() as conn:
        exists = await conn.fetchval(
            "SELECT 1 FROM books WHERE id = $1 AND status = 'active'",
            book_id,
        )
        if not exists:
            await callback.answer("Kitob topilmadi yoki faol emas", show_alert=True)
            return

        summary = await upsert_rating_pg(
            conn=conn,
            book_id=book_id,
            user_id=callback.from_user.id,
            score=score,
        )
        row = await conn.fetchrow(
            """
            SELECT id, title, author, rating_avg, rating_count, search_count
            FROM books
            WHERE id = $1
            """,
            book_id,
        )

    if callback.message and row:
        try:
            await callback.message.edit_caption(
                caption=_format_book_caption(row),
                reply_markup=book_actions_kb(
                    book_id=book_id,
                    current_avg=summary.rating_avg,
                    current_count=summary.rating_count,
                ),
                parse_mode="Markdown",
            )
        except Exception:
            pass

    await callback.answer(
        f"✅ {score}⭐ baho saqlandi! Oʻrtacha: {summary.rating_avg:.2f}",
        show_alert=False,
    )
