from __future__ import annotations

import asyncio
import logging
import os
from functools import partial
from pathlib import Path

import asyncpg
from aiogram import Bot, Dispatcher

from admin_dl_all import AdminFilter, router as admin_router
from dead_letter_io import dump_dead_letter_jsonl, load_dead_letter_jsonl
from health_server import start_health_server
from replay_tokens_sqlite import SqliteReplayTokenStore
from search_buffer import SearchCountBuffer, flush_search_counts_pg

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


async def cleanup_loop(store: SqliteReplayTokenStore, interval: float = 3600.0) -> None:
    while True:
        await asyncio.sleep(interval)
        try:
            deleted = await store.cleanup()
            if deleted:
                logger.info("replay_tokens tozalandi: %d", deleted)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("cleanup_loop xatosi: %s", exc)


def _parse_admin_ids(raw: str) -> set[int]:
    ids: set[int] = set()
    for part in raw.split(","):
        item = part.strip()
        if not item:
            continue
        ids.add(int(item))
    return ids


async def main() -> None:
    bot_token = os.environ.get("BOT_TOKEN", "").strip()
    pg_dsn = os.environ.get("DATABASE_URL", "").strip()
    if not bot_token:
        raise RuntimeError("BOT_TOKEN muhit o'zgaruvchisi topilmadi")
    if not pg_dsn:
        raise RuntimeError("DATABASE_URL muhit o'zgaruvchisi topilmadi")

    admin_ids = _parse_admin_ids(os.environ.get("ADMIN_IDS", ""))
    dead_letter_path = Path("data/search_dead_letter.jsonl")

    health_runner = await start_health_server()
    pool = await asyncpg.create_pool(dsn=pg_dsn, min_size=1, max_size=5)
    flush_fn = partial(flush_search_counts_pg, pool)

    token_store = SqliteReplayTokenStore("data/replay_tokens.db")
    await token_store.init()
    await token_store.recover_stuck_in_flight()
    await token_store.cleanup()
    cleanup_task = asyncio.create_task(cleanup_loop(token_store))

    search_buffer = SearchCountBuffer(flush_fn=flush_fn, interval_seconds=120.0)
    await load_dead_letter_jsonl(search_buffer, dead_letter_path)
    await search_buffer.start()

    bot = Bot(token=bot_token)
    dp = Dispatcher()
    admin_router.message.filter(AdminFilter(admin_ids))
    admin_router.callback_query.filter(AdminFilter(admin_ids))
    dp.include_router(admin_router)

    try:
        await dp.start_polling(
            bot,
            search_buffer=search_buffer,
            dead_letter_path=dead_letter_path,
            flush_fn=flush_fn,
            token_store=token_store,
        )
    finally:
        await search_buffer.stop()
        await dump_dead_letter_jsonl(search_buffer, dead_letter_path)
        cleanup_task.cancel()
        await asyncio.gather(cleanup_task, return_exceptions=True)
        await token_store.close()
        await pool.close()
        await bot.session.close()
        await health_runner.cleanup()


if __name__ == "__main__":
    asyncio.run(main())
