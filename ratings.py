from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol


class AsyncConn(Protocol):
    async def execute(self, query: str, *args): ...
    async def fetchrow(self, query: str, *args): ...


@dataclass(slots=True)
class RatingSummary:
    rating_sum: int
    rating_count: int
    rating_avg: float


async def upsert_rating_pg(conn: AsyncConn, book_id: int, user_id: int, score: int) -> RatingSummary:
    if not (1 <= score <= 5):
        raise ValueError("Score must be between 1 and 5")

    async with conn.transaction():
        prev = await conn.fetchrow(
            "SELECT score FROM book_ratings WHERE book_id = $1 AND user_id = $2",
            book_id,
            user_id,
        )

        if prev is None:
            await conn.execute(
                "INSERT INTO book_ratings (book_id, user_id, score) VALUES ($1, $2, $3)",
                book_id,
                user_id,
                score,
            )
            row = await conn.fetchrow(
                """
                UPDATE books
                SET rating_sum = rating_sum + $2,
                    rating_count = rating_count + 1,
                    rating_avg = ROUND(((rating_sum + $2)::numeric / (rating_count + 1)), 2)
                WHERE id = $1
                RETURNING rating_sum, rating_count, rating_avg
                """,
                book_id,
                score,
            )
        else:
            delta = score - int(prev["score"])
            await conn.execute(
                """
                UPDATE book_ratings
                SET score = $3, updated_at = CURRENT_TIMESTAMP
                WHERE book_id = $1 AND user_id = $2
                """,
                book_id,
                user_id,
                score,
            )
            row = await conn.fetchrow(
                """
                UPDATE books
                SET rating_sum = rating_sum + $2,
                    rating_avg = CASE
                        WHEN rating_count = 0 THEN 0
                        ELSE ROUND(((rating_sum + $2)::numeric / rating_count), 2)
                    END
                WHERE id = $1
                RETURNING rating_sum, rating_count, rating_avg
                """,
                book_id,
                delta,
            )

    return RatingSummary(
        rating_sum=int(row["rating_sum"]),
        rating_count=int(row["rating_count"]),
        rating_avg=float(row["rating_avg"]),
    )
