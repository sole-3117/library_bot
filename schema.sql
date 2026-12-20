-- PostgreSQL: kitoblar, baholar va hissa qo'shish navbati
CREATE TABLE IF NOT EXISTS books (
    id BIGSERIAL PRIMARY KEY,
    channel_id BIGINT NOT NULL,
    message_id BIGINT NOT NULL,
    file_id TEXT NOT NULL,
    file_unique_id TEXT,
    title TEXT NOT NULL,
    author TEXT NOT NULL,
    search_text TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'active',
    rating_sum BIGINT NOT NULL DEFAULT 0,
    rating_count INTEGER NOT NULL DEFAULT 0,
    rating_avg REAL NOT NULL DEFAULT 0,
    search_count BIGINT NOT NULL DEFAULT 0,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (channel_id, message_id)
);

CREATE INDEX IF NOT EXISTS idx_books_top_rating
    ON books (rating_avg DESC, rating_count DESC)
    WHERE status = 'active';

CREATE INDEX IF NOT EXISTS idx_books_top_search
    ON books (search_count DESC)
    WHERE status = 'active';

CREATE TABLE IF NOT EXISTS book_ratings (
    book_id BIGINT NOT NULL REFERENCES books(id) ON DELETE CASCADE,
    user_id BIGINT NOT NULL,
    score SMALLINT NOT NULL CHECK (score BETWEEN 1 AND 5),
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (book_id, user_id)
);

CREATE TABLE IF NOT EXISTS submissions (
    id BIGSERIAL PRIMARY KEY,
    user_id BIGINT NOT NULL,
    title TEXT NOT NULL,
    author TEXT NOT NULL,
    temp_file_id TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    reviewed_by BIGINT,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);
