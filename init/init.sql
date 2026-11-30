CREATE SCHEMA IF NOT EXISTS public;
CREATE TABLE IF NOT EXISTS posts (
    id       INTEGER PRIMARY KEY,
    user_id  INTEGER NOT NULL,
    title    VARCHAR(255) NOT NULL,
    body     TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_posts_user_id ON posts (user_id);
