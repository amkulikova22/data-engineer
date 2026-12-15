from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta
from pathlib import Path

import requests
from airflow.exceptions import AirflowFailException
from airflow.models.param import Param
from airflow.operators.python import get_current_context
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.decorators import dag, task

logger = logging.getLogger(__name__)

API_URL = "https://jsonplaceholder.typicode.com/posts"
POSTGRES_CONN_ID = "hw1_postgres"
SAMPLE_DIR = Path("/opt/airflow/sample_data")

DDL = """
CREATE SCHEMA IF NOT EXISTS stg;
CREATE SCHEMA IF NOT EXISTS ods;
CREATE SCHEMA IF NOT EXISTS meta;

CREATE TABLE IF NOT EXISTS stg.posts_raw (
    batch_date  DATE        NOT NULL,
    record_no   INTEGER     NOT NULL,
    payload     JSONB       NOT NULL,
    source_file TEXT        NOT NULL,
    loaded_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (batch_date, record_no)
);

CREATE TABLE IF NOT EXISTS ods.posts (
    post_id      INTEGER     PRIMARY KEY,
    user_id      INTEGER     NOT NULL,
    title        TEXT        NOT NULL,
    body         TEXT        NOT NULL,
    content_hash TEXT        NOT NULL,
    is_deleted   BOOLEAN     NOT NULL DEFAULT false,
    batch_date   DATE        NOT NULL,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS ods.posts_hist (
    post_id      INTEGER NOT NULL,
    user_id      INTEGER NOT NULL,
    title        TEXT    NOT NULL,
    body         TEXT    NOT NULL,
    content_hash TEXT    NOT NULL,
    is_deleted   BOOLEAN NOT NULL DEFAULT false,
    valid_from   DATE    NOT NULL,
    valid_to     DATE    NOT NULL DEFAULT DATE '9999-12-31',
    is_current   BOOLEAN NOT NULL DEFAULT true,
    PRIMARY KEY (post_id, valid_from)
);
CREATE UNIQUE INDEX IF NOT EXISTS posts_hist_one_current
    ON ods.posts_hist (post_id) WHERE is_current;

CREATE TABLE IF NOT EXISTS meta.load_log (
    batch_date    DATE        PRIMARY KEY,
    source_file   TEXT        NOT NULL,
    rows_in_batch INTEGER     NOT NULL,
    status        TEXT        NOT NULL,
    run_count     INTEGER     NOT NULL DEFAULT 1,
    ods_upserted  INTEGER,
    ods_deleted   INTEGER,
    hist_closed   INTEGER,
    hist_inserted INTEGER,
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
"""

STG_CHECKS = {
    "batch_not_empty": "SELECT (count(*) = 0)::int FROM stg.posts_raw WHERE batch_date = %(d)s",
    "not_null_fields": """
        SELECT count(*) FROM stg.posts_raw WHERE batch_date = %(d)s AND (
               payload->>'id' IS NULL OR payload->>'userId' IS NULL
            OR coalesce(btrim(payload->>'title'), '') = ''
            OR coalesce(btrim(payload->>'body'),  '') = '')""",
    "integer_keys": r"""
        SELECT count(*) FROM stg.posts_raw WHERE batch_date = %(d)s
           AND NOT (payload->>'id' ~ '^\d+$' AND payload->>'userId' ~ '^\d+$')""",
    "unique_post_id": """
        SELECT count(*) FROM (
            SELECT payload->>'id' FROM stg.posts_raw WHERE batch_date = %(d)s
            GROUP BY 1 HAVING count(*) > 1) x""",
    "user_id_in_1_10": r"""
        SELECT count(*) FROM stg.posts_raw WHERE batch_date = %(d)s
           AND CASE WHEN payload->>'userId' ~ '^\d+$'
                    THEN (payload->>'userId')::int END NOT BETWEEN 1 AND 10""",
}

ODS_CHECKS = {
    "ods_pk_unique": "SELECT count(*) - count(DISTINCT post_id) FROM ods.posts",
    "hist_one_current": """
        SELECT count(*) FROM (SELECT post_id FROM ods.posts_hist WHERE is_current
                              GROUP BY post_id HAVING count(*) > 1) x""",
    "hist_valid_interval": "SELECT count(*) FROM ods.posts_hist WHERE valid_from >= valid_to",
    "hist_no_overlap": """
        SELECT count(*) FROM ods.posts_hist a JOIN ods.posts_hist b
          ON a.post_id = b.post_id AND a.valid_from < b.valid_from AND a.valid_to > b.valid_from""",
}

UPSERT_ODS_SQL = """
WITH src AS (
    SELECT (payload->>'id')::int     AS post_id,
           (payload->>'userId')::int AS user_id,
           btrim(payload->>'title')  AS title,
           btrim(payload->>'body')   AS body
    FROM stg.posts_raw
    WHERE batch_date = %(d)s
)
INSERT INTO ods.posts AS t
    (post_id, user_id, title, body, content_hash, is_deleted, batch_date, updated_at)
SELECT post_id, user_id, title, body,
       md5(concat_ws('|', user_id, title, body)), false, %(d)s, now()
FROM src
ON CONFLICT (post_id) DO UPDATE SET
    user_id      = EXCLUDED.user_id,
    title        = EXCLUDED.title,
    body         = EXCLUDED.body,
    content_hash = EXCLUDED.content_hash,
    is_deleted   = false,
    batch_date   = EXCLUDED.batch_date,
    updated_at   = now()
WHERE t.batch_date <= EXCLUDED.batch_date
  AND (t.content_hash IS DISTINCT FROM EXCLUDED.content_hash OR t.is_deleted);
"""

SOFT_DELETE_SQL = """
UPDATE ods.posts t
SET is_deleted = true, batch_date = %(d)s, updated_at = now()
WHERE NOT t.is_deleted
  AND t.batch_date <= %(d)s
  AND NOT EXISTS (SELECT 1 FROM stg.posts_raw s
                  WHERE s.batch_date = %(d)s AND (s.payload->>'id')::int = t.post_id);
"""

CLOSE_HIST_SQL = """
UPDATE ods.posts_hist h
SET valid_to = p.batch_date, is_current = false
FROM ods.posts p
WHERE h.post_id = p.post_id
  AND h.is_current
  AND h.valid_from < p.batch_date
  AND (h.content_hash <> p.content_hash OR p.is_deleted);
"""

INSERT_HIST_SQL = """
INSERT INTO ods.posts_hist (post_id, user_id, title, body, content_hash, is_deleted, valid_from)
SELECT p.post_id, p.user_id, p.title, p.body, p.content_hash, p.is_deleted, p.batch_date
FROM ods.posts p
WHERE NOT EXISTS (
    SELECT 1 FROM ods.posts_hist h
    WHERE h.post_id = p.post_id AND h.is_current
      AND h.content_hash = p.content_hash
      AND h.is_deleted = p.is_deleted
);
"""


def _batch_date() -> str:
    return get_current_context()["params"]["batch_date"]


def _run_checks(checks: dict[str, str], params: dict | None = None) -> None:
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    failed = {}
    for name, sql in checks.items():
        violations = hook.get_first(sql, parameters=params)[0]
        logger.info("DQ %-22s violations=%s", name, violations)
        if violations:
            failed[name] = violations
    if failed:
        raise AirflowFailException(f"Проверки качества не пройдены: {failed}")
    logger.info("Все проверки (%d) пройдены", len(checks))


@dag(
    dag_id="jsonplaceholder_incremental_etl",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={
        "batch_date": Param("2026-12-01", type="string", description="Дата снапшота = ключ пакета"),
        "source": Param("file", type="string", enum=["file", "api"]),
    },
    default_args={"owner": "data-team", "retries": 2, "retry_delay": timedelta(minutes=1)},
    tags=["etl", "jsonplaceholder", "incremental", "hw2", "scd2"],
)
def jsonplaceholder_etl():

    @task
    def create_tables() -> None:
        """Создаёт схемы и таблицы STG, ODS, meta."""
        PostgresHook(postgres_conn_id=POSTGRES_CONN_ID).run(DDL)

    @task
    def extract() -> str:
        """Возвращает путь к файлу пакета. В режиме api — скачивает и сохраняет."""
        params = get_current_context()["params"]
        path = SAMPLE_DIR / f"posts_{params['batch_date']}.json"
        if params["source"] == "api":
            resp = requests.get(API_URL, timeout=10)
            resp.raise_for_status()
            path.write_text(json.dumps(resp.json(), ensure_ascii=False, indent=2), encoding="utf-8")
        if not path.exists():
            raise AirflowFailException(f"Нет входного файла {path}")
        return str(path)

    @task
    def load_to_stg(path: str) -> int:
        batch_date = _batch_date()
        records = json.loads(Path(path).read_text(encoding="utf-8"))
        rows = [
            (batch_date, i, json.dumps(r, ensure_ascii=False), Path(path).name)
            for i, r in enumerate(records, start=1)
        ]
        hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        conn = hook.get_conn()
        try:
            with conn:
                with conn.cursor() as cur:
                    cur.execute("DELETE FROM stg.posts_raw WHERE batch_date = %s", (batch_date,))
                    cur.executemany(
                        "INSERT INTO stg.posts_raw (batch_date, record_no, payload, source_file) "
                        "VALUES (%s, %s, %s::jsonb, %s)",
                        rows,
                    )
                    cur.execute(
                        "INSERT INTO meta.load_log (batch_date, source_file, rows_in_batch, status) "
                        "VALUES (%s, %s, %s, 'stg_loaded') "
                        "ON CONFLICT (batch_date) DO UPDATE SET "
                        "source_file = EXCLUDED.source_file, rows_in_batch = EXCLUDED.rows_in_batch, "
                        "status = 'stg_loaded', run_count = meta.load_log.run_count + 1, updated_at = now()",
                        (batch_date, Path(path).name, len(rows)),
                    )
        finally:
            conn.close()
        logger.info("STG: пакет %s, загружено %d строк", batch_date, len(rows))
        return len(rows)

    @task
    def check_stg() -> None:
        _run_checks(STG_CHECKS, {"d": _batch_date()})

    @task
    def upsert_ods() -> dict:
        d = {"d": _batch_date()}
        hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        return {
            "ods_upserted": hook.run(UPSERT_ODS_SQL, parameters=d),
            "ods_deleted": hook.run(SOFT_DELETE_SQL, parameters=d),
        }

    @task
    def apply_scd2() -> dict:
        d = {"d": _batch_date()}
        hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        return {
            "hist_closed": hook.run(CLOSE_HIST_SQL, parameters=d),
            "hist_inserted": hook.run(INSERT_HIST_SQL, parameters=d),
        }

    @task
    def check_ods() -> None:
        _run_checks(ODS_CHECKS)

    @task
    def finalize(ods_stats: dict, hist_stats: dict) -> None:
        PostgresHook(postgres_conn_id=POSTGRES_CONN_ID).run(
            "UPDATE meta.load_log SET status = 'success', "
            "ods_upserted = %(ods_upserted)s, ods_deleted = %(ods_deleted)s, "
            "hist_closed = %(hist_closed)s, hist_inserted = %(hist_inserted)s, "
            "updated_at = now() WHERE batch_date = %(d)s",
            parameters={**ods_stats, **hist_stats, "d": _batch_date()},
        )

    ddl = create_tables()
    path = extract()
    loaded = load_to_stg(path)
    stg_ok = check_stg()
    ods_stats = upsert_ods()
    hist_stats = apply_scd2()
    ods_ok = check_ods()
    done = finalize(ods_stats, hist_stats)

    ddl >> path >> loaded >> stg_ok >> ods_stats >> hist_stats >> ods_ok >> done


jsonplaceholder_etl()