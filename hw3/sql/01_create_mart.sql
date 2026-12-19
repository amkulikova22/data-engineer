BEGIN;

CREATE SCHEMA IF NOT EXISTS mart;

CREATE OR REPLACE VIEW mart.v_posts_analytics AS
SELECT
    post_id,
    user_id,
    batch_date AS last_change_batch_date,
    is_deleted,
    CASE
        WHEN is_deleted THEN 'deleted'
        ELSE 'active'
    END AS post_status,
    title,
    body,
    char_length(title) AS title_chars,
    char_length(body) AS body_chars,
    CASE
        WHEN NULLIF(btrim(body), '') IS NULL THEN 0
        ELSE cardinality(regexp_split_to_array(btrim(body), '\s+'))
    END AS body_word_count
FROM ods.posts;

COMMENT ON SCHEMA mart IS
    'Аналитические витрины';

COMMENT ON VIEW mart.v_posts_analytics IS
    'Текущий аналитический срез публикаций: одна строка на post_id, включает активные и логически удалённые записи';

COMMENT ON COLUMN mart.v_posts_analytics.last_change_batch_date IS
    'Дата пакета, в котором состояние записи последний раз обновлялось в ODS';

COMMENT ON COLUMN mart.v_posts_analytics.body_word_count IS
    'Количество слов в body, рассчитанное как число последовательностей символов, разделённых пробелами';

COMMIT;
