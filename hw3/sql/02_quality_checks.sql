DO $$
DECLARE
    v_duplicate_keys BIGINT;
    v_missing_required BIGINT;
    v_invalid_status BIGINT;

    v_mart_total BIGINT;
    v_mart_unique BIGINT;
    v_mart_active BIGINT;
    v_mart_deleted BIGINT;
    v_mart_authors BIGINT;

    v_ods_total BIGINT;
    v_ods_unique BIGINT;
    v_ods_active BIGINT;
    v_ods_deleted BIGINT;
    v_ods_authors BIGINT;

    v_bad_text_metrics BIGINT;
BEGIN
    SELECT
        COUNT(*) - COUNT(DISTINCT post_id),
        COUNT(*) FILTER (
            WHERE post_id IS NULL
               OR user_id IS NULL
               OR last_change_batch_date IS NULL
               OR is_deleted IS NULL
               OR post_status IS NULL
               OR title IS NULL
               OR body IS NULL
        ),
        COUNT(*) FILTER (
            WHERE (is_deleted = TRUE  AND post_status <> 'deleted')
               OR (is_deleted = FALSE AND post_status <> 'active')
        )
    INTO v_duplicate_keys, v_missing_required, v_invalid_status
    FROM mart.v_posts_analytics;

    IF v_duplicate_keys > 0 THEN
        RAISE EXCEPTION 'FAIL: найдено дубликатов post_id: %', v_duplicate_keys;
    END IF;

    IF v_missing_required > 0 THEN
        RAISE EXCEPTION 'FAIL: строк с NULL в обязательных полях: %', v_missing_required;
    END IF;

    IF v_invalid_status > 0 THEN
        RAISE EXCEPTION 'FAIL: post_status не соответствует is_deleted в строках: %', v_invalid_status;
    END IF;

    RAISE NOTICE 'PASS 1: ключ post_id уникален, обязательные поля заполнены, статус согласован';

    SELECT
        COUNT(*),
        COUNT(DISTINCT post_id),
        COUNT(*) FILTER (WHERE is_deleted = FALSE),
        COUNT(*) FILTER (WHERE is_deleted = TRUE),
        COUNT(DISTINCT user_id)
    INTO v_mart_total, v_mart_unique, v_mart_active, v_mart_deleted, v_mart_authors
    FROM mart.v_posts_analytics;

    SELECT
        COUNT(*),
        COUNT(DISTINCT post_id),
        COUNT(*) FILTER (WHERE is_deleted = FALSE),
        COUNT(*) FILTER (WHERE is_deleted = TRUE),
        COUNT(DISTINCT user_id)
    INTO v_ods_total, v_ods_unique, v_ods_active, v_ods_deleted, v_ods_authors
    FROM ods.posts;

    IF ROW(v_mart_total, v_mart_unique, v_mart_active, v_mart_deleted, v_mart_authors)
       IS DISTINCT FROM
       ROW(v_ods_total, v_ods_unique, v_ods_active, v_ods_deleted, v_ods_authors) THEN
        RAISE EXCEPTION
            'FAIL: KPI mart (%) не совпадают с ODS (%)',
            ROW(v_mart_total, v_mart_unique, v_mart_active, v_mart_deleted, v_mart_authors),
            ROW(v_ods_total, v_ods_unique, v_ods_active, v_ods_deleted, v_ods_authors);
    END IF;

    RAISE NOTICE 'PASS 2: KPI витрины совпадают с независимым расчётом по ods.posts (строки=%, активные=%, удалённые=%, авторы=%)',
        v_mart_total, v_mart_active, v_mart_deleted, v_mart_authors;

    SELECT COUNT(*)
    INTO v_bad_text_metrics
    FROM mart.v_posts_analytics
    WHERE title_chars IS DISTINCT FROM char_length(title)
       OR body_chars IS DISTINCT FROM char_length(body)
       OR body_word_count IS DISTINCT FROM
          CASE
              WHEN NULLIF(btrim(body), '') IS NULL THEN 0
              ELSE cardinality(regexp_split_to_array(btrim(body), '\s+'))
          END;

    IF v_bad_text_metrics > 0 THEN
        RAISE EXCEPTION 'FAIL: некорректно рассчитаны текстовые показатели в строках: %', v_bad_text_metrics;
    END IF;

    RAISE NOTICE 'PASS 3: длина заголовка, длина текста и число слов пересчитаны корректно';
END;
$$;
