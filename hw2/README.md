# ДЗ-2: Инкрементальный ELT JSONPlaceholder → PostgreSQL

> **Airflow 3 · PostgreSQL 15 · Docker Compose** — слои STG → ODS, инкрементальная загрузка, проверки качества, SCD2

## 1. Задача

Превратить разовый ETL из ДЗ-1 в **управляемый пайплайн в Apache Airflow**:

- разделить данные на слои **STG** (сырые) и **ODS** (очищенные);
- загружать данные **инкрементально**, а не перезаписью всей таблицы;
- безопасно **повторно обрабатывать** один и тот же пакет без дублей;
- останавливать загрузку при плохих данных с помощью **проверок качества**;
- хранить историю изменений (дополнение **SCD2**).

---

## 2. Связь с ДЗ-1 и обоснование замены

ДЗ-2 продолжает репозиторий [data-engineer](https://github.com/amkulikova22/data-engineer) и лежит в папке `hw2/`. Файлы ДЗ-1 в корне репозитория **не менялись**. Инфраструктура ДЗ-2 поднимается отдельным `docker-compose.yml`, чтобы стеки не конфликтовали:

| | ДЗ-1 | ДЗ-2 |
|---|---|---|
| Контейнер БД | `hw1` | `hw2` |
| Порт на хосте | `5432` | `5433` |

**Что заменено и почему:**

| | ДЗ-1 | ДЗ-2 | Зачем |
|---|---|---|---|
| Запуск | ручной Jupyter-ноутбук | DAG в Airflow с параметрами | воспроизводимость, повторы и наблюдаемость |
| Загрузка | `TRUNCATE + INSERT` всего набора | инкремент по `batch_date`, upsert по хешу | не перезаписывать неизменённые данные |
| Структура | одна таблица `posts` | `stg` → `ods` → `ods.posts_hist` | разделение сырых и чистых данных, история |
| Качество | нет проверок | 5 SQL-проверок, падение задачи | плохие данные не попадают в ODS |
| Повтор | перезаливка всего | идемпотентно на каждом слое | повторный запуск не создаёт дублей |

---

## 3. Источник данных

**JSONPlaceholder** — открытый фейковый REST API: `GET https://jsonplaceholder.typicode.com/posts` (100 постов).

Пример записи:

```json
{ "userId": 1, "id": 1, "title": "sunt aut facere ...", "body": "quia et suscipit ..." }
```

Для воспроизводимости и демонстрации инкремента вход зафиксирован в виде снапшотов в `sample_data/`:

| Файл | Содержимое |
|---|---|
| `posts_2026-12-01.json` | исходный срез, 100 постов |
| `posts_2026-12-02.json` | 2 обновления (посты 1 и 2), 1 удаление (пост 100), 1 вставка (пост 101) |
| `posts_2026-12-03.json` | намеренно «битый» пакет: NULL, дубликат `id`, недопустимый `userId` |

Генератор: `scripts/make_batches.py`. Файлы уже закоммичены, генератор нужен только для пересоздания.

---

## 4. Схема данных и гранулярность

### `stg.posts_raw` — сырой слой

| Поле | Тип | Описание |
|---|---|---|
| `batch_date` | DATE | ключ пакета (часть PK) |
| `record_no` | INTEGER | порядковый номер записи в пакете (часть PK) |
| `payload` | JSONB | исходный JSON поста целиком |
| `source_file` | TEXT | имя входного файла |
| `loaded_at` | TIMESTAMPTZ | время загрузки |

**Гранулярность:** одна строка = одна исходная запись одного пакета. **Ключ:** `(batch_date, record_no)`.

### `ods.posts` — очищенный слой (актуальное состояние)

| Поле | Тип | Описание |
|---|---|---|
| `post_id` | INTEGER | PK, бизнес-ключ |
| `user_id` | INTEGER | NOT NULL |
| `title`, `body` | TEXT | NOT NULL, очищены через `btrim()` |
| `content_hash` | TEXT | MD5 от (`user_id`, `title`, `body`), по нему находим изменения |
| `is_deleted` | BOOLEAN | признак удаления (soft delete) |
| `batch_date` | DATE | пакет последнего изменения |
| `updated_at` | TIMESTAMPTZ | время обновления |

**Гранулярность:** одна строка = один пост (текущая версия). **Ключ:** `post_id`.

### `ods.posts_hist` — история изменений (SCD2)

| Поле | Тип | Описание |
|---|---|---|
| `post_id`, `valid_from` | INTEGER, DATE | PK: бизнес-ключ + начало периода |
| `user_id`, `title`, `body`, `content_hash` | — | атрибуты версии |
| `valid_to` | DATE | конец периода, `9999-12-31` у актуальной версии |
| `is_current` | BOOLEAN | флаг актуальной версии |
| `is_deleted` | BOOLEAN | состояние на момент версии |

**Гранулярность:** одна строка = одна версия поста. **Ключ:** `(post_id, valid_from)`; уникальный partial index `(post_id) WHERE is_current`.

### `meta.load_log` — журнал загрузок

| Поле | Описание |
|---|---|
| `batch_date` (PK) | пакет |
| `status` | `stg_loaded` → `success` |
| `run_count` | сколько раз пакет запускался |
| `ods_upserted`, `ods_deleted`, `hist_closed`, `hist_inserted` | метрики последнего запуска |

**Гранулярность:** одна строка = один пакет.

---

## 5. Архитектура слоёв

```mermaid
flowchart LR
    A[(JSONPlaceholder API)] -. source=api .-> F[sample_data/<br/>posts_DATE.json]
    F --> S[stg.posts_raw<br/>сырые пакеты, JSONB]
    S --> Q{check_stg<br/>DQ-проверки}
    Q -- ok --> O[ods.posts<br/>upsert по хешу + soft delete]
    Q -. fail .-> X[[стоп: ODS не тронут]]
    O --> H[ods.posts_hist<br/>SCD2]
    H --> L[meta.load_log]
```

| Слой | Назначение |
|---|---|
| **STG** | хранит данные «как пришли», накапливает пакеты |
| **ODS** | очищенные типизированные данные, актуальное состояние |
| **ODS history** | все версии записей во времени |
| **META** | журнал и прогресс загрузок |

Задачи DAG `jsonplaceholder_incremental_etl`:

`create_tables` → `extract` → `load_to_stg` → `check_stg` → `upsert_ods` → `apply_scd2` → `check_ods` → `finalize`

Параметры запуска: `batch_date` (дата снапшота = ключ пакета) и `source` (`file` или `api`).

---

## 6. Запуск

```bash
cd hw2
cp .env.example .env        # заполнить AIRFLOW_FERNET_KEY и AIRFLOW_JWT_SECRET
# Fernet-ключ: python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"

# необязательно: снапшоты уже лежат в sample_data/
python scripts/make_batches.py

docker compose up -d
docker compose exec airflow-apiserver airflow dags unpause jsonplaceholder_incremental_etl

# 1) первый пакет
docker compose exec airflow-apiserver airflow dags trigger jsonplaceholder_incremental_etl \
  --conf '{"batch_date": "2026-12-01", "source": "file"}'

# 2) инкремент: обновления, удаление, вставка
docker compose exec airflow-apiserver airflow dags trigger jsonplaceholder_incremental_etl \
  --conf '{"batch_date": "2026-12-02", "source": "file"}'

# 3) битый пакет: ожидаемо падает check_stg
docker compose exec airflow-apiserver airflow dags trigger jsonplaceholder_incremental_etl \
  --conf '{"batch_date": "2026-12-03", "source": "file"}'

# посмотреть результат в БД
docker compose exec -T postgres psql -U postgres -d etl_db -p 5432 < sql/evidence.sql
```

Airflow UI: <http://localhost:8080> (логин и пароль из `.env`). Доступ к БД с хоста: порт `5433`.

---

## 7. Способ загрузки

**Инкрементальная загрузка по `batch_date`.** Источник отдаёт полный срез, поэтому изменения определяются сравнением хеша по бизнес-ключу `post_id`.

1. **Extract** — читает `sample_data/posts_{batch_date}.json` (в режиме `api` скачивает ответ и сохраняет его в этот файл).
2. **Load to STG** — `DELETE` строк пакета + `INSERT`, сырые записи сохраняются как JSONB.
3. **DQ-проверки** — задача `check_stg` проверяет пакет до трансформации (раздел 9).
4. **Upsert в ODS** — `INSERT ... ON CONFLICT (post_id) DO UPDATE ... WHERE content_hash IS DISTINCT FROM ...`: обновляются только изменённые строки. Записи, которых нет в пакете, помечаются `is_deleted = true`.
5. **SCD2** — закрываются версии изменённых и удалённых записей, добавляются новые (раздел 10).
6. **Finalize** — `meta.load_log` получает статус `success` и метрики.

**Опоздавшие пакеты** не затирают более новые данные: обновление применяется только при условии `t.batch_date <= EXCLUDED.batch_date`.

---

## 8. Повторная обработка

Повторный запуск того же `batch_date` **не создаёт дублей** на каждом слое:

| Слой | Механизм |
|---|---|
| STG | `DELETE` пакета по `batch_date` перед `INSERT` |
| ODS | `ON CONFLICT (post_id) DO UPDATE` + обновление только при смене хеша |
| SCD2 | `INSERT ... WHERE NOT EXISTS` по `(post_id, content_hash, is_deleted)` |
| META | в `meta.load_log` растёт только `run_count` |

**Подтверждение:** `evidence/01_batch_2026-12-01.txt` и `evidence/02_batch_2026-12-01_rerun.txt` — число строк в ODS и версий в истории одинаково, увеличился только `run_count`.

---

## 9. Проверки качества

Проверки выполняются отдельной задачей `check_stg` в слое STG, **до** переноса данных в ODS (реализовано 5 проверок):

| Проверка | Тип | Что проверяет |
|---|---|---|
| `batch_not_empty` | не пусто | в пакете есть записи |
| `not_null_fields` | NOT NULL | `id`, `userId` не NULL, `title` и `body` не пустые |
| `integer_keys` | тип | `id` и `userId` соответствуют `^\d+$` |
| `unique_post_id` | уникальность | нет дублей `id` в пакете |
| `user_id_in_1_10` | диапазон | `userId` от 1 до 10 |

При нарушении выбрасывается `AirflowFailException`: задача `check_stg` получает статус **failed**, следующие задачи не запускаются, повторных попыток нет.

**Демонстрация на пакете `2026-12-03`:** сработали `not_null_fields`, `unique_post_id`, `user_id_in_1_10`; в ODS строк с `batch_date = '2026-12-03'` — **0**.

![Graph View: check_stg failed](evidence/06_dq_failed_graph.jpeg)

![Лог AirflowFailException](evidence/07_dq_failed_log.jpeg)

Дополнительно: `evidence/05_dq_blocked_bad_data.txt` (плохие данные не попали в ODS) и `evidence/08_dag_runs_list.jpeg` (список запусков success/failed).

---

## 10. Выбранные дополнения: SCD2

Реализована история изменений постов в `ods.posts_hist` (SCD Type 2) на SQL внутри задач `upsert_ods` → `apply_scd2`.

- **Бизнес-ключ:** `post_id`.
- **Границы версий:** `valid_from` = `batch_date` пакета, в котором зафиксировано изменение; `valid_to` = `batch_date` следующего изменения (у актуальной версии `9999-12-31`).
- **Актуальная версия:** `is_current = true`, уникальность обеспечивает partial index `(post_id) WHERE is_current`.
- **Изменение атрибутов:** старая версия закрывается, добавляется новая.
- **Удаление:** предыдущая версия закрывается и создаётся финальная версия с `is_deleted = true`.
- **Повтор без лишних версий:** новая версия не вставляется, если уже есть версия с тем же `content_hash` и `is_deleted`.

**Демонстрация (`evidence/03_batch_2026-12-02.txt`):**

| Пост | Версий | Что произошло |
|---|---|---|
| 1, 2 | по 2 | старая закрыта `2026-12-02`, новая актуальна |
| 100 | 2 | старая закрыта, новая `is_deleted = true` |
| 101 | 1 | вставка `2026-12-02` |