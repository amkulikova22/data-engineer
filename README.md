# data-engineer

**Источник**
JSONPlaceholder (REST API)

**Описание данных**: Тестовые посты с блога
**Схема источника**:

  | Поле     | Тип     | Описание              |
  |----------|---------|-----------------------|
  | id       | integer | Уникальный ID поста   |
  | userId   | integer | ID автора             |
  | title    | string  | Заголовок поста       |
  | body     | string  | Текст поста           |

**Пример ответа API**:
  ```json
  {
    "userId": 1,
    "id": 1,
    "title": "sunt aut facere repellat provident occaecati excepturi optio reprehenderit",
    "body": "quia et suscipit\nsuscipit recusandae consequuntur ..."
  }
```
Объем: 100 постов
Почему именно он: стабилен, позволяет продемонстрировать этап трансформации перед загрузкой в БД. 

Ссылка: https://jsonplaceholder.typicode.com/posts

**Целевая таблица** `posts` в PostgreSQL:

| Поле    | Тип                  | Описание                                  |
|---------|----------------------|-------------------------------------------|
| id      | INTEGER PRIMARY KEY  | Уникальный идентификатор поста            |
| user_id | INTEGER NOT NULL     | ID автора (переименовано из `userId`)     |
| title   | VARCHAR(255) NOT NULL| Заголовок поста                           |
| body    | TEXT NOT NULL        | Текст поста                               |


## Архитектура пайплайна

```mermaid
flowchart LR
    A[JSONPlaceholder REST API] -->|HTTP GET| B[Extract: requests]
    B --> C[Transform: pandas]
    C --> D[Load: psycopg]
    D --> E[(PostgreSQL 15)]
```

**Поток данных:**

1. **Extract** — `requests.get()` с обработкой ошибок и таймаутом.
2. **Transform** — `pandas`: переименование колонок, приведение типов, проверка на NULL.
3. **Load** — `psycopg`: `TRUNCATE + INSERT`, batch-вставка через `executemany`.


**Как запустить**
Python 3.12+
Docker Desktop (запущен)

# 1. Клонировать репозиторий
git clone https://github.com/amkulikova22/data-engineer.git
cd data-engineer

# 2. Создать и активировать виртуальное окружение
python3 -m venv .venv
source .venv/bin/activate

# 3. Скопировать переменные окружения
cp .env.example .env

# 4. Установить зависимости
pip install -r requirements.txt

# 5. Поднять БД
docker compose up -d

# 6. Запустить ноутбук
jupyter notebook notebooks/etl.ipynb

# 7. В ноутбуке: Kernel → Restart & Run All

<img width="1264" height="832" alt="image" src="https://github.com/user-attachments/assets/291ae9a2-98c0-440d-a2e9-9fc5e5e041e7" />

