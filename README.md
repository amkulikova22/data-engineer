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

Объем: 100 постов
Почему именно он: стабилен, позволяет продемонстрировать этап трансформации перед загрузкой в БД. 

Ссылка: https://jsonplaceholder.typicode.com/posts
