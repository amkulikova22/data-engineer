import requests
from getpass import getpass

BASE_URL = "http://localhost:3001"

session = requests.Session()


def api(method, path, **kwargs):
    response = session.request(
        method,
        f"{BASE_URL}/api{path}",
        timeout=60,
        **kwargs,
    )
    response.raise_for_status()
    return response.json()


email = input("Metabase email: ")
password = getpass("Metabase password: ")

auth = api(
    "POST",
    "/session",
    json={
        "username": email,
        "password": password,
    },
)

session.headers["X-Metabase-Session"] = auth["id"]

print("PASS: авторизация выполнена")


databases = api("GET", "/database")["data"]

database = next(
    db for db in databases
    if db["name"] == "HW2 PostgreSQL"
)

database_id = database["id"]

print(f"PASS: база данных найдена, ID={database_id}")


metadata = api(
    "GET",
    f"/database/{database_id}/metadata",
)

table = next(
    table for table in metadata["tables"]
    if table["schema"] == "mart"
    and table["name"] == "v_posts_analytics"
)

table_id = table["id"]

fields = {
    field["name"]: field["id"]
    for field in table["fields"]
}

print(f"PASS: витрина найдена, ID={table_id}")

for name in ("post_id", "user_id", "post_status"):
    print(f"PASS: поле {name}, ID={fields[name]}")


def create_card(name, display, query, settings=None):
    existing_cards = api("GET", "/card")

    for card in existing_cards:
        if (
            card["name"] == name
            and card.get("database_id") == database_id
            and not card.get("archived")
        ):
            print(f"SKIP: карточка {name} уже существует")
            return card["id"]

    card = api(
        "POST",
        "/card",
        json={
            "name": name,
            "display": display,
            "dataset_query": {
                "database": database_id,
                "type": "query",
                "query": query,
            },
            "visualization_settings": settings or {},
            "collection_id": None,
        },
    )

    print(f"PASS: создана карточка {name}")
    return card["id"]


active_filter = [
    "=",
    ["field", fields["post_status"], None],
    "active",
]


kpi_id = create_card(
    name="KPI — Active Posts",
    display="scalar",
    query={
        "source-table": table_id,
        "aggregation": [["count"]],
        "filter": active_filter,
    },
)

authors_id = create_card(
    name="Posts by Author",
    display="bar",
    query={
        "source-table": table_id,
        "aggregation": [["count"]],
        "breakout": [
            ["field", fields["user_id"], None]
        ],
        "filter": active_filter,
    },
    settings={
        "graph.dimensions": ["user_id"],
        "graph.metrics": ["count"],
        "graph.x_axis.scale": "linear",
    },
)


details_id = create_card(
    name="Posts Details",
    display="table",
    query={
        "source-table": table_id,
        "order-by": [
            ["asc", ["field", fields["post_id"], None]]
        ],
    },
    settings={
        "table.pivot": False,
    },
)

print("PASS: все три карточки доступны")

dashboard_name = "Blog Analytics Dashboard"

dashboards = api("GET", "/dashboard")

existing_dashboard = next(
    (
        dashboard for dashboard in dashboards
        if dashboard["name"] == dashboard_name
        and not dashboard.get("archived")
    ),
    None,
)

if existing_dashboard:
    dashboard_id = existing_dashboard["id"]
    print("SKIP: дашборд уже существует")

else:
    parameter_id = "701a0928"

    parameters = [
        {
            "id": parameter_id,
            "name": "User ID",
            "slug": "user_id",
            "type": "number/=",
            "sectionId": "number",
            "isMultiSelect": False,
        }
    ]

    dashboard = api(
        "POST",
        "/dashboard",
        json={
            "name": dashboard_name,
            "description": "Analytics of blog posts and authors",
            "parameters": parameters,
        },
    )

    dashboard_id = dashboard["id"]

    def dashboard_card(card_id, temp_id, row, col, width, height):
        return {
            "id": temp_id,
            "card_id": card_id,
            "row": row,
            "col": col,
            "size_x": width,
            "size_y": height,
            "series": [],
            "visualization_settings": {},
            "parameter_mappings": [
                {
                    "parameter_id": parameter_id,
                    "card_id": card_id,
                    "target": [
                        "dimension",
                        [
                            "field",
                            fields["user_id"],
                            {"base-type": "type/Integer"},
                        ],
                        {"stage-number": 0},
                    ],
                }
            ],
        }

    dashcards = [
        dashboard_card(kpi_id, -1, 0, 0, 7, 6),
        dashboard_card(authors_id, -2, 0, 7, 12, 6),
        dashboard_card(details_id, -3, 6, 0, 19, 9),
    ]

    api(
        "PUT",
        f"/dashboard/{dashboard_id}",
        json={
            "parameters": parameters,
            "dashcards": dashcards,
        },
    )

    print("PASS: дашборд создан")


dashboard = api("GET", f"/dashboard/{dashboard_id}")

expected_cards = {kpi_id, authors_id, details_id}

actual_cards = {
    card["card_id"]
    for card in dashboard["dashcards"]
}

assert expected_cards.issubset(actual_cards), \
    "Не все карточки добавлены на дашборд"

print("PASS: все три карточки на дашборде")

user_filter = next(
    parameter for parameter in dashboard["parameters"]
    if parameter["slug"] == "user_id"
)

for card in dashboard["dashcards"]:
    if card["card_id"] in expected_cards:
        assert any(
            mapping["parameter_id"] == user_filter["id"]
            and mapping["target"][1][1] == fields["user_id"]
            for mapping in card["parameter_mappings"]
        ), "Фильтр не подключён к карточке"

print("PASS: фильтр User ID подключён ко всем карточкам")

print("\nMetabase setup completed successfully")
print(f"Dashboard: {BASE_URL}/dashboard/{dashboard_id}")
