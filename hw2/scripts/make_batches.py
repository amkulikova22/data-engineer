import copy
import json
from pathlib import Path
import requests

OUT = Path(__file__).resolve().parent.parent / "sample_data"
OUT.mkdir(exist_ok=True)

def dump(name: str, data: list[dict]) -> None:
    (OUT / name).write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"{name}: {len(data)} записей")

base = requests.get("https://jsonplaceholder.typicode.com/posts", timeout=10).json()

dump("posts_2026-12-01.json", base)
b2 = copy.deepcopy(base)
b2[0]["title"] = "updated title for post 1"
b2[1]["body"] = "updated body for post 2"
b2 = [p for p in b2 if p["id"] != 100]
b2.append({"userId": 10, "id": 101, "title": "new post 101", "body": "brand new post"})
dump("posts_2026-12-02.json", b2)

bad = copy.deepcopy(b2)
bad[2]["title"] = None
bad[3]["userId"] = 999
bad.append(copy.deepcopy(bad[4]))
dump("posts_2026-12-03.json", bad)
