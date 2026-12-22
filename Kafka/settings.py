import json
from datetime import datetime
from pathlib import Path
from typing import Any

PROJECT = Path(__file__).resolve().parent
LOGS = PROJECT / "logs"
BOOTSTRAP = "localhost:9092"
TOPIC_VACANCIES = "vacancies"
TOPIC_ANSWERS = "answers"
GROUP_SERVICE = "decision-service"
GROUP_SINK = "iceberg-sink"
BACKEND = "http://127.0.0.1:8088"
MODEL = "ai-forever/FRIDA-Decisions"
ICEBERG = PROJECT.parent / "Iceberg"
CATALOG_URI = "sqlite:///" + (ICEBERG / "catalog.db").as_posix()
WAREHOUSE = (ICEBERG / "warehouse").as_posix()
SILVER_TABLE = "silver.go_vacancies"
ANSWERS_TABLE = "stream.vacancy_answers"


def now() -> str:
    return datetime.now().isoformat(timespec="seconds")


def schema(name: str) -> dict[str, Any]:
    return json.loads((PROJECT / "schemas" / (name + ".schema.json")).read_text(encoding="utf-8"))


def log(file: str, *parts: object) -> None:
    line = now() + " " + " ".join(str(part) for part in parts)
    print(line, flush=True)
    LOGS.mkdir(exist_ok=True)

    with (LOGS / file).open("a", encoding="utf-8") as stream:
        stream.write(line + "\n")
