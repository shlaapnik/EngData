import json

import jsonschema
import pyarrow as pa
from confluent_kafka import Consumer
from pyiceberg.catalog.sql import SqlCatalog

from settings import ANSWERS_TABLE, BOOTSTRAP, CATALOG_URI, GROUP_SINK, TOPIC_ANSWERS, WAREHOUSE, log, schema

ANSWER_ARROW = pa.schema([("vacancy_id", pa.int64()), ("grade", pa.string()), ("work_format", pa.string()), ("model", pa.string()),
                          ("answered_at", pa.string())])

if __name__ == "__main__":
    answer_schema = schema("answer")
    table = SqlCatalog("local", uri=CATALOG_URI, warehouse=WAREHOUSE).load_table(ANSWERS_TABLE)
    seen = set(table.scan(selected_fields=("vacancy_id",)).to_arrow()["vacancy_id"].to_pylist())
    consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": GROUP_SINK, "enable.auto.commit": False,
                         "auto.offset.reset": "earliest"})
    consumer.subscribe([TOPIC_ANSWERS])
    log("sink.log", "запущен, группа", GROUP_SINK, "в таблице", ANSWERS_TABLE, "уже", len(seen), "ответов")

    while True:
        messages = [message for message in consumer.consume(num_messages=20, timeout=5.0) if not message.error()]

        if not messages:
            continue

        rows = []

        for message in messages:
            answer = json.loads((message.value() or b"").decode("utf-8"))
            jsonschema.validate(answer, answer_schema)

            if answer["vacancy_id"] in seen:
                log("sink.log", "дубль вакансии", answer["vacancy_id"], "offset", message.offset(), "пропускаю")
                continue

            seen.add(answer["vacancy_id"])
            rows.append(answer)

        if rows:
            table.append(pa.Table.from_pylist(rows, schema=ANSWER_ARROW))

        consumer.commit(asynchronous=False)
        log("sink.log", "записал", len(rows), "ответов, offset до", messages[-1].offset(), "всего в таблице", len(seen))
