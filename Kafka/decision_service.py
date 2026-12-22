import json
import os

import jsonschema
from confluent_kafka import Consumer, Producer

from decision import decide
from settings import BOOTSTRAP, GROUP_SERVICE, MODEL, TOPIC_ANSWERS, TOPIC_VACANCIES, log, now, schema

if __name__ == "__main__":
    vacancy_schema = schema("vacancy")
    answer_schema = schema("answer")
    consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": GROUP_SERVICE, "enable.auto.commit": False,
                         "auto.offset.reset": "earliest"})
    producer = Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all", "enable.idempotence": True})
    consumer.subscribe([TOPIC_VACANCIES])
    log("decision_service.log", "запущен, pid", os.getpid(), "группа", GROUP_SERVICE, "читаю", TOPIC_VACANCIES)
    first = True

    while True:
        message = consumer.poll(1.0)

        if message is None:
            continue

        if message.error():
            log("decision_service.log", "ошибка Kafka", message.error())
            continue

        if first:
            log("decision_service.log", "первое сообщение после запуска, offset", message.offset())
            first = False

        vacancy = json.loads((message.value() or b"").decode("utf-8"))
        jsonschema.validate(vacancy, vacancy_schema)
        result = decide(vacancy["name"], vacancy["description"])
        answer = {"vacancy_id": vacancy["vacancy_id"], "grade": result["grade"], "work_format": result["work_format"],
                  "model": MODEL, "answered_at": now()}
        jsonschema.validate(answer, answer_schema)
        producer.produce(TOPIC_ANSWERS, key=str(answer["vacancy_id"]), value=json.dumps(answer, ensure_ascii=False).encode("utf-8"))
        producer.flush()
        consumer.commit(message=message, asynchronous=False)
        log("decision_service.log", "offset", message.offset(), "вакансия", vacancy["vacancy_id"], "частей", result["chunks"],
            "грейд", answer["grade"], "формат", answer["work_format"], "за", result["seconds"], "с")
