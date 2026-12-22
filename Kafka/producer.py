import json
import time

import jsonschema
from confluent_kafka import KafkaError, Message, Producer

from settings import BOOTSTRAP, PROJECT, TOPIC_VACANCIES, log, now, schema

PAUSE = 0.1


def delivered(error: KafkaError | None, message: Message) -> None:
    if error is not None:
        raise RuntimeError("сообщение не доставлено: " + str(error))

    log("producer.log", "отправил вакансию", (message.key() or b"").decode(), "в", message.topic(), "offset", message.offset())


if __name__ == "__main__":
    vacancy_schema = schema("vacancy")
    batch = json.loads((PROJECT / "batch.json").read_text(encoding="utf-8"))
    producer = Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all", "enable.idempotence": True})
    log("producer.log", "отправляю", len(batch), "вакансий в", TOPIC_VACANCIES)

    for vacancy in batch:
        message = {"vacancy_id": vacancy["vacancy_id"], "name": vacancy["name"], "description": vacancy["description"],
                   "sent_at": now()}
        jsonschema.validate(message, vacancy_schema)
        producer.produce(TOPIC_VACANCIES, key=str(message["vacancy_id"]), value=json.dumps(message, ensure_ascii=False).encode("utf-8"),
                         on_delivery=delivered)
        producer.flush()
        time.sleep(PAUSE)

    log("producer.log", "готово, отправлено", len(batch))
