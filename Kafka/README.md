# ДЗ 7 по инженерии данных. Марковский Артём, 466636, J3310. Вариант: Программист, разработчик на Go

- `kafka.ipynb` ноутбук со всеми этапами по порядку, он сам запускает Kafka, бэкенд модели и три сервиса и собирает метрики
- `compose.yaml` Kafka 3.9 в одном контейнере в режиме KRaft
- `schemas/vacancy.schema.json`, `schemas/answer.schema.json` схемы сообщений топиков `vacancies` и `answers` (JSON Schema)
- `producer.py` отправитель, кладёт вакансии из `batch.json` в топик `vacancies` по одной
- `decision_service.py` сервис модели, читает `vacancies` в группе `decision-service`, спрашивает модель и пишет ответ в `answers`
- `backend.py` бэкенд модели FRIDA-Decisions (ONNX на процессоре), отвечает на `POST /v1/systemone`
- `decision.py` вопросы к модели, нарезка описания на куски и объединение ответов
- `sink.py` приёмник, читает `answers` в группе `iceberg-sink` и дописывает в таблицу Iceberg `stream.vacancy_answers` в каталоге ДЗ 6
- `settings.py` общие для сервисов адреса, топики, группы и каталог
- `batch.json` 150 вакансий из silver ДЗ 6, отобранных по правилам задания
- `answers.csv` ответы модели, выгруженные из Iceberg, колонки как у сообщения в `answers`
- `logs/` журналы отправителя, сервиса модели, бэкенда и приёмника
- `kafka.html` ноутбук в html, его собирает последняя ячейка ноутбука
- `kafka.pdf` отчёт (`kafka.ipynb` -> html -> pdf)

Нужны Docker и каталог Iceberg из ДЗ 6 (`../Iceberg/catalog.db`), модель скачивается с Hugging Face при первом запуске

```bash
uv sync
```

потом открыть `kafka.ipynb` в VS Code или Jupyter с ядром из `.venv`
