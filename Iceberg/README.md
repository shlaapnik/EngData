# ДЗ 6 по инженерии данных. Марковский Артём, 466636, J3310. Вариант: Программист, разработчик на Go

- `iceberg.ipynb` ноутбук со всеми этапами по порядку и результатами
- `catalog.db` каталог таблиц Iceberg (SQLite)
- `warehouse/silver/go_vacancies` silver: вакансии Go с типами, списком навыков и зарплатой на руки, партиции по месяцу публикации
- `warehouse/gold/skill_stacks` gold: стеки из 1-3 навыков, число вакансий и медиана зарплаты на руки, метки снапшотов `hw3` (порог 30) и `threshold10` (порог 10)
- `warehouse/gold/go_classifier_test` прогнозы модели Spark ML на проверочных месяцах
- `iceberg.html` ноутбук в html, его собирает последняя ячейка ноутбука
- `iceberg.pdf` отчёт (`iceberg.ipynb` -> html -> pdf)

Bronze (`warehouse/bronze`, 352871 ИТ-вакансия, 300 МиБ) ноутбук собирает его из `../big/vacancies_2024.csv`.

Нужны Java 17 и `../big/vacancies_2024.csv`, для сверки с ДЗ 3 контейнер `rustfs` из ДЗ 3

```bash
uv sync
```

потом открыть `iceberg.ipynb` в VS Code или Jupyter с ядром из `.venv`
