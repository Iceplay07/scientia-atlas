# Архитектура Scientia Atlas

## Как проходят данные

```mermaid
flowchart LR
    sources["OpenAlex, arXiv, ruSciBench и журналы"] --> raw["data/raw/"]
    raw --> prepare["Очистка и дедупликация"]
    prepare --> papers["papers.parquet"]
    prepare --> cs["cs_2024_2026.parquet"]
    cs --> expand["Расширение общего корпуса"]
    raw --> expand
    expand --> papers
    papers --> splits["Языковые файлы и рабочая выборка"]
    papers --> ml["Отбор по ML"]
    ml --> selected["papers_ml.parquet"]
    ml --> review["papers_ml_review.parquet"]
```

Общий корпус объединяет работы разных лет и направлений. Тематический набор Computer Science за 2024–2026 служит одним из источников пополнения общего корпуса. Фильтр ML читает весь общий корпус.

## Где искать реализацию

| Задача | Файл или папка | Результат |
|---|---|---|
| Проверить происхождение и версию выгрузки | [data/sources.json](data/sources.json) | Версии, контрольные суммы и адреса API |
| Скачать закреплённые выгрузки | [data/downloaders/download.py](data/downloaders/download.py) | Файлы в `data/raw/` |
| Получить OpenAlex по языку и году | [download_openalex.py](data/downloaders/download_openalex.py) | Выгрузки в `data/raw/openalex/` |
| Получить новые записи Computer Science | [download_cs_recent.py](data/downloaders/download_cs_recent.py), [download_informatics_oai.py](data/downloaders/download_informatics_oai.py) | OpenAlex и журнал «Информатика и автоматизация» в `data/raw/cs_recent/` |
| Получить свежие русскоязычные работы | [download_journals.py](data/downloaders/download_journals.py), [download_openaire.py](data/downloaders/download_openaire.py), [download_openalex_snapshot.py](data/downloaders/download_openalex_snapshot.py) | Журналы, OpenAIRE и срез OpenAlex в `data/raw/recent/` |
| Найти схему, очистку и правила дублей | [data/preparation/prepare.py](data/preparation/prepare.py) | Общий корпус, выборка 50/50 и начальные разбиения |
| Собрать Computer Science за 2024–2026 | [data/preparation/prepare_cs_recent.py](data/preparation/prepare_cs_recent.py) | Тематический Parquet и статистика |
| Дополнить общий корпус и пересобрать языковые файлы | [expand_corpus.py](data/preparation/expand_corpus.py), [split_languages.py](data/preparation/split_languages.py) | `data/processed/papers.parquet`, `summary.json` и `data/splits/language/` |
| Изменить правила отбора статей по ML | [filter_ml.py](data/ml_filter/filter_ml.py), [ml_terms.json](data/ml_filter/ml_terms.json) | Отобранные статьи, спорные случаи и отчёт после запуска |
| Найти новые русскоязычные работы по ML за 2024–2026 или 2020–2023 | [Загрузчики каталогов](data/downloaders/download_ml_ru_openalex.py) и [журналов](data/downloaders/download_ml_ru_journals.py), затем [prepare_ml_ru_recent.py](data/preparation/prepare_ml_ru_recent.py) | Отдельный Parquet новых публикаций и отчёт о совпадениях с общим корпусом |
| Добавить подготовленные пополнения в ML-корпус | [merge_ml_supplements.py](data/preparation/merge_ml_supplements.py) | Расширенный `papers_ml.parquet` и итоговые числа в `ml_corpus_summary.json` |

[Команды сборки и описание таблиц](data/README.md)

## Где будет код экспериментов

| Папка | План |
|---|---|
| [baseline/](baseline/README.md) | BM25 и CatBoostRanker для поиска, TF-IDF для сравнения методов, CatBoostRegressor с Poisson loss для прогноза числа работ |
| [optimized/](optimized/README.md) | Снижение размерности через Truncated SVD, квантование и подбор числа кандидатов для ранжирования |
| [benchmark/](benchmark/README.md) | Воспроизводимые замеры качества, времени, пиковой памяти и размера артефактов |

Базовая и оптимизированная версии используют одни и те же данные и разбиения. Для поиска единицей разбиения служит запрос. Для прогноза используются хронологические окна исходного ряда OpenAlex. Результаты замеров на Mac и Colab записываются отдельно.
