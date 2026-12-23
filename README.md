# Scientia Atlas

Поиск по русскоязычным научным публикациям, сравнение методов и прогноз числа новых работ на пересечении тем. Проект рассчитан на локальную разработку на MacBook Air M4 с 16 ГБ и обучение или более крупные эксперименты в Google Colab.

## Структура

| Путь | Назначение |
|---|---|
| [baseline/](baseline/README.md) | Базовый поиск, ранжирование и прогноз для контрольного сравнения |
| [optimized/](optimized/README.md) | Эксперименты с SVD, квантованием и числом кандидатов |
| [benchmark/](benchmark/README.md) | Правила замеров, конфигурации и результаты |
| [data/](data/README.md) | Одна общая копия данных, загрузка, подготовка и разбиения |
| [ARCHITECTURE.md](ARCHITECTURE.md) | Поток данных и карта файлов |
| [AGENTS.md](AGENTS.md), [GLOSSARY.md](GLOSSARY.md) | Быстрая навигация и термины для следующих сессий |

Требования описаны в [брифе Scientia Atlas](https://chatgpt.com/space/page_fbf2e438f514819183063a08ec02f4c1).

## Подготовка данных

Из корня `scientia_atlas/`:

```bash
python3.12 -m venv .venv
.venv/bin/python -m pip install -r data/requirements.txt
.venv/bin/python -m data.downloaders.download
.venv/bin/python -m data.downloaders.download_openalex --language ru
.venv/bin/python -m data.downloaders.download_openalex --language en --first-year 2016 --last-year 2025 --max-per-year 5000
.venv/bin/python -m data.preparation.prepare
```

Для Colab открой копию этой папки в runtime и выполни:

```bash
python -m pip install -r data/requirements.txt
python -m data.downloaders.download
python -m data.downloaders.download_openalex --language ru
python -m data.downloaders.download_openalex --language en --first-year 2016 --last-year 2025 --max-per-year 5000
python -m data.preparation.prepare
```

Скрипты читают переменную `SCIENTIA_ATLAS_DATA` или аргумент `--data-dir`, если данные хранятся отдельно, например на смонтированном Google Drive. Для замеров в Colab держи рабочую копию на локальном диске runtime и сохраняй отчёты после запуска.

Эта версия репозитория готовит данные и архитектуру экспериментов. Поисковый индекс, модель и бенчмарки будут реализованы после проверки корпуса и разметки.

Двуязычный корпус Computer Science за 2024–2026 собирается отдельно. Источники и команды перечислены в [описании данных](data/README.md#computer-science-за-20242026).

Чтобы довести общий корпус всех лет до 500 тысяч записей, выполни [расширение корпуса](data/README.md#расширение-общего-корпуса-до-500-тысяч) после обеих сборок.

Правила и команда для [отбора публикаций по ML](data/README.md#отбор-публикаций-по-ml) описаны в документации данных.

[Русскоязычные пополнения по ML](data/README.md#русскоязычное-пополнение-по-ml-за-20242026) собираются отдельно и сверяются с общим корпусом.
[Сборка итогового ML-корпуса](data/README.md#пополнение-за-20202023-и-сборка-итогового-ml-корпуса) добавляет готовые пополнения за 2020–2026.
