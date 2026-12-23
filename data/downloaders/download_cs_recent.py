"""Download 2024–2026 Computer Science metadata through the public OpenAlex API."""

import argparse
from calendar import monthrange
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import tempfile

from data import DATA_DIR
from data.downloaders.download_openalex import fetch


YEARS = (2026, 2025, 2024)
SELECT = "id,doi,title,publication_year,language,abstract_inverted_index"
PAGE_SIZE = 100


def collect_period(key, path, language, begin, end, cap=None):
    field = "topics.field.id" if language == "ru" else "primary_topic.field.id"
    filters = (f"language:{language},{field}:17,has_abstract:true,type:article,"
               f"from_publication_date:{begin},to_publication_date:{end}")
    return collect_query(key, path, filters, cap=cap)


def collect_query(key, path, filters, *, cap=None, page_size=PAGE_SIZE, select=SELECT, **params):
    if path.exists():
        with path.open(encoding="utf-8") as file:
            return sum(1 for _ in file)
    path.parent.mkdir(parents=True, exist_ok=True)
    count = None
    seen = set()
    with tempfile.TemporaryDirectory(dir=path.parent) as stage:
        temp = Path(stage) / path.name
        with temp.open("w", encoding="utf-8") as file:
            page = 1
            while count is None or len(seen) < count:
                data = fetch(key, filter=filters, page=page, per_page=page_size, select=select,
                             sort="publication_date:desc" if cap is not None else "publication_date:asc", **params)
                if count is None:
                    total = data["meta"]["count"]
                    count = min(total, cap) if cap is not None else total
                    if count > 10_000:
                        raise ValueError(f"{path.name}: для {count} статей нужен меньший интервал или курсор")
                before = len(seen)
                for row in data["results"]:
                    if len(seen) == count:
                        break
                    if row["id"] not in seen:
                        seen.add(row["id"])
                        file.write(json.dumps(row, ensure_ascii=False) + "\n")
                if len(seen) < count and len(seen) == before:
                    raise ValueError(f"{path.name}: ожидалось {count} записей, получено {len(seen)}")
                page += 1
        temp.replace(path)
    return len(seen)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=os.environ.get("SCIENTIA_ATLAS_DATA", DATA_DIR))
    args = parser.parse_args()
    root = args.data_dir / "raw" / "cs_recent" / "openalex"
    key = os.environ.get("OPENALEX_API_KEY", "")
    jobs = []
    for year in YEARS:
        for month in (10, 7, 4, 1):
            last_month = month + 2
            name = f"{year}-q{(month - 1) // 3 + 1}.jsonl"
            jobs.append((root / "ru" / name, "ru", f"{year}-{month:02d}-01",
                         f"{year}-{last_month:02d}-{monthrange(year, last_month)[1]}", None))
    jobs.insert(1, (root / "en" / "2026.jsonl", "en", "2026-01-01", "2026-12-31", 5000))
    failed = False
    with ThreadPoolExecutor(max_workers=3) as executor:
        futures = {executor.submit(collect_period, key, *job): job[0] for job in jobs}
        for future, path in futures.items():
            try:
                print(path.parent.name, path.name, future.result(), flush=True)
            except (OSError, RuntimeError, ValueError) as error:
                print(path.parent.name, path.name, f"ошибка: {error}", flush=True)
                failed = True
    if failed:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
