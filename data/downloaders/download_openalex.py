"""Download public Computer Science metadata by language and publication year."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import tempfile
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import urlopen

from data import DATA_DIR


API_URL = "https://api.openalex.org/works"
FILTER = "primary_topic.field.id:17,has_abstract:true,type:article"
FIELDS = "id,doi,title,publication_year,language,abstract_inverted_index"
PAGE_SIZE = 100


def fetch(api_key, **params):
    if api_key:
        params["api_key"] = api_key
    for attempt in range(3):
        try:
            with urlopen(f"{API_URL}?{urlencode(params)}", timeout=40) as response:
                return json.load(response)
        except HTTPError as error:
            if error.code not in {429, 500, 502, 503, 504} or attempt == 2:
                raise RuntimeError(f"OpenAlex: HTTP {error.code}") from None
            retry_after = error.headers.get("Retry-After", "")
            time.sleep(min(30, int(retry_after)) if retry_after.isdigit() else 2**attempt)
        except URLError:
            if attempt == 2:
                raise RuntimeError("Не удалось подключиться к OpenAlex") from None
            time.sleep(2**attempt)


def download_year(api_key, raw_dir, language_filter, year, expected, newest_first):
    dest = raw_dir / f"{year}.jsonl"
    if dest.exists():
        with dest.open(encoding="utf-8") as stream:
            n_rows = sum(1 for _ in stream)
        if n_rows == expected:
            return f"{year}: уже есть {n_rows} записей"

    if expected > 10_000 and not api_key:
        raise ValueError(f"{year}: {expected} записей. Для выгрузки курсором нужен OPENALEX_API_KEY.")
    seen = set()
    with tempfile.TemporaryDirectory(dir=raw_dir) as temporary:
        tmp = Path(temporary) / dest.name
        with tmp.open("w", encoding="utf-8") as stream:
            cursor = "*" if expected > 10_000 else None
            for page in range(1, (expected - 1) // PAGE_SIZE + 2):
                position = {"cursor": cursor} if cursor else {"page": page}
                result = fetch(
                    api_key, filter=f"{language_filter},publication_year:{year}",
                    per_page=min(PAGE_SIZE, expected) if expected <= PAGE_SIZE else PAGE_SIZE,
                    select=FIELDS, sort="publication_date:desc" if newest_first else "publication_date:asc",
                    **position,
                )
                for row in result["results"]:
                    if len(seen) == expected:
                        break
                    if row["id"] not in seen:
                        seen.add(row["id"])
                        stream.write(json.dumps(row, ensure_ascii=False) + "\n")
                if cursor:
                    cursor = result["meta"].get("next_cursor")
                    if not cursor:
                        break
        if len(seen) != expected:
            raise RuntimeError(f"{year}: ожидалось {expected}, получено {len(seen)} уникальных записей")
        tmp.replace(dest)
    return f"{year}: скачано {len(seen)} записей"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=os.environ.get("SCIENTIA_ATLAS_DATA", DATA_DIR))
    parser.add_argument("--language", default="ru", help="Код языка OpenAlex, например ru или en")
    parser.add_argument("--first-year", type=int, default=2000)
    parser.add_argument("--last-year", type=int, default=2025)
    parser.add_argument("--max-per-year", type=int, help="Ограничить число новых работ с конца каждого года")
    args = parser.parse_args()
    if args.first_year > args.last_year:
        parser.error("--first-year должен быть не позже --last-year")
    if len(args.language) not in (2, 3) or not args.language.isascii() or not args.language.isalpha():
        parser.error("--language должен содержать две или три латинские буквы")
    if args.max_per_year is not None and args.max_per_year < 1:
        parser.error("--max-per-year должен быть положительным")

    api_key = os.environ.get("OPENALEX_API_KEY", "")
    language = args.language.lower()
    language_filter = f"{FILTER},language:{language}"
    raw_dir = args.data_dir / "raw" / "openalex"
    if language != "ru":
        raw_dir = raw_dir / language
    raw_dir.mkdir(parents=True, exist_ok=True)
    counts = fetch(
        api_key, group_by="publication_year", per_page=100,
        filter=(f"{language_filter},from_publication_date:{args.first_year}-01-01,"
                f"to_publication_date:{args.last_year}-12-31"),
    )["group_by"]
    years = sorted((int(row["key"]), row["count"]) for row in counts)
    jobs = [
        (year, min(count, args.max_per_year) if args.max_per_year is not None else count)
        for year, count in years
    ]
    if not api_key and any(count > 10_000 for _, count in jobs):
        parser.error("В выборке есть годы с более чем 10 000 работ. Для них нужен OPENALEX_API_KEY.")
    print(f"OpenAlex ({language}): {sum(count for _, count in jobs):,} записей в {len(jobs)} годах", flush=True)

    with ThreadPoolExecutor(max_workers=3) as executor:
        download = lambda item: download_year(api_key, raw_dir, language_filter, *item, args.max_per_year is not None)
        for result in executor.map(download, jobs):
            print(result, flush=True)


if __name__ == "__main__":
    main()
