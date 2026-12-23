"""Fetch recent Russian articles from the public OpenAIRE Graph API."""

import argparse
import json
import os
from pathlib import Path
import re
import tempfile
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from bs4 import BeautifulSoup

from data import DATA_DIR


API = "https://api.openaire.eu/graph/v3/research-products"
CYBERLENINKA = "opendoar____::c0f971d8cd24364f2029fcb9ac7b71f5"
YEARS = (2026, 2025, 2024)
CYRILLIC = re.compile(r"[А-Яа-яЁё]")
LATIN = re.compile(r"[A-Za-z]")


def text(value):
    return " ".join((value or "").split())


def russian(value):
    return len(CYRILLIC.findall(value)) > len(LATIN.findall(value))


def fetch(**params):
    url = f"{API}?{urlencode(params)}"
    request = Request(url, headers={"User-Agent": "ScientiaAtlas academic metadata research/1.0"})
    for attempt in range(3):
        try:
            with urlopen(request, timeout=40) as response:
                return json.load(response)
        except HTTPError as error:
            if error.code not in {500, 502, 503, 504} or attempt == 2:
                message = error.read(700).decode(errors="replace")
                raise RuntimeError(f"OpenAIRE: HTTP {error.code} {message}") from None
        except (URLError, TimeoutError):
            if attempt == 2:
                raise
        time.sleep(2**attempt)


def parse_year(value):
    start = str(value or "")[:4]
    return int(start) if start.isdecimal() else None


def normalize(work, source, requested_year):
    instances = work.get("instances") or []
    articles = [i for i in instances if (i.get("type") or "").casefold() in {"article", "journal article"}]
    if not articles:
        return None, "non_article"
    if source == "cyberleninka":
        articles = [
            i for i in articles if any((i.get(field) or {}).get("key") == CYBERLENINKA
                                       for field in ("hostedBy", "collectedFrom"))
        ]
        if not articles:
            return None, "no_source_instance"
        dated_articles = [i for i in articles if parse_year(i.get("publicationDate")) in YEARS]
        if not dated_articles:
            return None, "original_date_outside_period"
        articles = dated_articles
    year = parse_year(articles[0].get("publicationDate")) if source == "cyberleninka" else requested_year
    titles = [work.get("mainTitle"), work.get("subTitle")]
    titles.extend(value if isinstance(value, str) else value.get("title") or value.get("value")
                  for value in (work.get("otherTitles") or []) if value)
    title = next((text(t) for t in titles if t and russian(t)), "")
    descriptions = [
        text(BeautifulSoup(value, "html.parser").get_text(" ", strip=True))
        for value in (work.get("descriptions") or []) if isinstance(value, str)
    ]
    abstract = next((value for value in descriptions if russian(value)), "")
    if not title or not abstract:
        return None, "missing_russian_title_or_abstract"

    pids = list(work.get("pids") or [])
    for item in articles:
        pids.extend(item.get("pids") or [])
        pids.extend(item.get("alternateIdentifiers") or [])
    doi = next((pid.get("value") for pid in pids if str(pid.get("scheme") or "").casefold() == "doi"), None)
    url = next((url for item in articles for url in (item.get("urls") or []) if url.startswith("https://")), None)
    return {
        "paper_id": f'openaire:{work["id"]}', "title": title, "abstract": abstract,
        "publication_year": year, "language": "ru", "source": source, "doi": doi,
        "source_url": url or f'https://explore.openaire.eu/search/result?id={work["id"]}',
    }, None


def collect(source, raw, year, page_limit, params):
    cursor = "*"
    accepted = []
    counts = {}
    found = None
    pages = 0
    error = None
    for _ in range(page_limit):
        try:
            result = fetch(**params, cursor=cursor, pageSize=100)
        except (RuntimeError, OSError) as exc:
            error = str(exc)
            break
        pages += 1
        header = result["header"]
        found = header["numFound"]
        for work in result["results"]:
            row, reason = normalize(work, source, year)
            if reason:
                counts[reason] = counts.get(reason, 0) + 1
            else:
                accepted.append(row)
        following = header.get("nextCursor")
        if not following or following == cursor:
            break
        cursor = following
        time.sleep(0.35)

    name = str(year) if year else "2024-2026"
    filename = raw / source / f"{name}.jsonl"
    filename.parent.mkdir(parents=True, exist_ok=True)
    if pages:
        with tempfile.TemporaryDirectory(dir=filename.parent) as stage:
            tmp = Path(stage) / filename.name
            with tmp.open("w", encoding="utf-8") as out:
                for row in accepted:
                    out.write(json.dumps(row, ensure_ascii=False) + "\n")
            tmp.replace(filename)
    report = {"found_in_catalog": found, "pages": pages, "accepted": len(accepted),
              "excluded": counts, "error": error, "query": params}
    print(f"{source} {name}: {report}", flush=True)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=os.environ.get("SCIENTIA_ATLAS_DATA", DATA_DIR))
    args = parser.parse_args()
    raw = args.data_dir / "raw" / "recent"
    results = {
        "cyberleninka": collect("cyberleninka", raw, None, 1, {
            "source": CYBERLENINKA, "fromPublicationYear": 2024, "toPublicationYear": 2026,
        }),
        "openaire": {},
    }
    for year, pages in zip(YEARS, (30, 8, 6)):
        results["openaire"][year] = collect("openaire", raw, year, pages, {
            "type": "publication", "language": "Russian", "publicationYear": year,
            "sortBy": "publicationDate DESC",
        })
    (raw / "openaire_download.json").write_text(json.dumps(results, ensure_ascii=False, indent=2) + "\n")


if __name__ == "__main__":
    main()
