"""Collect Russian article metadata from public journal archives."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import re
import tempfile
import time
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlencode, urljoin, urlsplit
from urllib.request import Request, urlopen

from bs4 import BeautifulSoup

from data import DATA_DIR
from data.downloaders.download_openaire import russian, text


YEARS = (2026, 2025, 2024)
MIPT = "https://sciup.org"
ISPRAS = "https://www.ispras.ru"
MATHNET = "https://m.mathnet.ru"


def fetch(url, delay):
    request = Request(url, headers={"User-Agent": "ScientiaAtlas academic metadata research/1.0"})
    for attempt in range(3):
        time.sleep(delay)
        try:
            with urlopen(request, timeout=25) as response:
                return BeautifulSoup(response.read(), "html.parser")
        except HTTPError as error:
            if error.code not in {429, 500, 502, 503, 504} or attempt == 2:
                raise
            retry_after = error.headers.get("Retry-After", "")
            if retry_after.isdigit() and int(retry_after) > 30:
                raise
            time.sleep(int(retry_after) if retry_after.isdigit() else 2 ** (attempt + 1))
        except (URLError, TimeoutError):
            if attempt == 2:
                raise


def matches(soup, root, pattern):
    return dict.fromkeys(urljoin(root, a["href"]) for a in soup.select("a[href]")
                         if re.fullmatch(pattern, a["href"]))


def visible(node):
    return node.get_text(" ", strip=True) if node else ""


def meta(soup, name):
    node = soup.find("meta", attrs={"name": name})
    return node.get("content", "") if node else ""


def mipt_links(year):
    index = fetch(f"{MIPT}/trudy-mipt/issues/{year}", 0.3)
    for issue in matches(index, MIPT, rf"/trudy-mipt/{year}-\d+-\d+-\d+"):
        page = fetch(issue, 0.3)
        for article in matches(page, MIPT, r"/[^/#?]+-\d{7,}"):
            yield article, ""


def mipt_article(url, title):
    page = fetch(url, 0.3)
    doi = meta(page, "citation_doi")
    if not doi:
        link = page.find("a", href=re.compile(r"^https?://(?:dx\.)?doi\.org/"))
        doi = link["href"] if link else ""
    return meta(page, "citation_title"), meta(page, "citation_abstract"), doi


def isp_links(year):
    index = fetch(f"{ISPRAS}/proceedings/for_authors.php", 0.9)
    for issue in matches(index, ISPRAS, rf"/proceedings/isp_\d+_{year}_[\w-]+/"):
        page = fetch(issue, 0.9)
        path = urlsplit(issue).path
        prefix = path.rstrip("/").rsplit("/", 1)[-1]
        for article in matches(page, ISPRAS, re.escape(path + prefix) + r"_\d+/"):
            yield article, ""


def isp_article(url, title):
    page = fetch(url, 0.9)
    doi = visible(page.select_one("p.doi")).removeprefix("DOI:").strip()
    return visible(page.select_one("h2.publ")), visible(page.select_one("p.prev_text")), doi


def mathnet_links(year, *, journals=("vyuru", "mm"), sample_mm=True):
    for journal in journals:
        query = urlencode({"jrnid": journal, "wshow": "contents", "option_lang": "rus", "year": year})
        index = fetch(f"{MATHNET}/php/archive.phtml?{query}", 2)
        issues = {}
        for a in index.select("a[href]"):
            href = a["href"]
            query = parse_qs(urlsplit(href).query)
            if query.get("jrnid") == [journal] and query.get("wshow") == ["issue"] and query.get("year") == [str(year)]:
                num = query.get("issue", [""])[0]
                if num.isdecimal():
                    issues[int(num)] = urljoin(MATHNET, href)
        if sample_mm and journal == "mm" and issues:
            issues = {number: issues[number] for number in {min(issues), max(issues)}}
        for issue in dict(sorted(issues.items(), reverse=True)).values():
            page = fetch(issue, 2)
            for a in page.select("a[href]"):
                match = re.fullmatch(rf"/rus/{journal}(\d+)", a["href"])
                if match and visible(a):
                    query = urlencode({"jrnid": journal, "paperid": match[1], "wshow": "paper", "option_lang": "rus"})
                    yield f"{MATHNET}/php/archive.phtml?{query}", visible(a)


def mathnet_article(url, title):
    page = fetch(url, 2)
    label = page.find("b", string=re.compile(r"^Аннотация:\s*$"))
    abstract = visible(label.parent).removeprefix("Аннотация:").split("Ключевые слова:")[0] if label else ""
    doi = page.find("b", string=re.compile(r"^DOI:\s*$"))
    return title, abstract, visible(doi.parent).removeprefix("DOI:").strip() if doi else ""


def collect(source, raw, links, parse, *, years=YEARS):
    dest = raw / source
    dest.mkdir(parents=True, exist_ok=True)
    report = {}
    for year in years:
        counts = Counter()
        errors = []
        destination = dest / f"{year}.jsonl"
        previous = destination.read_text() if destination.exists() else ""
        seen = {json.loads(line)["source_url"] for line in previous.splitlines()}
        if seen:
            counts.update({"accepted": len(seen), "reused": len(seen)})
        with tempfile.TemporaryDirectory(dir=dest) as stage:
            tmp = Path(stage) / f"{year}.jsonl"
            with tmp.open("w", encoding="utf-8") as out:
                out.write(previous)
                try:
                    for url, link_title in links(year):
                        counts["discovered"] += 1
                        if url in seen:
                            continue
                        seen.add(url)
                        try:
                            title, abstract, doi = parse(url, link_title)
                        except (URLError, OSError) as exc:
                            counts["failed"] += 1
                            errors.append(f"{url}: {exc}")
                            continue
                        title, abstract = text(title), text(abstract)
                        if not title or not abstract or not russian(title) or not russian(abstract):
                            counts["missing_russian_title_or_abstract"] += 1
                            continue
                        counts["accepted"] += 1
                        row = {"paper_id": url, "title": title, "abstract": abstract, "publication_year": year,
                               "language": "ru", "source": source, "doi": doi or None, "source_url": url}
                        out.write(json.dumps(row, ensure_ascii=False) + "\n")
                except (URLError, OSError) as exc:
                    errors.append(str(exc))
            if seen or not errors:
                tmp.replace(destination)
        report[year] = {"counts": counts, "errors": errors}
        (dest / "download.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
        print(f"{source} {year}: {dict(counts)}, ошибок {len(errors)}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=os.environ.get("SCIENTIA_ATLAS_DATA", DATA_DIR))
    parser.add_argument("--source", choices=("mfti", "ispras", "math_net"))
    args = parser.parse_args()
    raw = args.data_dir / "raw" / "recent"
    jobs = (("mfti", mipt_links, mipt_article), ("ispras", isp_links, isp_article),
            ("math_net", mathnet_links, mathnet_article))
    if args.source:
        jobs = tuple(job for job in jobs if job[0] == args.source)
    with ThreadPoolExecutor(max_workers=len(jobs)) as executor:
        futures = [executor.submit(collect, source, raw, links, parse) for source, links, parse in jobs]
        for future in futures:
            future.result()


if __name__ == "__main__":
    main()
