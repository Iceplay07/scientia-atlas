"""Build a deduplicated supplement of Russian ML works outside the shared corpus."""

import argparse
from collections import Counter, defaultdict
import json
import os
from pathlib import Path
import tempfile
from urllib.parse import urlsplit

from data import DATA_DIR
from data.downloaders.download_ml_ru_openalex import HISTORICAL_YEARS
from data.ml_filter.filter_ml import RULES_PATH, classify, compile_phrases, normalize
from data.preparation.prepare import canonical_doi, openalex_record, text_key, write_corpus, write_json
from data.preparation.prepare_cs_recent import YEARS, has_expected_abstract_script, parquet_records


SOURCES = ("mfti", "ispras", "math_net", "cyberleninka", "mfti_affiliation", "openalex")
COLUMNS = ["paper_id", "title", "abstract", "publication_year", "doi"]


class PaperIndex:
    def __init__(self):
        self.ids = set()
        self.dois = set()
        self.texts = set()
        self.titles = defaultdict(set)

    @staticmethod
    def key(row):
        title = normalize(row["title"])
        if len(title) < 45 or len(title.split()) < 6:
            title = ""
        return (
            row["paper_id"], canonical_doi(row["doi"]),
            text_key(row["title"], row["abstract"]), title, row["publication_year"],
        )

    def locate(self, key):
        paper_id, doi, fingerprint, title, year = key
        if paper_id in self.ids:
            return "id"
        if doi and doi in self.dois:
            return "doi"
        if fingerprint in self.texts:
            return "text"
        if title:
            for existing_doi in self.titles.get((title, year), ()):
                if not doi or not existing_doi or existing_doi == doi:
                    return "title_year"
            if year is not None and len(title) >= 60 and len(title.split()) >= 7:
                for existing_doi in self.titles.get((title, None), ()):
                    if not doi or not existing_doi or existing_doi == doi:
                        return "title_without_year"
        return None

    def add(self, key):
        paper_id, doi, fingerprint, title, year = key
        self.ids.add(paper_id)
        if doi:
            self.dois.add(doi)
        self.texts.add(fingerprint)
        if title:
            self.titles[title, year].add(doi)

    @classmethod
    def from_corpus(cls, path):
        index = cls()
        for row in parquet_records(path, COLUMNS):
            index.add(index.key(row))
        return index


def records_from_downloads(raw):
    for source in SOURCES:
        for path in sorted((raw / source).glob("*.jsonl"), reverse=True):
            with path.open(encoding="utf-8") as file:
                for line in file:
                    payload = json.loads(line)
                    if "abstract_inverted_index" not in payload:
                        yield payload
                        continue
                    row = openalex_record(payload)
                    row["source"] = source
                    if source == "cyberleninka":
                        for location in payload.get("locations") or []:
                            url = location.get("landing_page_url") or ""
                            host = urlsplit(url).hostname or ""
                            if host == "cyberleninka.ru" or host.endswith(".cyberleninka.ru"):
                                row["source_url"] = url
                                break
                    yield row


def new_works(raw, corpus, ml_corpus, patterns, counts, duplicates, years):
    seen_downloads = set()
    seen_qualifying = PaperIndex()
    for row in records_from_downloads(raw):
        source, year = row["source"], row["publication_year"]
        if year not in years:
            continue
        group = counts[source, year]
        group["downloaded"] += 1
        identity = (source, row["paper_id"])
        if identity in seen_downloads:
            group["duplicate_download"] += 1
            continue
        seen_downloads.add(identity)
        if not row["title"] or not row["abstract"]:
            group["empty"] += 1
            continue
        if row["language"] != "ru" or not has_expected_abstract_script(row["abstract"], "ru"):
            group["abstract_language"] += 1
            continue
        decision = classify(row["title"], row["abstract"], **patterns)
        if decision in {"excluded", "review"}:
            group[decision] += 1
            continue

        key = seen_qualifying.key(row)
        reason = seen_qualifying.locate(key)
        seen_qualifying.add(key)
        if reason:
            group["duplicate_across_downloads"] += 1
            duplicates["download", reason] += 1
            continue
        reason = corpus.locate(key)
        if reason:
            status = "already_in_ml" if ml_corpus.locate(key) else "already_in_corpus"
            group[status] += 1
            duplicates["corpus", reason] += 1
            continue
        group["added"] += 1
        yield row


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=os.environ.get("SCIENTIA_ATLAS_DATA", DATA_DIR))
    parser.add_argument("--historical", action="store_true", help="Собрать пополнение за 2020–2023")
    args = parser.parse_args()
    years = HISTORICAL_YEARS if args.historical else YEARS
    period = "historical" if args.historical else "recent"
    stem = f"{min(years)}_{max(years)}"
    processed = args.data_dir / "processed"
    raw = args.data_dir / "raw" / f"ru_ml_{period}"
    rules = json.loads(RULES_PATH.read_text(encoding="utf-8"))
    patterns = {name: compile_phrases(phrases) for name, phrases in rules.items()}
    corpus = PaperIndex.from_corpus(processed / "papers.parquet")
    ml_corpus = PaperIndex.from_corpus(processed / "papers_ml.parquet")
    counts = defaultdict(Counter)
    duplicates = Counter()
    parquet_name = f"papers_ml_ru_{stem}_added.parquet"
    report_name = f"ml_ru_{stem}_report.json"
    with tempfile.TemporaryDirectory(dir=processed) as temporary:
        stage = Path(temporary)
        rows = new_works(raw, corpus, ml_corpus, patterns, counts, duplicates, years)
        stats, _ = write_corpus(rows, stage / parquet_name)
        if stats["counts"]["output"] != sum(group["added"] for group in counts.values()):
            raise RuntimeError("Число записанных строк не совпало со счётчиками отбора.")
        report = {
            "base_rows": len(corpus.ids),
            "base_ml_rows": len(ml_corpus.ids),
            "added_rows": stats["counts"]["output"],
            "bytes": stats["bytes"],
            "by_source_year": [
                {"source": source, "year": year, **counts[source, year]}
                for source in SOURCES for year in years
            ],
            "duplicate_keys": [
                {"against": against, "key": key, "rows": total}
                for (against, key), total in sorted(duplicates.items())
            ],
        }
        write_json(stage / report_name, report)
        for name in (parquet_name, report_name):
            (stage / name).replace(processed / name)
    print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
