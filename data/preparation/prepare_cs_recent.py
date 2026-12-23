"""Build the separate 2024–2026 Computer Science corpus and measure new papers."""

import argparse
from collections import Counter, defaultdict
from itertools import chain
import json
import os
from pathlib import Path

import pyarrow.parquet as pq

from data import DATA_DIR
from data.preparation.prepare import (
    BATCH_SIZE, CYRILLIC, LATIN, arxiv_records, canonical_doi, openalex_records,
    text_key, write_corpus, write_json,
)


YEARS = (2024, 2025, 2026)
IDENTITY_COLUMNS = ["paper_id", "doi", "title", "abstract"]
ABSTRACT_ALPHABET = {"ru": CYRILLIC, "en": LATIN}


def has_expected_abstract_script(abstract, language):
    letters = sum(char.isalpha() for char in abstract)
    return 2 * len(ABSTRACT_ALPHABET[language].findall(abstract)) > letters


def filter_abstract_scripts(records, rejected):
    for row in records:
        abstract = row["abstract"]
        if abstract and not has_expected_abstract_script(abstract, row["language"]):
            rejected[row["source"], row["publication_year"], row["language"]] += 1
            continue
        yield row


def extra_records(paths):
    for path in paths:
        with path.open(encoding="utf-8") as file:
            for line in file:
                row = json.loads(line)
                if row["publication_year"] in YEARS and row["language"] in {"ru", "en"}:
                    yield row


def parquet_records(path, columns):
    source = pq.ParquetFile(path)
    for batch in source.iter_batches(batch_size=BATCH_SIZE, columns=columns):
        yield from batch.to_pylist()


def identity(row):
    return row["paper_id"], canonical_doi(row["doi"]), text_key(row["title"], row["abstract"])


def build_report(corpus, baseline):
    ids, dois, texts = set(), set(), set()
    for row in parquet_records(baseline, IDENTITY_COLUMNS):
        paper_id, doi, fingerprint = identity(row)
        ids.add(paper_id)
        if doi:
            dois.add(doi)
        texts.add(fingerprint)

    by_year = defaultdict(Counter)
    by_source = defaultdict(Counter)
    columns = IDENTITY_COLUMNS + ["publication_year", "language", "source"]
    for row in parquet_records(corpus, columns):
        paper_id, doi, fingerprint = identity(row)
        new = paper_id not in ids and doi not in dois and fingerprint not in texts
        year, language = row["publication_year"], row["language"]
        counts = by_year[(year, language)]
        counts["articles"] += 1
        counts["new"] += new
        counts = by_source[(row["source"], year, language)]
        counts["articles"] += 1
        counts["new"] += new
    return {
        "by_year_language": [{"year": year, "language": language, **counts}
                             for (year, language), counts in sorted(by_year.items())],
        "by_source_year_language": [{"source": source, "year": year, "language": language, **counts}
                                    for (source, year, language), counts in sorted(by_source.items())],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=os.environ.get("SCIENTIA_ATLAS_DATA", DATA_DIR))
    args = parser.parse_args()
    raw = args.data_dir / "raw"
    latest = raw / "cs_recent"
    by_year = [raw / "openalex" / folder / f"{year}.jsonl" for folder in ("", "en") for year in YEARS]
    openalex = list(sorted((latest / "openalex").glob("*/*.jsonl")))
    openalex.extend(path for path in by_year if path.exists())
    journal_paths = sorted((latest / "informatics_automation").glob("*.jsonl"))
    journal_paths.extend(sorted((raw / "recent" / "ispras").glob("*.jsonl")))
    records = chain(
        openalex_records(openalex),
        extra_records(journal_paths),
        arxiv_records(raw / "arxiv_ml_metadata.parquet", years=YEARS, category_prefix="cs."),
    )
    processed = args.data_dir / "processed"
    corpus = processed / "cs_2024_2026.parquet"
    rejected = Counter()
    stats, _ = write_corpus(filter_abstract_scripts(records, rejected), corpus)
    report = build_report(corpus, processed / "papers.parquet")
    report.update({"rows": stats["counts"]["output"], "languages": stats["languages"],
                   "bytes": stats["bytes"], "cleaning": stats["counts"]})
    report["excluded_by_abstract_script"] = [
        {"source": source, "year": year, "language": language, "rows": count}
        for (source, year, language), count in sorted(rejected.items())
    ]
    write_json(processed / "cs_2024_2026_summary.json", report)
    print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
