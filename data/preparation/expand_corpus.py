"""Extend the main corpus with recent Computer Science records and update language splits."""

import argparse
from collections import Counter
from itertools import chain
import json
import os
from pathlib import Path
import re
import tempfile

import pyarrow.parquet as pq

from data import DATA_DIR
from data.preparation.prepare import canonical_doi, tidy, write_corpus, write_json
from data.preparation.prepare_cs_recent import filter_abstract_scripts, parquet_records
from data.preparation.split_languages import split_languages


ARXIV_ID = re.compile(r"(\d{2})(0[1-9]|1[0-2])\.\d{5}")
BULK_COLUMNS = ["arxiv_id", "title", "abstract", "fieldsOfStudy"]
SEED_COLUMNS = ["paper_id", "title", "abstract", "publication_year", "language", "source", "doi", "source_url"]


def arxiv_bulk_records(paths):
    for path in paths:
        source = pq.ParquetFile(path)
        for group in reversed(range(source.num_row_groups)):
            for row in reversed(source.read_row_group(group, columns=BULK_COLUMNS).to_pylist()):
                accession = row["arxiv_id"] or ""
                match = ARXIV_ID.fullmatch(accession)
                fields = (row["fieldsOfStudy"] or "").split(";")
                if not match or "Computer Science" not in {field.strip() for field in fields}:
                    continue
                year = 2000 + int(match[1])
                if year != int(path.stem):
                    continue
                yield {
                    "paper_id": f"arxiv:{accession}", "title": tidy(row["title"]),
                    "abstract": tidy(row["abstract"]), "publication_year": year, "language": "en",
                    "source": "arxiv_bulk", "doi": None, "source_url": f"https://arxiv.org/abs/{accession}",
                }


def accession(row):
    paper_id = row["paper_id"]
    if paper_id.startswith("arxiv:"):
        return paper_id.removeprefix("arxiv:")
    doi = canonical_doi(row["doi"])
    if doi.startswith("10.48550/arxiv."):
        return doi.removeprefix("10.48550/arxiv.")
    return None


def record_accessions(records, seen):
    for row in records:
        paper_accession = accession(row)
        if paper_accession:
            seen.add(paper_accession)
        yield row


def exclude_known_accessions(records, seen, rejected):
    for row in records:
        if accession(row) in seen:
            rejected[row["source"]] += 1
            continue
        yield row


def summarize_additions(corpus, previous_rows):
    counts = Counter()
    columns = ["source", "publication_year", "language"]
    for position, row in enumerate(parquet_records(corpus, columns)):
        if position >= previous_rows:
            counts[row["source"], row["publication_year"], row["language"]] += 1
    return [
        {"source": source, "year": year, "language": language, "articles": count}
        for (source, year, language), count in sorted(counts.items())
    ]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=os.environ.get("SCIENTIA_ATLAS_DATA", DATA_DIR))
    parser.add_argument("--target-total", type=int, default=500_000)
    args = parser.parse_args()
    processed = args.data_dir / "processed"
    corpus = processed / "papers.parquet"
    cs_corpus = processed / "cs_2024_2026.parquet"
    summary = processed / "summary.json"
    language_dir = args.data_dir / "splits" / "language"
    previous_rows = pq.ParquetFile(corpus).metadata.num_rows
    if args.target_total == previous_rows:
        print(f"В корпусе уже {previous_rows} записей.")
        return
    if args.target_total < previous_rows:
        parser.error(f"Корпус уже содержит {previous_rows} записей. Расширение не удаляет записи.")
    bulk = args.data_dir / "raw" / "cs_recent" / "arxiv_bulk"
    bulk_paths = [bulk / f"{year}.parquet" for year in (2026, 2025, 2024) if (bulk / f"{year}.parquet").exists()]
    seen = set()
    rejected_accessions = Counter()
    rejected_scripts = Counter()
    prior = record_accessions(parquet_records(corpus, SEED_COLUMNS), seen)
    additions = chain(parquet_records(cs_corpus, SEED_COLUMNS), arxiv_bulk_records(bulk_paths))
    additions = exclude_known_accessions(additions, seen, rejected_accessions)
    additions = record_accessions(filter_abstract_scripts(additions, rejected_scripts), seen)
    report = json.loads(summary.read_text(encoding="utf-8"))
    with tempfile.TemporaryDirectory(dir=processed) as temporary:
        stage = Path(temporary)
        staged_corpus = stage / corpus.name
        stats, ids = write_corpus(chain(prior, additions), staged_corpus, max_rows=args.target_total)
        del ids
        if stats["counts"]["output"] != args.target_total:
            parser.error(f"Недостаточно данных. Собрано {stats['counts']['output']} из {args.target_total}.")
        for name in ("openalex_forecast_years", "recent_added_by_source_year"):
            stats[name] = report["papers"][name]
        expansion = {
            "previous_rows": previous_rows,
            "added_rows": args.target_total - previous_rows,
            "added_by_source_year_language": summarize_additions(staged_corpus, previous_rows),
            "excluded_by_arxiv_accession": dict(rejected_accessions),
            "excluded_by_abstract_script": sum(rejected_scripts.values()),
        }
        lang_stage = stage / "language"
        expansion["language_splits"] = split_languages(staged_corpus, lang_stage)
        report["papers"] = stats
        report["expansion"] = expansion
        write_json(stage / summary.name, report)
        staged_corpus.replace(corpus)
        language_dir.mkdir(parents=True, exist_ok=True)
        for split in lang_stage.glob("*.parquet"):
            split.replace(language_dir / split.name)
        (stage / summary.name).replace(summary)
    print(json.dumps(expansion, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
